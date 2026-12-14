package main

import (
	"encoding/json"
	"io"
	"net/url"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

const bundleRedacted = "[REDACTED]"

// The same pass covers log text, structured status, startup arguments and errors.
// Claim IDs are public process identifiers, not authorization credentials.
var bundleSecretValue = regexp.MustCompile(`(?im)((?:--)?[a-z0-9_.-]*(?:password|passwd|token|secret|credential|api[_-]?key|access[_-]?key|private[_-]?key|control[_-]?key|tls[_-]?key|client[_-]?key|signing[_-]?key|jwt[a-z0-9_.-]*|hmac[a-z0-9_.-]*|key)[a-z0-9_.-]*["']?\s*(?:=|:|\s)\s*)(?:"((?:\\.|[^"\\\r\n])*)(?:"|\\?\r?$)|'([^'\r\n]*)(?:'|$)|([^\s,"';}]+))`)
var bundleAuthorization = regexp.MustCompile(`(?i)(\bauthorization["']?\s*[:=]\s*["']?(?:bearer|basic)\s+)([^\s"';,]+)`)
var bundlePrivateKey = regexp.MustCompile(`(?s)-----BEGIN [A-Z ]*PRIVATE KEY-----.*?(?:-----END [A-Z ]*PRIVATE KEY-----|\z)`)
var bundleURLUser = regexp.MustCompile(`([a-zA-Z][a-zA-Z0-9+.-]*://)([^\s/@]+)@`)

type bundleRedactor struct {
	secrets  map[string]bool
	overflow bool
	replacer *strings.Replacer
	// collided: two keys of one JSON object sanitized to the same key in
	// the value being redacted; that value's redaction is not proven.
	collided bool
}

func bundleSensitiveKey(k string) bool {
	k = strings.ToLower(strings.NewReplacer("-", "", "_", "", ".", "").Replace(k))
	for _, part := range []string{"password", "passwd", "token", "secret", "credential", "authorization", "apikey", "accesskey", "privatekey", "controlkey", "tlskey", "clientkey", "signingkey", "jwt", "hmac", "keyfile"} {
		if strings.Contains(k, part) {
			return true
		}
	}
	return k == "key"
}

// bundleMaskable reports a value that can be masked wherever it appears:
// not empty, an ordinary word, the redaction marker, a short number or short
// structure, each of which also occurs in logs that hold no credential.
func bundleMaskable(s string) bool {
	switch strings.ToLower(s) {
	case "", "true", "false", "yes", "no", "null":
		return false
	}
	if s == bundleRedacted {
		return false
	}
	if len(s) < 8 && strings.Trim(s, "0123456789") == "" {
		return false
	}
	return !bundleStructure(s)
}

func (r *bundleRedactor) remember(s string) {
	if !bundleMaskable(s) {
		return
	}
	if len(r.secrets) > 4096 {
		r.overflow = true
		return
	}
	r.secrets[s] = true
	// An escaped appearance of an already identified secret is still a secret.
	if b, err := json.Marshal(s); err == nil {
		r.secrets[string(b[1:len(b)-1])] = true
	}
	r.secrets[url.QueryEscape(s)] = true
}
func (r *bundleRedactor) jsonValue(v any) any {
	switch x := v.(type) {
	case map[string]any:
		// A key can carry a known credential too: keys are redacted like
		// text. Two keys that then collide are not told apart (a suffix
		// could itself be a credential): the value is refused.
		out := make(map[string]any, len(x))
		for k, value := range x {
			if bundleSensitiveKey(k) {
				value = bundleRedacted
			} else {
				value = r.jsonValue(value)
			}
			key := r.redactText(k)
			if _, taken := out[key]; taken {
				r.collided = true
			}
			out[key] = value
		}
		return out
	case []any:
		for i, value := range x {
			if s, ok := value.(string); ok && strings.HasPrefix(s, "-") {
				flag, _, equals := strings.Cut(s, "=")
				if bundleSensitiveKey(flag) {
					if equals {
						x[i] = flag + "=" + bundleRedacted
						continue
					}
					if i+1 < len(x) {
						if _, ok := x[i+1].(string); ok {
							x[i+1] = bundleRedacted
						}
					}
				}
			}
			x[i] = r.jsonValue(x[i])
		}
	case string:
		return r.redactText(x)
	}
	return v
}
func (r *bundleRedactor) discover(raw []byte) {
	var v any
	if bundleDecodeJSON(raw, &v) == nil {
		r.discoverValue(v)
	}
	r.discoverText(string(raw))
}

// discoverValues learns every string in JSON whose values are all typed
// credentials (the environment's), by structure alone. It reports false
// when the JSON does not decode or a credential cannot be masked everywhere
// (bundleMaskable): its source is then unproven.
func (r *bundleRedactor) discoverValues(raw []byte) bool {
	var v any
	if bundleDecodeJSON(raw, &v) != nil {
		return false
	}
	ok := true
	var walk func(any)
	walk = func(v any) {
		switch x := v.(type) {
		case map[string]any:
			for _, v := range x {
				walk(v)
			}
		case []any:
			for _, v := range x {
				walk(v)
			}
		case string:
			if !bundleMaskable(x) {
				ok = false
				return
			}
			r.rememberValue(x)
		default:
			ok = false
		}
	}
	walk(v)
	return ok
}
func (r *bundleRedactor) discoverValue(v any) {
	switch x := v.(type) {
	case map[string]any:
		for k, v := range x {
			if bundleSensitiveKey(k) {
				r.rememberValue(v)
			} else {
				r.discoverValue(v)
			}
		}
	case []any:
		for i, v := range x {
			if arg, ok := v.(string); ok && strings.HasPrefix(arg, "-") {
				flag, value, equals := strings.Cut(arg, "=")
				if bundleSensitiveKey(flag) {
					if equals {
						r.rememberValue(value)
					} else if i+1 < len(x) {
						r.rememberValue(x[i+1])
					}
				}
			}
			r.discoverValue(v)
		}
	case string:
		r.discoverText(x)
	}
}

// bundleUnescape decodes the escapes of a double-quoted string's body (\",
// \n, \x41, \u00e9 ...), as strconv.Unquote decodes the literal "body". A
// body it cannot decode (an unescaped quote or newline, a malformed escape)
// is not decoded: ok is false.
func bundleUnescape(body string) (string, bool) {
	if strings.ContainsRune(body, '\n') {
		return "", false
	}
	var b strings.Builder
	for len(body) > 0 {
		c, multibyte, tail, err := strconv.UnquoteChar(body, '"')
		if err != nil {
			return "", false
		}
		if c < utf8.RuneSelf || !multibyte {
			b.WriteByte(byte(c))
		} else {
			b.WriteRune(c)
		}
		body = tail
	}
	return b.String(), true
}

func (r *bundleRedactor) discoverText(text string) {
	matches := bundleSecretValue.FindAllStringSubmatch(text, 4097)
	if len(matches) == 4097 {
		r.overflow = true
		return
	}
	for _, m := range matches {
		prefix := strings.TrimSpace(m[1])
		// Bare prose is masked in place, but is not a source of global secrets.
		if !strings.ContainsAny(prefix, "=:") && !strings.HasPrefix(prefix, "-") {
			continue
		}
		for _, s := range m[2:] {
			r.remember(s)
			if decoded, ok := bundleUnescape(s); ok {
				r.remember(decoded)
			}
		}
	}
	matches = bundleAuthorization.FindAllStringSubmatch(text, 4097)
	if len(matches) == 4097 {
		r.overflow = true
		return
	}
	for _, m := range matches {
		r.remember(m[2])
	}
	matches = bundleURLUser.FindAllStringSubmatch(text, 4097)
	if len(matches) == 4097 {
		r.overflow = true
		return
	}
	for _, m := range matches {
		if pair := strings.SplitN(m[2], ":", 2); len(pair) == 2 {
			r.remember(m[2])
			r.remember(pair[1])
			if decoded, err := url.PathUnescape(pair[1]); err == nil {
				r.remember(decoded)
			}
		}
	}
	for _, block := range bundlePrivateKey.FindAllString(text, -1) {
		// A PEM embedded in a JSON log carries escaped line separators.
		block = strings.NewReplacer(`\r\n`, "\n", `\n`, "\n", `\r`, "\n").Replace(block)
		for _, line := range strings.Split(block, "\n") {
			line = strings.TrimSpace(line)
			if line != "" && !strings.Contains(line, "PRIVATE KEY-----") {
				r.remember(line)
				fields := strings.Fields(line)
				if len(fields) >= 3 {
					if _, err := time.Parse("2006/01/02 15:04:05.999999", fields[0]+" "+fields[1]); err == nil {
						r.remember(strings.Join(fields[2:], " "))
					}
				}
				if len(fields) >= 2 {
					if _, err := time.Parse(time.RFC3339Nano, fields[0]); err == nil {
						r.remember(strings.Join(fields[1:], " "))
					}
				}
			}
		}
	}
}
func (r *bundleRedactor) rememberValue(v any) {
	switch x := v.(type) {
	case string:
		r.remember(x)
		// Sensitive JSON keys identify the whole value; Authorization also
		// identifies the credential independently of its scheme.
		fields := strings.Fields(x)
		if len(fields) == 2 && (strings.EqualFold(fields[0], "Bearer") || strings.EqualFold(fields[0], "Basic")) {
			r.remember(fields[1])
		}
		r.discoverText(x)
	case []any:
		for _, v := range x {
			r.rememberValue(v)
		}
	case map[string]any:
		for _, v := range x {
			r.rememberValue(v)
		}
	default:
		if v != nil {
			raw, _ := json.Marshal(v)
			r.remember(string(raw))
		}
	}
}

// redactChecked is redact, and false when the redaction is not proven (two
// JSON keys collided once sanitized, or pure structure was learned as a
// credential): the caller then writes nothing of it.
func (r *bundleRedactor) redactChecked(raw []byte) ([]byte, bool) {
	r.collided = false
	clean := r.redact(raw)
	for s := range r.secrets {
		if bundleStructure(s) {
			return clean, false
		}
	}
	return clean, !r.collided
}

// bundleStructure reports a short value with no letter or digit (the '['
// that opens a JSON array, for one): it is syntax, not a credential, and
// masking it everywhere would alter every log. A longer one may be a
// password made only of punctuation, and is learned.
func bundleStructure(s string) bool {
	return len(s) < 8 && strings.IndexFunc(s, func(c rune) bool { return unicode.IsLetter(c) || unicode.IsDigit(c) }) < 0
}

func (r *bundleRedactor) redact(raw []byte) []byte {
	var v any
	if bundleDecodeJSON(raw, &v) == nil {
		if b, err := json.MarshalIndent(r.jsonValue(v), "", "  "); err == nil {
			return append(b, '\n')
		}
	}
	return []byte(r.redactText(string(raw)))
}
func (r *bundleRedactor) redactText(text string) string {
	text = bundlePrivateKey.ReplaceAllString(text, "[REDACTED PRIVATE KEY]")
	text = bundleAuthorization.ReplaceAllString(text, "${1}"+bundleRedacted)
	text = bundleSecretValue.ReplaceAllString(text, "${1}"+`"`+bundleRedacted+`"`)
	text = bundleURLUser.ReplaceAllString(text, "${1}"+bundleRedacted+"@")
	if r.replacer == nil {
		secrets := make([]string, 0, len(r.secrets))
		for s := range r.secrets {
			if s != "" {
				secrets = append(secrets, s)
			}
		}
		sort.Slice(secrets, func(i, j int) bool { return len(secrets[i]) > len(secrets[j]) })
		pairs := make([]string, 0, 2*len(secrets))
		for _, secret := range secrets {
			pairs = append(pairs, secret, bundleRedacted)
		}
		r.replacer = strings.NewReplacer(pairs...)
	}
	text = r.replacer.Replace(text)
	return text
}

// Preserve uint64 counters and positions exactly when sanitizing JSON.
func bundleDecodeJSON(raw []byte, v *any) error {
	d := json.NewDecoder(strings.NewReader(string(raw)))
	d.UseNumber()
	if err := d.Decode(v); err != nil {
		return err
	}
	var trailing any
	if err := d.Decode(&trailing); err != io.EOF {
		if err != nil {
			return err
		}
		return io.ErrUnexpectedEOF
	}
	return nil
}
