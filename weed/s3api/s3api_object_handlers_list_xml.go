package s3api

import (
	"bytes"
	"encoding/xml"
	"strconv"
)

// xmlElements is the content of an element, encoded already.
type xmlElements struct {
	Encoded []byte `xml:",innerxml"`
}

// elements encodes the fields of a listed object as encoding/xml does. A page has
// up to 1000 of them, and encoding/xml goes through each by reflection.
func (t *ListEntry) elements() []byte {
	b := make([]byte, 0, 320+len(t.Key))
	b = appendElement(b, "Key", t.Key)
	b = appendElement(b, "ETag", t.ETag)
	b = append(b, "<Size>"...)
	b = strconv.AppendInt(b, t.Size, 10)
	b = append(b, "</Size>"...)
	if t.Owner != nil {
		b = append(b, "<Owner>"...)
		b = appendElement(b, "ID", t.Owner.ID)
		if t.Owner.DisplayName != "" {
			b = appendElement(b, "DisplayName", t.Owner.DisplayName)
		}
		b = append(b, "</Owner>"...)
	}
	b = appendElement(b, "StorageClass", string(t.StorageClass))
	if !t.LastModified.IsZero() {
		b = append(b, "<LastModified>"...)
		b = t.LastModified.UTC().AppendFormat(b, s3TimestampFormat)
		b = append(b, "</LastModified>"...)
	}
	return b
}

func appendElement(b []byte, name, text string) []byte {
	b = append(append(append(b, '<'), name...), '>')
	b = appendText(b, text)
	return append(append(append(b, "</"...), name...), '>')
}

// appendText is xml.EscapeText, which looks at each rune, for the ASCII of most keys.
func appendText(b []byte, text string) []byte {
	copied := 0
	for i := 0; i < len(text); i++ {
		var escaped string
		switch c := text[i]; {
		case c == '"':
			escaped = "&#34;"
		case c == '\'':
			escaped = "&#39;"
		case c == '&':
			escaped = "&amp;"
		case c == '<':
			escaped = "&lt;"
		case c == '>':
			escaped = "&gt;"
		case c >= ' ' && c <= '~':
			continue
		default:
			var rest bytes.Buffer
			xml.EscapeText(&rest, []byte(text[copied:]))
			return append(b, rest.Bytes()...)
		}
		b = append(append(b, text[copied:i]...), escaped...)
		copied = i + 1
	}
	return append(b, text[copied:]...)
}
