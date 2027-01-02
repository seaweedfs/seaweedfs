package security

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// writeTokenFile replaces path atomically, the way a token renewer should.
func writeTokenFile(t *testing.T, path, content string) {
	t.Helper()
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tmp, path); err != nil {
		t.Fatal(err)
	}
}

func TestFilerTokenFileTrimsSurroundingWhitespace(t *testing.T) {
	path := filepath.Join(t.TempDir(), "token")
	writeTokenFile(t, path, "\n  header.payload.signature \r\n\t")

	token, err := FilerTokenFile(path)(context.Background())
	if err != nil {
		t.Fatalf("read token: %v", err)
	}
	if token != "header.payload.signature" {
		t.Fatalf("token = %q, want the trimmed contents", token)
	}
}

func TestFilerTokenFileFailsClosedWithoutLeakingContents(t *testing.T) {
	dir := t.TempDir()
	const secret = "s3cr3t-part"
	tests := []struct {
		name  string
		setup func(path string)
		want  string
		is    error // checked instead of want for errors the platform words
	}{
		{name: "missing", setup: func(string) {}, is: os.ErrNotExist},
		{name: "empty", setup: func(p string) { writeTokenFile(t, p, "") }, want: "empty"},
		{name: "whitespace only", setup: func(p string) { writeTokenFile(t, p, " \n\t ") }, want: "empty"},
		{name: "unreadable", setup: func(p string) {
			if err := os.Mkdir(p, 0o700); err != nil {
				t.Fatal(err)
			}
		}, want: "filer token file"},
		{name: "two tokens", setup: func(p string) { writeTokenFile(t, p, secret+"-a\n"+secret+"-b") }, want: "single token"},
		{name: "control character", setup: func(p string) { writeTokenFile(t, p, secret+"\x00") }, want: "single token"},
		{name: "too large", setup: func(p string) { writeTokenFile(t, p, strings.Repeat(secret, maxFilerTokenFileSize)) }, want: "larger than"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			path := filepath.Join(dir, strings.ReplaceAll(tt.name, " ", "-"))
			tt.setup(path)
			token, err := FilerTokenFile(path)(context.Background())
			if err == nil {
				t.Fatal("read succeeded, want a local failure")
			}
			if token != "" {
				t.Fatal("a failed read returned a token")
			}
			if tt.is != nil {
				if !errors.Is(err, tt.is) {
					t.Fatalf("error %q is not %v", err, tt.is)
				}
			} else if !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("error %q does not explain the failure (%q)", err, tt.want)
			}
			if strings.Contains(err.Error(), secret) {
				t.Fatal("error carries the token file's contents")
			}
		})
	}
}

func TestFilerTokenFileSeesSameSizeSameMtimeReplacement(t *testing.T) {
	path := filepath.Join(t.TempDir(), "token")
	writeTokenFile(t, path, "token-aaaa")
	source := FilerTokenFile(path)
	if token, err := source(context.Background()); err != nil || token != "token-aaaa" {
		t.Fatalf("first read = %q, %v", token, err)
	}
	before, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}

	writeTokenFile(t, path, "token-bbbb")
	if err := os.Chtimes(path, before.ModTime(), before.ModTime()); err != nil {
		t.Fatal(err)
	}
	after, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if after.Size() != before.Size() || !after.ModTime().Equal(before.ModTime()) {
		t.Fatal("replacement did not keep size and mtime")
	}

	if token, err := source(context.Background()); err != nil || token != "token-bbbb" {
		t.Fatalf("read after replacement = %q, %v; want the new token", token, err)
	}
}

// Concurrent calls during repeated atomic replacement see one whole token or
// the other, never an error or a partial read; two sources stay independent.
func TestFilerTokenFileConcurrentUseAndIndependentFiles(t *testing.T) {
	dir := t.TempDir()
	pathA, pathB := filepath.Join(dir, "a"), filepath.Join(dir, "b")
	writeTokenFile(t, pathA, "mount-a-1")
	writeTokenFile(t, pathB, "mount-b-1")
	sourceA, sourceB := FilerTokenFile(pathA), FilerTokenFile(pathB)

	stop := make(chan struct{})
	writerDone := make(chan struct{})
	go func() {
		defer close(writerDone)
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			content := "mount-a-1"
			if i%2 == 0 {
				content = "mount-a-2"
			}
			tmp := filepath.Join(dir, "a.tmp")
			if err := os.WriteFile(tmp, []byte(content), 0o600); err != nil {
				t.Error(err)
				return
			}
			if err := os.Rename(tmp, pathA); err != nil {
				t.Error(err)
				return
			}
		}
	}()

	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				a, err := sourceA(context.Background())
				if err != nil || (a != "mount-a-1" && a != "mount-a-2") {
					t.Errorf("mount a read %q, %v", a, err)
					return
				}
				b, err := sourceB(context.Background())
				if err != nil || b != "mount-b-1" {
					t.Errorf("mount b read %q, %v", b, err)
					return
				}
			}
		}()
	}
	wg.Wait()
	close(stop)
	<-writerDone
}

func TestFilerTokenClaimsDecodesWithoutKey(t *testing.T) {
	key := testSigningKey(t)
	token := GenJwtForFilerScope(key, time.Hour, "mount-1", []string{"/buckets/a"}, []string{"/shared"})
	claims, ok := FilerTokenClaims(token)
	if !ok {
		t.Fatal("scoped token did not decode")
	}
	if claims.ExpiresAt == nil || time.Until(claims.ExpiresAt.Time) <= 50*time.Minute {
		t.Fatalf("expiry = %v, want about an hour from now", claims.ExpiresAt)
	}
	if len(claims.AllowedPrefixes) != 1 || claims.AllowedPrefixes[0] != "/buckets/a" || len(claims.ReadPrefixes) != 1 {
		t.Fatalf("claims = %+v", claims)
	}
	if _, ok := FilerTokenClaims("not-a-token"); ok {
		t.Fatal("garbage decoded as a token")
	}
}

func TestFilerTokenGrantCovers(t *testing.T) {
	key := testSigningKey(t)
	scoped := func(allowed, read []string) EncodedJwt {
		return GenJwtForFilerScope(key, time.Hour, "id", allowed, read)
	}
	admin := GenJwtForFilerAdmin(key, 60)
	subscribeOnly := GenJwtForMetadataSubscription(key, 60, []string{"/buckets"})
	base := scoped([]string{"/buckets/a"}, nil)

	tests := []struct {
		name       string
		prev, next EncodedJwt
		want       bool
	}{
		{name: "same token", prev: base, next: base, want: true},
		{name: "same grant, new token", prev: base, next: scoped([]string{"/buckets/a"}, nil), want: true},
		{name: "broader prefix", prev: base, next: scoped([]string{"/buckets"}, nil), want: true},
		{name: "extra prefix", prev: base, next: scoped([]string{"/buckets/a", "/buckets/b"}, nil), want: true},
		{name: "write turned read-only", prev: base, next: scoped(nil, []string{"/buckets/a"}), want: true},
		{name: "to unscoped", prev: base, next: admin, want: true},
		{name: "narrower prefix", prev: base, next: scoped([]string{"/buckets/a/x"}, nil), want: false},
		{name: "sibling prefix", prev: base, next: scoped([]string{"/buckets/ab"}, nil), want: false},
		{name: "dropped read prefix", prev: scoped([]string{"/buckets/a"}, []string{"/shared"}), next: base, want: false},
		{name: "unscoped to scoped", prev: admin, next: base, want: false},
		{name: "method restricted", prev: base, next: subscribeOnly, want: false},
		{name: "undecodable next", prev: base, next: "opaque-token", want: false},
		{name: "undecodable prev", prev: "opaque-token", next: base, want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := FilerTokenGrantCovers(tt.prev, tt.next); got != tt.want {
				t.Fatalf("FilerTokenGrantCovers = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestFilerTokenPrefixes(t *testing.T) {
	key := SigningKey("filer-token-prefixes")
	for _, tt := range []struct {
		name  string
		token EncodedJwt
		want  []string
		ok    bool
	}{
		{"write and read prefixes", GenJwtForFilerScope(key, time.Hour, "t", []string{"/a"}, []string{"/b/c"}), []string{"/a", "/b/c"}, true},
		{"not scoped", GenJwtForFilerAdmin(key, 3600), nil, true},
		{"a prefix the filer refuses", GenJwtForFilerScope(key, time.Hour, "t", []string{"/a", "/b/"}, nil), nil, false},
		{"undecodable", "opaque-token", nil, false},
	} {
		if got, ok := FilerTokenPrefixes(tt.token); ok != tt.ok || !slices.Equal(got, tt.want) {
			t.Errorf("%s: prefixes = %v, %v, want %v, %v", tt.name, got, ok, tt.want, tt.ok)
		}
	}
}
