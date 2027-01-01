package util

import (
	"os"
	"os/user"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func TestToShortFileName(t *testing.T) {
	tests := []struct {
		in    string
		value string
	}{
		{"/data/a/b/c/d.txt", "/data/a/b/c/d.txt"},
		{"/data/a/b/c/очень_длинное_имя_файла_c_подробным_указанием_наименования_и_содержания_стандартизованных_форм_за_анварь_-_июнь_2023_года(РОГА_И_КОПЫТА_ООО).txt", "/data/a/b/c/очень_длинное_имя_файла_c_подробным_указанием_наименования_и_содержания_стандартизованных_форм_за_анварь_-_июнь_2023_года(РОГА_И_КОПЫТ354fcaf4.txt"},
		{"/data/a/b/c/очень_длинное_имя_файла_c_подробным_указанием_наименования_и_содержания_стандартизованных_форм_за_анварь_-_июнь_2023_года(РОГА_И_КОПЫТА_ООО)_without_extension", "/data/a/b/c/очень_длинное_имя_файла_c_подробным_указанием_наименования_и_содержания_стандартизованных_форм_за_анварь_-_июнь_2023_года(РОГА_И_КОПЫТА_О21a6e47a"},
	}
	for _, p := range tests {
		got := ToShortFileName(p.in)
		if got != p.value {
			t.Errorf("failed to test: got %v, want %v", got, p.value)
		}
	}
	longExt := "/data/a/a." + strings.Repeat("x", 260)
	got := ToShortFileName(longExt)
	if base := filepath.Base(got); len(base) != maxFilenameLength || filepath.Dir(got) != "/data/a" {
		t.Errorf("long extension: got %q (%d bytes)", got, len(base))
	}
}

func TestResolvePath(t *testing.T) {
	usr, err := user.Current()
	if err != nil {
		t.Fatalf("user.Current: %v", err)
	}
	home := usr.HomeDir

	cases := []struct {
		name string
		in   string
		want string
	}{
		{"empty", "", ""},
		{"absolute", "/var/data", "/var/data"},
		{"relative", "data", "data"},
		{"tilde mid path is literal", "/foo/~/bar", "/foo/~/bar"},
		{"bare tilde", "~", home},
		{"tilde slash", "~/", home},
		{"tilde with subpath", "~/data", filepath.Join(home, "data")},
		{"tilde with current user", "~" + usr.Username, home},
		{"tilde with current user and subpath", "~" + usr.Username + "/data", filepath.Join(home, "data")},
		{"tilde unknown user falls back to literal", "~no-such-user-xyz/data", "~no-such-user-xyz/data"},
		// Native separator: identical to "~/data" on Unix; exercises backslash on Windows.
		{"tilde with native separator", "~" + string(filepath.Separator) + "data", filepath.Join(home, "data")},
		{"tilde user with native separator", "~" + usr.Username + string(filepath.Separator) + "data", filepath.Join(home, "data")},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := ResolvePath(c.in); got != c.want {
				t.Errorf("ResolvePath(%q) = %q; want %q", c.in, got, c.want)
			}
		})
	}
}

func TestResolveCommaSeparatedPaths(t *testing.T) {
	usr, err := user.Current()
	if err != nil {
		t.Fatalf("user.Current: %v", err)
	}
	home := usr.HomeDir

	cases := []struct {
		name string
		in   string
		want string
	}{
		{"empty", "", ""},
		{"single absolute", "/a", "/a"},
		{"single tilde", "~/a", filepath.Join(home, "a")},
		{"two absolutes", "/a,/b", "/a,/b"},
		{"two tildes", "~/a,~/b", filepath.Join(home, "a") + "," + filepath.Join(home, "b")},
		{"mixed", "/a,~/b,/c", "/a," + filepath.Join(home, "b") + ",/c"},
		{"no tilde fast path", "/a,/b,/c", "/a,/b,/c"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := ResolveCommaSeparatedPaths(c.in); got != c.want {
				t.Errorf("ResolveCommaSeparatedPaths(%q) = %q; want %q", c.in, got, c.want)
			}
		})
	}
}

func TestEnsurePrivateDir(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "base", "cache")
	for _, step := range []string{"create", "reuse"} {
		if err := EnsurePrivateDir(dir); err != nil {
			t.Fatalf("%s: %v", step, err)
		}
	}
	file := filepath.Join(dir, "file")
	if err := os.WriteFile(file, nil, 0600); err != nil {
		t.Fatal(err)
	}
	if err := EnsurePrivateDir(file); err == nil {
		t.Error("took a file for a directory")
	}
	if runtime.GOOS == "windows" {
		return
	}

	checkMode := func(want os.FileMode) {
		t.Helper()
		if fi, err := os.Stat(dir); err != nil || fi.Mode().Perm() != want {
			t.Errorf("directory %v, error %v, want mode %o", fi, err, want)
		}
	}
	checkMode(0700)
	if err := os.Chmod(dir, 0755); err != nil {
		t.Fatal(err)
	}
	if err := EnsurePrivateDir(dir); err != nil {
		t.Fatal(err)
	}
	checkMode(0700)

	link := dir + ".link"
	if err := os.Symlink(dir, link); err != nil {
		t.Fatal(err)
	}
	if err := EnsurePrivateDir(link); err == nil {
		t.Error("followed a symlink")
	}
	for _, mode := range []os.FileMode{0770, 0707} {
		if err := os.Chmod(dir, mode); err != nil {
			t.Fatal(err)
		}
		if err := EnsurePrivateDir(dir); err == nil {
			t.Errorf("took a directory of mode %o", mode)
		}
		checkMode(mode)
	}
	if os.Getuid() == 0 {
		if err := os.Chmod(dir, 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.Chown(dir, 65534, 65534); err != nil {
			t.Fatal(err)
		}
		if err := EnsurePrivateDir(dir); err == nil {
			t.Error("took the directory of another user")
		}
	}
}

func TestHistoryFileMovesEarlierHistory(t *testing.T) {
	temp := t.TempDir()
	t.Setenv("TMPDIR", temp)
	t.Setenv("TMP", temp)
	earlier := filepath.Join(temp, "weed-shell")
	if err := os.WriteFile(earlier, []byte("volume.list\n"), 0644); err != nil {
		t.Fatal(err)
	}
	file, err := HistoryFile("weed-shell")
	if err != nil {
		t.Fatal(err)
	}
	if data, err := os.ReadFile(file); err != nil || string(data) != "volume.list\n" {
		t.Fatalf("history %q, error %v", data, err)
	}
	if _, err := os.Lstat(earlier); !os.IsNotExist(err) {
		t.Fatalf("the earlier history is still there: %v", err)
	}
	if again, err := HistoryFile("weed-shell"); err != nil || again != file {
		t.Fatalf("history file %s, then %s, error %v", file, again, err)
	}
}
