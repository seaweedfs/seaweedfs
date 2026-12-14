package mount

import (
	"bytes"
	"errors"
	"io"
	"os"
	"testing"
)

func TestSSEStageFileSparseOverwriteAndResizeView(t *testing.T) {
	dir := t.TempDir()
	s := &sseStageFile{dir: dir}
	t.Cleanup(s.close)
	const off = 16<<20 - 3
	data := []byte("cross-page edit")
	if _, err := s.WriteAt(data, off); err != nil {
		t.Fatal(err)
	}
	if entries, err := os.ReadDir(dir); err != nil || len(entries) != 0 {
		t.Fatal("staging file should be unlinked")
	}
	check := func(want []byte) {
		t.Helper()
		buf := make([]byte, len(want)+1)
		n, err := s.ReadAt(buf, off-2)
		if n != len(want) || err != io.EOF || !bytes.Equal(buf[:n], want) {
			t.Fatalf("staged range mismatch, n=%d, err=%v", n, err)
		}
	}
	check(append([]byte{0, 0}, data...))
	view := *s
	view.size = off + 1
	buf := make([]byte, 4)
	if n, err := view.ReadAt(buf, off); n != 1 || err != io.EOF || buf[0] != data[0] {
		t.Fatal("resize view read past its end")
	}
	check(append([]byte{0, 0}, data...))
	if _, err := s.WriteAt([]byte("XYZ"), off+3); err != nil {
		t.Fatal(err)
	}
	copy(data[3:], "XYZ")
	check(append([]byte{0, 0}, data...))
	fd := s.file
	s.close()
	if _, err := fd.Stat(); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("close left temporary file open: %v", err)
	}
}

func TestSSEStageFilePreservesPreviousWriteOnIOError(t *testing.T) {
	s := &sseStageFile{dir: t.TempDir()}
	t.Cleanup(s.close)
	input := bytes.Repeat([]byte{0x87}, sseStagePageSize+10)
	if _, err := s.WriteAt(input, 0); err != nil {
		t.Fatal(err)
	}
	// Corrupt the second disk record. The partial-page update must fail
	// authentication after writing the first page to its inactive slot.
	offset := s.recordOffset(1, s.pages[1].slot)
	ciphertext := make([]byte, sseStagePageSize+s.aead.Overhead())
	if _, err := s.file.ReadAt(ciphertext, offset); err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(ciphertext, input[:256]) {
		t.Fatal("plaintext found on disk")
	}
	if _, err := s.file.WriteAt([]byte{ciphertext[0] ^ 1}, offset); err != nil {
		t.Fatal(err)
	}
	if n, err := s.WriteAt(make([]byte, len(input)), 0); err == nil || n != 0 {
		t.Fatal("accepted a partial update after corrupt staging record")
	}
	if _, err := s.file.WriteAt(ciphertext, offset); err != nil {
		t.Fatal(err)
	}
	out := make([]byte, len(input))
	if _, err := s.ReadAt(out, 0); err != nil || !bytes.Equal(out, input) {
		t.Fatal("failed write changed previously staged data")
	}
}

func TestSSEStageShortCiphertextIsNotEOF(t *testing.T) {
	s := &sseStageFile{dir: t.TempDir()}
	defer s.close()
	if _, err := s.WriteAt([]byte("data"), 0); err != nil {
		t.Fatal(err)
	}
	if err := s.file.Truncate(s.recordOffset(0, s.pages[0].slot) + 3); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ReadAt(make([]byte, 4), 0); err != io.ErrUnexpectedEOF {
		t.Fatalf("short record: %v", err)
	}
}
