package sftpd

import (
	"encoding/binary"
	"errors"
	"io"
	"net"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/pkg/sftp"
	"golang.org/x/crypto/ssh"
)

// slowStat answers a Stat only once it may.
type slowStat struct {
	answer chan struct{}
	reads  atomic.Int32
}

func (h *slowStat) Filelist(*sftp.Request) (sftp.ListerAt, error) {
	<-h.answer
	return nil, os.ErrNotExist
}

func (h *slowStat) Fileread(*sftp.Request) (io.ReaderAt, error) { return h, nil }

func (h *slowStat) ReadAt(p []byte, _ int64) (int, error) {
	h.reads.Add(1)
	return len(p), nil
}

func sftpPacket(kind byte, fields ...any) []byte {
	body := []byte{kind}
	for _, field := range fields {
		switch v := field.(type) {
		case uint32:
			body = binary.BigEndian.AppendUint32(body, v)
		case uint64:
			body = binary.BigEndian.AppendUint64(body, v)
		case string:
			body = append(binary.BigEndian.AppendUint32(body, uint32(len(v))), v...)
		}
	}
	return append(binary.BigEndian.AppendUint32(nil, uint32(len(body))), body...)
}

func readSftpPacket(t *testing.T, r io.Reader) []byte {
	t.Helper()
	var size [4]byte
	if _, err := io.ReadFull(r, size[:]); err != nil {
		t.Fatalf("read a reply: %v", err)
	}
	body := make([]byte, binary.BigEndian.Uint32(size[:]))
	if _, err := io.ReadFull(r, body); err != nil {
		t.Fatalf("read a reply: %v", err)
	}
	return body
}

// Replies leave in the order of the requests, so those behind a slow request
// wait in memory.
func TestRequestsBehindASlowOne(t *testing.T) {
	const requests = 10 * maxUnanswered
	start := func(t *testing.T) (client net.Conn, h *slowStat, served chan error) {
		client, server := net.Pipe()
		h, served = &slowStat{answer: make(chan struct{})}, make(chan error, 1)
		go func() {
			served <- serveSFTP(server, sftp.Handlers{FileGet: h, FileList: h})
		}()
		client.Write(sftpPacket(1, uint32(3)))
		readSftpPacket(t, client)
		client.Write(sftpPacket(3, uint32(1), "/file", uint32(1), uint32(0)))
		handle := string(readSftpPacket(t, client)[9:])
		go func() {
			client.Write(sftpPacket(17, uint32(2), "/slow"))
			for i := range uint32(requests) {
				client.Write(sftpPacket(5, 3+i, handle, uint64(0), uint32(32768)))
			}
		}()
		synctest.Wait()
		if got := h.reads.Load(); got != maxUnanswered-1 {
			t.Errorf("%d reads were done behind the slow request, want %d", got, maxUnanswered-1)
		}
		return client, h, served
	}

	t.Run("answered", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			client, h, served := start(t)
			close(h.answer)
			for id := range uint32(1 + requests) {
				if got := binary.BigEndian.Uint32(readSftpPacket(t, client)[1:]); got != 2+id {
					t.Fatalf("reply to request %d, want %d", got, 2+id)
				}
			}
			client.Close()
			<-served
		})
	})
	t.Run("client gone", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			client, h, served := start(t)
			client.Close()
			close(h.answer)
			<-served
		})
	})
}

func TestRequestLimitEndsWithTheSession(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, server := net.Pipe()
		limited := newRequestLimiter(server)
		go func() {
			for {
				if _, err := client.Write(sftpPacket(5)); err != nil {
					return
				}
			}
		}()
		ended := make(chan error, 1)
		go func() {
			_, err := io.Copy(io.Discard, limited)
			ended <- err
		}()
		synctest.Wait()
		limited.Close()
		if err := <-ended; err != nil {
			t.Errorf("reading ended with %v", err)
		}
	})
}

func TestPathLength(t *testing.T) {
	fs := newExecTestServer(t)
	if _, err := fs.toAbsolutePath(strings.Repeat("/a", maxPathLength/2)); err != nil {
		t.Errorf("a path of %d bytes: %v", maxPathLength, err)
	}
	if _, err := fs.toAbsolutePath(strings.Repeat("/a", maxPathLength/2) + "a"); !errors.Is(err, sftp.ErrSSHFxBadMessage) {
		t.Errorf("a longer path: %v, want BAD_MESSAGE", err)
	}
}

func TestSessionsOfAConnection(t *testing.T) {
	client := dialTestServer(t, newExecTestServer(t))
	var sessions []*ssh.Session
	for range maxSessions {
		session, err := client.NewSession()
		if err != nil {
			t.Fatalf("session %d: %v", len(sessions)+1, err)
		}
		sessions = append(sessions, session)
	}
	var refused *ssh.OpenChannelError
	if _, err := client.NewSession(); !errors.As(err, &refused) || refused.Reason != ssh.ResourceShortage {
		t.Fatalf("session %d: %v, want a refusal", maxSessions+1, err)
	}
	sessions[0].Close()
	for { // the server notices a closed session a moment later
		_, err := client.NewSession()
		if err == nil {
			break
		}
		if !errors.As(err, &refused) {
			t.Fatal(err)
		}
	}
}
