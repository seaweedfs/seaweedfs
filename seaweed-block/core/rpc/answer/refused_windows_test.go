package answer_test

import (
	"errors"
	"net"
	"strconv"
	"syscall"
	"testing"
)

func isRefusedDial(err error) bool { return errors.Is(err, syscall.Errno(10061)) }

// Hold a bound, non-listening socket: its port cannot be reused by a server.
// Windows rejects destination port zero before attempting a TCP connection.
func refusedTCPAddress(t *testing.T) string {
	t.Helper()
	var data syscall.WSAData
	if err := syscall.WSAStartup(0x202, &data); err != nil {
		t.Fatal(err)
	}
	socket, err := syscall.Socket(syscall.AF_INET, syscall.SOCK_STREAM, syscall.IPPROTO_TCP)
	if err != nil {
		syscall.WSACleanup()
		t.Fatal(err)
	}
	t.Cleanup(func() { syscall.Closesocket(socket); syscall.WSACleanup() })
	if err := syscall.Bind(socket, &syscall.SockaddrInet4{Addr: [4]byte{127, 0, 0, 1}}); err != nil {
		t.Fatal(err)
	}
	addr, err := syscall.Getsockname(socket)
	if err != nil {
		t.Fatal(err)
	}
	return net.JoinHostPort("127.0.0.1", strconv.Itoa(addr.(*syscall.SockaddrInet4).Port))
}
