package iscsi

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"slices"
	"sync"
	"time"
)

// Login statuses that only a portal gives (RFC 7143 11.13.5).
const (
	LoginStatusRedirect uint8 = 0x01

	LoginDetailMovedTemporarily uint8 = 0x01 // of LoginStatusRedirect
	LoginDetailSessionType      uint8 = 0x09 // of LoginStatusInitiatorErr: not supported
	LoginDetailUnavailable      uint8 = 0x01 // of LoginStatusTargetErr
)

const (
	portalLogins       = 256 // open at a time
	portalLoginTimeout = 10 * time.Second
	portalDialTimeout  = time.Second
	portalAcceptPause  = time.Second
)

// Portal is one address for every volume, whichever replica is its primary. It
// serves no volume itself: it answers a login with the address at which the
// volume takes logins now, and the initiator logs in there. An initiator keeps
// the address that it was given first and goes back to it when that session
// ends, so it is sent to the primary of that time.
//
// A portal asks nobody for a secret, as discovery does not. The target that it
// names does.
type Portal struct {
	// Locate returns the address at which the target of this name takes logins,
	// "" while nobody serves it. known is false for a name that no volume has.
	Locate func(target string) (addr string, known bool)
}

// Serve answers logins until ln is closed, and returns after the last answer.
func (p *Portal) Serve(ln net.Listener) {
	var logins sync.WaitGroup
	defer logins.Wait()
	// A login has its place until it ends: one that waits in Locate does not end
	// when its connection is closed.
	places := make(chan struct{}, portalLogins)
	var mu sync.Mutex
	var open []net.Conn // the oldest first
	for {
		conn, err := ln.Accept()
		if errors.Is(err, net.ErrClosed) {
			return
		}
		if err != nil {
			// Out of file descriptors, for one. Nobody would start it again.
			log.Printf("iscsi: portal: accept: %v", err)
			<-time.After(portalAcceptPause)
			continue
		}
		select {
		case places <- struct{}{}:
		default:
			// The oldest had time for its answer, or sends nothing.
			mu.Lock()
			if len(open) > 0 {
				_ = open[0].Close()
				open = open[1:]
			}
			mu.Unlock()
			places <- struct{}{}
		}
		mu.Lock()
		open = append(open, conn)
		mu.Unlock()
		logins.Go(func() {
			defer func() {
				_ = conn.Close()
				mu.Lock()
				if i := slices.Index(open, conn); i >= 0 {
					open = slices.Delete(open, i, i+1)
				}
				mu.Unlock()
				<-places
			}()
			if err := p.login(conn); err != nil && !errors.Is(err, io.EOF) {
				log.Printf("iscsi: portal: login from %s: %v", conn.RemoteAddr(), err)
			}
		})
	}
}

func (p *Portal) login(conn net.Conn) error {
	if err := conn.SetDeadline(time.Now().Add(portalLoginTimeout)); err != nil {
		return err
	}
	req := &PDU{}
	if _, err := io.ReadFull(conn, req.BHS[:]); err != nil {
		return err
	}
	// No longer segment is allowed during login (RFC 7143 13.12).
	if n := req.DataSegmentLength(); req.Opcode() != OpLoginReq || n > rfcMaxRecvDataSegmentLength {
		return fmt.Errorf("%w: %s with %d bytes", ErrLoginInvalidRequest, OpcodeName(req.Opcode()), n)
	}
	req, err := ReadPDU(io.MultiReader(bytes.NewReader(req.BHS[:]), conn))
	if err != nil {
		return err
	}
	resp, note := p.answer(req)
	if note != "" {
		log.Printf("iscsi: portal: login from %s: %s", conn.RemoteAddr(), note)
	}
	return WritePDU(conn, resp)
}

// answer returns the response to a login request, and what to log about it.
func (p *Portal) answer(req *PDU) (resp *PDU, note string) {
	resp = &PDU{}
	resp.SetOpcode(OpLoginResp)
	resp.SetISID(req.ISID())
	resp.SetInitiatorTaskTag(req.InitiatorTaskTag())
	params, err := ParseParams(req.DataSegment)
	if err != nil {
		setLoginReject(resp, LoginStatusInitiatorErr, LoginDetailInitiatorError)
		return resp, err.Error()
	}
	if session, _ := params.Get("SessionType"); session == SessionTypeDiscovery {
		setLoginReject(resp, LoginStatusInitiatorErr, LoginDetailSessionType)
		return resp, "discovery is not served here"
	}
	target, ok := params.Get("TargetName")
	if !ok {
		setLoginReject(resp, LoginStatusInitiatorErr, LoginDetailMissingParam)
		return resp, "no TargetName"
	}
	addr, known := p.Locate(target)
	if !known {
		setLoginReject(resp, LoginStatusInitiatorErr, LoginDetailNotFound)
		return resp, fmt.Sprintf("no volume has the name %q", target)
	}
	if addr == "" || !takesConnections(addr) {
		// The initiator comes again. A failover takes a while, so not logged.
		setLoginReject(resp, LoginStatusTargetErr, LoginDetailUnavailable)
		return resp, ""
	}
	resp.SetLoginStatus(LoginStatusRedirect, LoginDetailMovedTemporarily)
	answer := NewParams()
	answer.Set("TargetAddress", addr)
	resp.DataSegment = answer.Encode()
	return resp, fmt.Sprintf("%s is at %s", target, addr)
}

// takesConnections is asked before an address is given out: an initiator that
// is sent to a host without power tries to connect there for minutes, and does
// not ask the portal again in that time.
func takesConnections(addr string) bool {
	conn, err := net.DialTimeout("tcp", addr, portalDialTimeout)
	if err != nil {
		return false
	}
	_ = conn.Close()
	return true
}
