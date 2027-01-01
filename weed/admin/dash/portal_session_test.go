package dash

import (
	"strconv"
	"testing"
	"time"
)

func TestPortalSessionExpires(t *testing.T) {
	var p portalSessions
	now := time.Now()
	id, err := p.add(&PortalSession{AccessKey: "a"}, now)
	if err != nil {
		t.Fatal(err)
	}
	if p.get(id, now.Add(portalSessionLifetime-time.Second)) == nil {
		t.Error("session ended early")
	}
	if p.get(id, now.Add(portalSessionLifetime)) != nil {
		t.Error("session outlived its lifetime")
	}
	if _, err := p.add(&PortalSession{AccessKey: "b"}, now.Add(portalSessionLifetime)); err != nil {
		t.Fatal(err)
	}
	if len(p.byID) != 1 {
		t.Errorf("%d sessions kept, want the expired one dropped", len(p.byID))
	}
}

func TestPortalSessionsStayBounded(t *testing.T) {
	var p portalSessions
	now := time.Now()
	add := func(accessKey string, age int) string {
		id, err := p.add(&PortalSession{AccessKey: accessKey}, now.Add(time.Duration(age)*time.Millisecond))
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	other := add("b", 0)
	first := add("a", 1)
	second := add("a", 2)
	for i := range maxPortalSessionsPerKey - 1 {
		add("a", 3+i)
	}
	if len(p.byID) != maxPortalSessionsPerKey+1 || p.get(first, now) != nil || p.get(second, now) == nil || p.get(other, now) == nil {
		t.Errorf("%d sessions, want only the oldest of the key replaced", len(p.byID))
	}
	for i := range maxPortalSessions {
		add("key"+strconv.Itoa(i), 100+i)
	}
	if len(p.byID) != maxPortalSessions || p.get(other, now) != nil {
		t.Errorf("%d sessions kept, want the newest %d", len(p.byID), maxPortalSessions)
	}
}
