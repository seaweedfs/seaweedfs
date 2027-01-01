package dash

import (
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
