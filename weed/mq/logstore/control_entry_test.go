package logstore

import (
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"google.golang.org/protobuf/proto"
)

func TestControlMarkerIsOnlyTheStoredCloseMarker(t *testing.T) {
	ctrl, _ := proto.Marshal(&mq_pb.DataMessage{Ctrl: &mq_pb.ControlMessage{IsClose: true}})
	for _, c := range []struct {
		name            string
		entry           *filer_pb.LogEntry
		marker, control bool
	}{
		// the broker logs a close marker's key and value, both empty
		{"close marker", &filer_pb.LogEntry{Offset: 1}, true, true},
		{"keyed message", &filer_pb.LogEntry{Key: []byte("k"), Data: []byte("v")}, false, false},
		{"keyless message", &filer_pb.LogEntry{Data: []byte("v")}, false, true},
		{"message without a value", &filer_pb.LogEntry{Key: []byte("k")}, false, true},
		{"value that parses as a control message", &filer_pb.LogEntry{Key: []byte("k"), Data: ctrl}, false, true},
	} {
		if got := IsControlMarker(c.entry); got != c.marker {
			t.Errorf("%s: IsControlMarker %v, want %v", c.name, got, c.marker)
		}
		if got := IsControlEntry(c.entry); got != c.control {
			t.Errorf("%s: IsControlEntry %v, want %v", c.name, got, c.control)
		}
	}
}
