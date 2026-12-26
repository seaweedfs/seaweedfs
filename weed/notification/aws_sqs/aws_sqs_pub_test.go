package aws_sqs

import (
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/notification"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

func TestSendMessageSkipsFilteredEvents(t *testing.T) {
	// without a connection, a message that is sent would panic
	q := &AwsSqsPub{filter: notification.NewEventFilter(nil, []string{"/data/"})}
	if err := q.SendMessage("/other/a.txt", &filer_pb.EventNotification{NewEntry: &filer_pb.Entry{Name: "a.txt"}}); err != nil {
		t.Fatal(err)
	}
}
