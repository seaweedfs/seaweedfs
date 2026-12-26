package notification

import (
	"strings"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/protobuf/proto"
)

// EventFilter tells which filer events a queue publishes. A nil filter
// publishes everything.
type EventFilter struct {
	eventTypes   map[string]struct{} // nil allows every type
	pathPrefixes []string            // empty allows every path
}

// NewEventFilter allows events of the given types with the old or the new path
// under one of the prefixes. An empty list allows all.
func NewEventFilter(eventTypes, pathPrefixes []string) *EventFilter {
	f := &EventFilter{pathPrefixes: pathPrefixes}
	if len(eventTypes) == 0 {
		return f
	}

	f.eventTypes = make(map[string]struct{}, len(eventTypes))
	for _, et := range eventTypes {
		if !ValidEventType(et) {
			glog.Warningf("invalid event type: %v", et)
			continue
		}
		f.eventTypes[et] = struct{}{}
	}
	return f
}

// LoadEventFilter reads event_types and path_prefixes of a queue's section.
func LoadEventFilter(configuration util.Configuration, prefix string) *EventFilter {
	return NewEventFilter(configuration.GetStringSlice(prefix+"event_types"), configuration.GetStringSlice(prefix+"path_prefixes"))
}

// ShouldPublish decides on a message sent with key, which is the old entry's
// path when one exists.
func (f *EventFilter) ShouldPublish(key string, message proto.Message) bool {
	if f == nil || f.eventTypes == nil && len(f.pathPrefixes) == 0 {
		return true
	}

	n, ok := message.(*filer_pb.EventNotification)
	if !ok || n == nil {
		return false
	}
	if f.eventTypes != nil {
		if _, allowed := f.eventTypes[DetectEventType(key, n)]; !allowed {
			return false
		}
	}
	return f.matchesPath(key, n)
}

func (f *EventFilter) matchesPath(key string, notification *filer_pb.EventNotification) bool {
	if len(f.pathPrefixes) == 0 || f.matchesAnyPathPrefix(key) {
		return true
	}

	if notification.NewEntry != nil && notification.NewParentPath != "" {
		newKey := string(util.FullPath(notification.NewParentPath).Child(notification.NewEntry.Name))
		return f.matchesAnyPathPrefix(newKey)
	}

	return false
}

func (f *EventFilter) matchesAnyPathPrefix(key string) bool {
	for _, prefix := range f.pathPrefixes {
		if strings.HasPrefix(key, prefix) {
			return true
		}
	}
	return false
}
