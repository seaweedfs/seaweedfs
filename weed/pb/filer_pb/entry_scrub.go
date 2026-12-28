package filer_pb

import (
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"google.golang.org/protobuf/proto"
)

// ScrubCipherKeys returns a copy of entry with every chunk's CipherKey
// cleared, and the TUS chunk attribute that carries one dropped, so logging
// it cannot leak per-chunk encryption keys.
func ScrubCipherKeys(entry *Entry) *Entry {
	if entry == nil {
		return nil
	}
	clone := proto.Clone(entry).(*Entry)
	clearCipherKeys(clone)
	return clone
}

// ScrubEventCipherKeys is ScrubCipherKeys for both entries of an event.
func ScrubEventCipherKeys(event *EventNotification) *EventNotification {
	if event == nil {
		return nil
	}
	clone := proto.Clone(event).(*EventNotification)
	clearCipherKeys(clone.OldEntry)
	clearCipherKeys(clone.NewEntry)
	return clone
}

func clearCipherKeys(entry *Entry) {
	delete(entry.GetExtended(), s3_constants.TusChunkInfoKey)
	for _, chunk := range entry.GetChunks() {
		if chunk != nil {
			chunk.CipherKey = nil
		}
	}
}
