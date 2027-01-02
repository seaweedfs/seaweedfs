package filer_pb

import (
	"bytes"
	"unicode/utf8"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// ScanMetadataEventSkeleton decodes an event, but of its entries only the names:
// that is what the subscription matcher reads. Everything else of an entry, its
// chunk list included, is kept as it is on the wire, so the skeleton marshals to
// the same event and can be sent on in its place. What is kept refers to data: call
// CopyMetadataEventEntries if the skeleton is to outlive it, and
// DecodeMetadataEventEntries to look into the entries.
// ok=false means the caller must fall back to a full unmarshal.
func ScanMetadataEventSkeleton(data []byte) (skeleton *SubscribeMetadataResponse, ok bool) {
	skeleton = &SubscribeMetadataResponse{}
	rest := data
	for len(rest) > 0 {
		num, typ, n := protowire.ConsumeTag(rest)
		if n < 0 {
			return nil, false
		}
		rest = rest[n:]
		switch {
		case num == 1 && typ == protowire.BytesType: // directory
			v, m := protowire.ConsumeBytes(rest)
			if m < 0 || !utf8.Valid(v) {
				return nil, false
			}
			skeleton.Directory = string(v)
			rest = rest[m:]
		case num == 2 && typ == protowire.BytesType: // event_notification
			if skeleton.EventNotification != nil {
				// repeated occurrences of a message field merge; punt to a full decode
				return nil, false
			}
			v, m := protowire.ConsumeBytes(rest)
			if m < 0 {
				return nil, false
			}
			notification, scanOk := scanEventNotificationSkeleton(v)
			if !scanOk {
				return nil, false
			}
			skeleton.EventNotification = notification
			rest = rest[m:]
		case num == 3 && typ == protowire.VarintType: // ts_ns
			v, m := protowire.ConsumeVarint(rest)
			if m < 0 {
				return nil, false
			}
			skeleton.TsNs = int64(v)
			rest = rest[m:]
		case num == 7 && typ == protowire.VarintType: // mutation_ts_ns
			v, m := protowire.ConsumeVarint(rest)
			if m < 0 {
				return nil, false
			}
			skeleton.MutationTsNs = int64(v)
			rest = rest[m:]
		default:
			// not a field of a logged event; it must not get lost
			return nil, false
		}
	}
	return skeleton, true
}

// CopyMetadataEventEntries copies what the entries of an event refer to after
// ScanMetadataEventSkeleton.
func CopyMetadataEventEntries(event *SubscribeMetadataResponse) {
	for _, entry := range []*Entry{event.GetEventNotification().GetOldEntry(), event.GetEventNotification().GetNewEntry()} {
		if entry == nil {
			continue
		}
		if undecoded := entry.ProtoReflect().GetUnknown(); len(undecoded) > 0 {
			entry.ProtoReflect().SetUnknown(bytes.Clone(undecoded))
		}
	}
}

// DecodeMetadataEventEntries decodes what ScanMetadataEventSkeleton left encoded in
// an event, and in the events that are sent with it.
func DecodeMetadataEventEntries(event *SubscribeMetadataResponse) error {
	for _, entry := range []*Entry{event.GetEventNotification().GetOldEntry(), event.GetEventNotification().GetNewEntry()} {
		if entry == nil {
			continue
		}
		undecoded := entry.ProtoReflect().GetUnknown()
		if len(undecoded) == 0 {
			continue
		}
		entry.ProtoReflect().SetUnknown(nil)
		if err := (proto.UnmarshalOptions{Merge: true}).Unmarshal(undecoded, entry); err != nil {
			return err
		}
	}
	for _, other := range event.GetEvents() {
		if err := DecodeMetadataEventEntries(other); err != nil {
			return err
		}
	}
	return nil
}

// ScanMetadataEventDirectories extracts an event's directory and its
// new_parent_path without allocating. ok=false means the data is malformed.
func ScanMetadataEventDirectories(data []byte) (directory, newParentPath []byte, ok bool) {
	rest := data
	for len(rest) > 0 {
		num, typ, n := protowire.ConsumeTag(rest)
		if n < 0 {
			return nil, nil, false
		}
		rest = rest[n:]
		if typ != protowire.BytesType || (num != 1 && num != 2) {
			m := protowire.ConsumeFieldValue(num, typ, rest)
			if m < 0 {
				return nil, nil, false
			}
			rest = rest[m:]
			continue
		}
		v, m := protowire.ConsumeBytes(rest)
		if m < 0 {
			return nil, nil, false
		}
		rest = rest[m:]
		if num == 1 { // directory
			directory = v
			continue
		}
		// event_notification: repeated occurrences merge, so the last
		// new_parent_path wins
		for len(v) > 0 {
			fnum, ftyp, fn := protowire.ConsumeTag(v)
			if fn < 0 {
				return nil, nil, false
			}
			v = v[fn:]
			fm := protowire.ConsumeFieldValue(fnum, ftyp, v)
			if fm < 0 {
				return nil, nil, false
			}
			if fnum == 4 && ftyp == protowire.BytesType { // new_parent_path
				newParentPath, _ = protowire.ConsumeBytes(v)
			}
			v = v[fm:]
		}
	}
	return directory, newParentPath, true
}

func scanEventNotificationSkeleton(data []byte) (*EventNotification, bool) {
	notification := &EventNotification{}
	rest := data
	for len(rest) > 0 {
		num, typ, n := protowire.ConsumeTag(rest)
		if n < 0 {
			return nil, false
		}
		rest = rest[n:]
		switch {
		case (num == 1 || num == 2) && typ == protowire.BytesType: // old_entry, new_entry
			entry := &notification.OldEntry
			if num == 2 {
				entry = &notification.NewEntry
			}
			if *entry != nil {
				return nil, false
			}
			v, m := protowire.ConsumeBytes(rest)
			if m < 0 {
				return nil, false
			}
			var scanOk bool
			if *entry, scanOk = scanEntrySkeleton(v); !scanOk {
				return nil, false
			}
			rest = rest[m:]
		case (num == 3 || num == 5) && typ == protowire.VarintType: // delete_chunks, is_from_other_cluster
			v, m := protowire.ConsumeVarint(rest)
			if m < 0 {
				return nil, false
			}
			if num == 3 {
				notification.DeleteChunks = protowire.DecodeBool(v)
			} else {
				notification.IsFromOtherCluster = protowire.DecodeBool(v)
			}
			rest = rest[m:]
		case num == 4 && typ == protowire.BytesType: // new_parent_path
			v, m := protowire.ConsumeBytes(rest)
			if m < 0 || !utf8.Valid(v) {
				return nil, false
			}
			notification.NewParentPath = string(v)
			rest = rest[m:]
		case num == 6 && typ == protowire.BytesType: // signatures
			v, m := protowire.ConsumeBytes(rest)
			if m < 0 {
				return nil, false
			}
			for len(v) > 0 {
				signature, k := protowire.ConsumeVarint(v)
				if k < 0 {
					return nil, false
				}
				notification.Signatures = append(notification.Signatures, int32(signature))
				v = v[k:]
			}
			rest = rest[m:]
		default:
			return nil, false
		}
	}
	return notification, true
}

// scanEntrySkeleton walks the whole entry so field order does not matter.
func scanEntrySkeleton(data []byte) (*Entry, bool) {
	entry := &Entry{}
	var undecoded []byte // the fields before the name
	from := 0            // where those after it start
	for pos := 0; pos < len(data); {
		num, typ, n := protowire.ConsumeTag(data[pos:])
		if n < 0 {
			return nil, false
		}
		m := protowire.ConsumeFieldValue(num, typ, data[pos+n:])
		if m < 0 {
			return nil, false
		}
		if num == 1 && typ == protowire.BytesType { // name; last occurrence wins like proto merge
			name, _ := protowire.ConsumeBytes(data[pos+n:])
			if !utf8.Valid(name) {
				return nil, false
			}
			entry.Name = string(name)
			undecoded = append(undecoded, data[from:pos]...)
			from = pos + n + m
		}
		pos += n + m
	}
	if undecoded == nil { // the name comes first when a filer marshals an entry
		undecoded = data[from:len(data):len(data)]
	} else {
		undecoded = append(undecoded, data[from:]...)
	}
	if len(undecoded) > 0 {
		entry.ProtoReflect().SetUnknown(undecoded)
	}
	return entry, true
}
