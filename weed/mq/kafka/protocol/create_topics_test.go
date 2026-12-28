package protocol

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"strings"
	"sync"
	"testing"
)

type createdTopicsMQHandler struct {
	FastMockHandler
	mu      sync.Mutex
	created map[string]int32
}

func (h *createdTopicsMQHandler) TopicExists(string) bool { return false }

func (h *createdTopicsMQHandler) CreateTopic(name string, partitions int32) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.created[name] = partitions
	return nil
}

// The topic count must not be taken for a count of tagged fields: with enough topics
// their bytes parse as tagged fields, and the topics are read from the middle of the request.
func TestCreateTopicsV5WithManyTopics(t *testing.T) {
	for _, headerTagsInBody := range []bool{false, true} {
		for _, count := range []int{1, 5, 20, 40, 200} {
			t.Run(fmt.Sprintf("%d topics, header tags %v", count, headerTagsInBody), func(t *testing.T) {
				var request []byte
				if headerTagsInBody {
					request = append(request, 0)
				}
				request = append(request, EncodeUvarint(uint32(count+1))...)
				for i := range count {
					name := fmt.Sprintf("topic-%d", i)
					request = append(request, EncodeUvarint(uint32(len(name)+1))...)
					request = append(request, name...)
					request = binary.BigEndian.AppendUint32(request, 3)
					request = binary.BigEndian.AppendUint16(request, 1)
					request = append(request, 1, 1, 0) // no assignments, no configs, no tagged fields
				}
				request = binary.BigEndian.AppendUint32(request, 60000)
				request = append(request, 0, 0) // validate_only, tagged fields

				mq := &createdTopicsMQHandler{created: make(map[string]int32)}
				if _, err := (&Handler{seaweedMQHandler: mq}).handleCreateTopics(1, 5, request); err != nil {
					t.Fatalf("create topics: %v", err)
				}
				if len(mq.created) != count {
					t.Fatalf("created %d topics, want %d", len(mq.created), count)
				}
				for name, partitions := range mq.created {
					if partitions != 3 {
						t.Fatalf("%s has %d partitions, want 3", name, partitions)
					}
				}
			})
		}
	}
}

// A dry run answers as the creation would and creates nothing.
func TestCreateTopicsValidateOnly(t *testing.T) {
	for _, version := range []uint16{1, 2, 4, 5} {
		for _, validateOnly := range []bool{false, true} {
			for topic, partitions := range map[string]uint32{"orders": 3, "_schemas": 1, "too-many": 2521} {
				var request []byte
				if version < 5 {
					request = binary.BigEndian.AppendUint32(request, 1)
					request = binary.BigEndian.AppendUint16(request, uint16(len(topic)))
					request = append(request, topic...)
					request = binary.BigEndian.AppendUint32(request, partitions)
					request = append(request, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0)
				} else {
					request = append(request, 2, byte(len(topic)+1))
					request = append(request, topic...)
					request = binary.BigEndian.AppendUint32(request, partitions)
					request = append(request, 0, 1, 1, 1, 0)
				}
				request = binary.BigEndian.AppendUint32(request, 60000)
				want, wantCode := 1, []byte{0, 0}
				if topic == "too-many" {
					want, wantCode = 0, []byte{0xff, 0xff}
				}
				if validateOnly {
					request, want = append(request, 1), 0
				} else {
					request = append(request, 0)
				}
				if version >= 5 {
					request = append(request, 0) // tagged fields
				}

				mq := &createdTopicsMQHandler{created: make(map[string]int32)}
				response, err := (&Handler{seaweedMQHandler: mq}).handleCreateTopics(1, version, request)
				if err != nil {
					t.Fatalf("v%d: %v", version, err)
				}
				if len(mq.created) != want {
					t.Errorf("v%d %s, validate only %t: created %v", version, topic, validateOnly, mq.created)
				}
				_, errorCode, _ := bytes.Cut(response, []byte(topic))
				if !bytes.HasPrefix(errorCode, wantCode) {
					t.Errorf("v%d %s, validate only %t: answered %x", version, topic, validateOnly, response)
				}
			}
		}
	}
}

// librdkafka creates topics with v4. The header parser took the 7 of the client_id "rdkafka"
// for a count of tagged fields and skipped the first topics with them.
func TestRequestHeaderKeepsTheBody(t *testing.T) {
	for _, version := range []uint16{4, 5} {
		for _, count := range []int{1, 5, 20, 40} {
			var body []byte
			body = binary.BigEndian.AppendUint32(body, uint32(count))
			for i := range count {
				name := fmt.Sprintf("topic-%d", i)
				body = binary.BigEndian.AppendUint16(body, uint16(len(name)))
				body = append(body, name...)
				body = append(body, 0, 0, 0, 1, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0)
			}
			request := []byte{0, byte(APIKeyCreateTopics), 0, byte(version), 0, 0, 0, 1, 0, 7}
			request = append(append(request, "rdkafka"...), body...)
			header, got, err := ParseRequestHeader(request)
			if err != nil {
				t.Fatalf("v%d, %d topics: %v", version, count, err)
			}
			if !bytes.Equal(got, body) {
				t.Errorf("v%d, %d topics: body starts %x, want %x", version, count, got[:16], body[:16])
			}
			if header.ClientID == nil || *header.ClientID != "rdkafka" {
				t.Errorf("v%d, %d topics: client id %v", version, count, header.ClientID)
			}
		}
	}
}

// The first length byte of a client_id longer than 255 bytes is not zero.
func TestRequestHeaderWithALongClientID(t *testing.T) {
	clientID := strings.Repeat("c", 300)
	request := []byte{0, byte(APIKeyCreateTopics), 0, 5, 0, 0, 0, 1, 1, 44}
	request = append(append(request, clientID...), "body"...)
	header, body, err := ParseRequestHeader(request)
	if err != nil {
		t.Fatal(err)
	}
	if header.ClientID == nil || *header.ClientID != clientID || string(body) != "body" {
		t.Fatalf("got client id %v and body %q", header.ClientID, body)
	}
}
