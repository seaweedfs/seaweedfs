//go:build subprocess && chunkstore_integration

package main_test

import (
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/nvme"
)

func TestInitiatorFlushRetriesTransientCompletion(t *testing.T) {
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()
	_ = server.SetDeadline(time.Now().Add(5 * time.Second))
	c := &nvmeInitiator{io: client, r: nvme.NewReader(client), w: nvme.NewWriter(client)}
	done := make(chan error, 1)
	go func() {
		r, w := nvme.NewReader(server), nvme.NewWriter(server)
		for i := 0; i < 6; i++ {
			h, err := r.Dequeue()
			if err != nil {
				done <- err
				return
			}
			if h.Type != 4 {
				done <- fmt.Errorf("command type %d", h.Type)
				return
			}
			var cmd nvme.CapsuleCommand
			if err = r.Receive(&cmd); err != nil {
				done <- err
				return
			}
			if cmd.OpCode != 0 || cmd.CID != uint16(i+1) {
				done <- fmt.Errorf("retry command %+v", cmd)
				return
			}
			resp := nvme.CapsuleResponse{CID: cmd.CID}
			if i < 5 {
				resp.Status = 0x0104
			}
			if err = w.SendHeaderOnly(5, &resp, 16); err != nil {
				done <- err
				return
			}
		}
		done <- nil
	}()
	c.flush(t)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}
