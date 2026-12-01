package s3notification

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
	"github.com/seaweedfs/seaweedfs/weed/util/netguard"
)

const (
	webhookTimeout = 30 * time.Second
	// webhookErrorBodyLimit is how much of a refusal's body is kept for the log.
	webhookErrorBodyLimit = 256
	maxWebhookRedirects   = 10
)

// destination delivers a batch of records in order; nil means the
// destination took all of them.
type destination interface {
	Send(ctx context.Context, records []*schema_pb.RecordValue) error
}

// recordsBody renders records as the {"Records":[...]} body a destination sends.
type recordsBody func(records []*schema_pb.RecordValue) ([]byte, error)

// renderRecords stands in for the record renderer until it lands.
var renderRecords recordsBody = func(records []*schema_pb.RecordValue) ([]byte, error) {
	return nil, errors.New("no renderer for bucket event records")
}

// rendersAlone reports a record that must be the only one in its body, an
// s3:TestEvent; it stands in for the renderer's test until it lands.
var rendersAlone = func(r *schema_pb.RecordValue) bool { return false }

// webhook POSTs a batch as one {"Records":[...]} body, a test event in its
// own body, and takes any 2xx as delivered.
type webhook struct {
	endpoint string
	token    string
	render   recordsBody
	client   *http.Client
}

func newWebhook(t *Target) *webhook {
	return &webhook{
		endpoint: t.Endpoint,
		token:    t.BearerToken,
		render:   renderRecords,
		client: &http.Client{
			Timeout: webhookTimeout,
			Transport: &http.Transport{
				// no proxy, so the dialer checks the address actually connected to
				Proxy:               nil,
				DialContext:         netguard.DialContext(t.Endpoint, netguard.Local),
				ForceAttemptHTTP2:   true,
				MaxIdleConnsPerHost: 4,
				IdleConnTimeout:     90 * time.Second,
				TLSHandshakeTimeout: 10 * time.Second,
			},
			CheckRedirect: sameHostRedirect,
		},
	}
}

// sameHostRedirect follows a redirect only to the endpoint's own host and
// never from https to http, so the token and records stay with the endpoint
// the operator configured.
func sameHostRedirect(req *http.Request, via []*http.Request) error {
	if len(via) >= maxWebhookRedirects {
		return fmt.Errorf("stopped after %d redirects", len(via))
	}
	from := via[0].URL
	if req.URL.Host != from.Host || (from.Scheme == "https" && req.URL.Scheme != "https") {
		return fmt.Errorf("refusing redirect from %s://%s to %s://%s", from.Scheme, from.Host, req.URL.Scheme, req.URL.Host)
	}
	return nil
}

func (w *webhook) Send(ctx context.Context, records []*schema_pb.RecordValue) error {
	if u, err := url.Parse(w.endpoint); err != nil {
		return err
	} else if netguard.IsMetadataHost(u.Hostname()) {
		return fmt.Errorf("endpoint %s targets the instance metadata service", u.Hostname())
	}
	start := 0
	for i, r := range records {
		if !rendersAlone(r) {
			continue
		}
		if err := w.postRecords(ctx, records[start:i]); err != nil {
			return err
		}
		if err := w.postRecords(ctx, records[i:i+1]); err != nil {
			return err
		}
		start = i + 1
	}
	return w.postRecords(ctx, records[start:])
}

func (w *webhook) postRecords(ctx context.Context, records []*schema_pb.RecordValue) error {
	if len(records) == 0 {
		return nil
	}
	body, err := w.render(records)
	if err != nil {
		return fmt.Errorf("render %d records: %w", len(records), err)
	}
	return w.post(ctx, body)
}

func (w *webhook) post(ctx context.Context, body []byte) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, w.endpoint, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if w.token != "" {
		req.Header.Set("Authorization", "Bearer "+w.token)
	}
	resp, err := w.client.Do(req)
	if err != nil {
		var urlErr *url.Error
		if errors.As(err, &urlErr) {
			// the URL may carry credentials in its query; the cause is enough
			return fmt.Errorf("post: %w", urlErr.Err)
		}
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 == 2 {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64*1024))
		return nil
	}
	detail, _ := io.ReadAll(io.LimitReader(resp.Body, webhookErrorBodyLimit))
	return fmt.Errorf("endpoint answered %s: %s", resp.Status, bytes.TrimSpace(detail))
}
