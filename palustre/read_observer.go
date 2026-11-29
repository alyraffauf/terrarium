package palustre

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"time"

	"github.com/bluesky-social/indigo/xrpc"
	"github.com/prometheus/client_golang/prometheus"
)

// The measurement service receives only fingerprints. Each daemon still makes
// and validates its own upstream requests.
type readObservation struct {
	Daemon string `json:"daemon"`
	Method string `json:"method"`
	Key    string `json:"key"`
}

type queuedObservation struct {
	readObservation
	at time.Time
}

type readObserver struct {
	url, daemon string
	queue       chan queuedObservation
	deliveries  *prometheus.CounterVec
}

func (api *Session) StartReadObserver(ctx context.Context, daemon, baseURL string) (func(), error) {
	if baseURL == "" {
		return func() {}, nil
	}
	u, err := url.Parse(baseURL)
	if err != nil || u.Hostname() == "" || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return nil, errors.New("read observer requires an HTTP base URL")
	}
	o := &readObserver{
		url: u.JoinPath("v1/observations").String(), daemon: daemon, queue: make(chan queuedObservation, 256),
		deliveries: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "terrarium_read_observation_deliveries_total", Help: "Public read observations by delivery outcome."}, []string{"result"}),
	}
	api.readObserver = o
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		o.deliver(ctx)
	}()
	return func() { cancel(); <-done }, nil
}

func (o *readObserver) record(method, host, endpoint string, params map[string]any) {
	// Maps encode in sorted key order. Including the endpoint and all options
	// distinguishes record keys, pagination cursors, page sizes and PDS moves.
	input, err := json.Marshal([]any{host, endpoint, params})
	if err != nil {
		return
	}
	key := sha256.Sum256(input)
	event := queuedObservation{readObservation{o.daemon, method, hex.EncodeToString(key[:])}, time.Now()}
	select {
	case o.queue <- event:
	default:
		o.deliveries.WithLabelValues("queue_full").Inc()
	}
}

func (o *readObserver) deliver(ctx context.Context) {
	client := &http.Client{Timeout: time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			return
		case e := <-o.queue:
			// The server timestamps arrivals. Drop stale observations after an
			// outage to keep the shortest measurement window (30s) meaningful.
			if time.Since(e.at) > time.Second {
				o.deliveries.WithLabelValues("expired").Inc()
				continue
			}
			if o.send(ctx, client, e.readObservation) {
				o.deliveries.WithLabelValues("sent").Inc()
			} else {
				o.deliveries.WithLabelValues("failed").Inc()
			}
		}
	}
}

func (o *readObserver) send(ctx context.Context, client *http.Client, observation readObservation) bool {
	body, _ := json.Marshal(observation)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, o.url, bytes.NewReader(body))
	if err != nil {
		return false
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := client.Do(req)
	if err != nil {
		return false
	}
	defer res.Body.Close()
	return res.StatusCode == http.StatusNoContent
}

type observedPDSClient struct {
	upstream *xrpc.Client
	observer *readObserver
}

func (c observedPDSClient) LexDo(ctx context.Context, method, encoding, endpoint string, params map[string]any, body, out any) error {
	client := c.upstream
	err := client.LexDo(ctx, method, encoding, endpoint, params, body, out)
	if err != nil || method != http.MethodGet || body != nil || client.Auth != nil || client.AdminToken != nil || len(client.Headers) != 0 || (client.Client != nil && client.Client.Jar != nil) {
		return err
	}
	if collection, _ := params["collection"].(string); collection != FollowCollection && collection != "app.bsky.graph.block" {
		return nil
	}
	switch endpoint {
	case "com.atproto.repo.getRecord":
		c.observer.record("record", client.Host, endpoint, params)
	case "com.atproto.repo.listRecords":
		c.observer.record("page", client.Host, endpoint, params)
	}
	return nil
}
