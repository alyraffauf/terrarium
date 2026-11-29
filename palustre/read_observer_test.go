package palustre

import (
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/bluesky-social/indigo/xrpc"
)

// A read has one fingerprint regardless of the daemon or construction order.
// Moving any boundary between adjacent inputs must produce a different key.
func FuzzReadObservationFingerprint(f *testing.F) {
	f.Add("pds.one", "did:example:alice", "page1", 100)
	f.Fuzz(func(t *testing.T, host, actor, cursor string, limit int) {
		// XRPC params contain UTF-8 strings from decoded JSON/AT URIs.
		if !utf8.ValidString(host) || !utf8.ValidString(actor) || !utf8.ValidString(cursor) || len(host)+len(actor)+len(cursor) > 8192 {
			t.Skip()
		}
		queue := make(chan queuedObservation, 2)
		helix := readObserver{daemon: "helix", queue: queue}
		trifolium := readObserver{daemon: "trifolium", queue: queue}
		const endpoint = "com.atproto.repo.listRecords"
		params := map[string]any{"repo": actor, "collection": FollowCollection, "cursor": cursor, "limit": limit}
		helix.record("page", host, endpoint, params)
		expected := (<-queue).Key
		other := map[string]any{"limit": limit, "cursor": cursor, "collection": FollowCollection, "repo": actor}
		trifolium.record("page", host, endpoint, other)
		if (<-queue).Key != expected {
			t.Fatal("same request across daemons had different keys")
		}
		for _, field := range []string{"host", "repo", "collection", "cursor", "limit", "endpoint"} {
			changedHost, changedEndpoint := host, endpoint
			copy := map[string]any{}
			for k, v := range params {
				copy[k] = v
			}
			switch field {
			case "host":
				changedHost += "x"
			case "endpoint":
				changedEndpoint += "x"
			case "limit":
				copy[field] = limit + 1
			default:
				copy[field] = copy[field].(string) + "x"
			}
			trifolium.record("page", changedHost, changedEndpoint, copy)
			if (<-queue).Key == expected {
				t.Fatalf("fingerprint ignored %s", field)
			}
		}
	})
}

func TestReadObserverOnlyDeliversPublicCacheCandidates(t *testing.T) {
	const did = "did:example:alice"
	source := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("cursor") == "unavailable" {
			w.WriteHeader(503)
			return
		}
		if strings.Contains(r.URL.Path, "resolveMiniDoc") {
			_, _ = w.Write([]byte(`{"did":"did:example:alice","handle":"alice.test","pds":"https://pds.example"}`))
			return
		}
		_, _ = w.Write([]byte("{}"))
	}))
	defer source.Close()
	delivered := make(chan readObservation, 10)
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "POST" || r.URL.Path != "/v1/observations" {
			t.Errorf("unexpected observer request %s %s", r.Method, r.URL.Path)
		}
		var e readObservation
		if err := json.NewDecoder(r.Body).Decode(&e); err != nil {
			t.Error(err)
		}
		delivered <- e
		w.WriteHeader(http.StatusNoContent)
	}))
	defer collector.Close()
	api := Session{HTTP: source.Client(), Config: Config{Slingshot: source.URL}}
	close, err := api.StartReadObserver(t.Context(), "helix", collector.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer close()
	ctx := t.Context()
	if _, _, err := api.CachedDID(ctx, did); err != nil {
		t.Fatal(err)
	} // eligible cache miss
	if _, _, err := api.CachedDID(ctx, did); err != nil {
		t.Fatal(err)
	} // local hit
	if _, err := api.RefreshDID(ctx, did); err != nil {
		t.Fatal(err)
	} // must be fresh
	upstream := &xrpc.Client{Host: source.URL, Client: source.Client()}
	reader := api.PDSVerificationClient(upstream)
	params := map[string]any{"repo": did, "collection": FollowCollection}
	call := func(method, endpoint string) error {
		var out map[string]any
		return reader.LexDo(ctx, method, "", endpoint, params, nil, &out)
	}
	for _, endpoint := range []string{"com.atproto.repo.listRecords", "com.atproto.repo.getRecord", "com.atproto.sync.getRepoStatus"} {
		if err := call("GET", endpoint); err != nil {
			t.Fatal(err)
		}
	}
	upstream.Auth = &xrpc.AuthInfo{AccessJwt: "private"}
	if err := call("GET", "com.atproto.repo.getRecord"); err != nil {
		t.Fatal(err)
	}
	upstream.Auth = nil
	if err := call("POST", "com.atproto.repo.createRecord"); err != nil {
		t.Fatal(err)
	}
	params["cursor"] = "unavailable"
	if err := call("GET", "com.atproto.repo.listRecords"); err == nil {
		t.Fatal("upstream failure lost")
	}
	delete(params, "cursor")
	params["cursor"] = "last"
	if err := call("GET", "com.atproto.repo.listRecords"); err != nil {
		t.Fatal(err)
	}
	for _, method := range []string{"identity", "page", "record", "page"} {
		select {
		case e := <-delivered:
			key, err := hex.DecodeString(e.Key)
			if err != nil || len(key) != 32 || e.Method != method || e.Daemon != "helix" {
				t.Fatalf("unexpected observation %+v", e)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("missing %s observation", method)
		}
	}
}
