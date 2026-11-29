package main

import (
	"container/list"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// The model keeps a chronological event log and deletes an evicted key's
// entire history. It does not store per-daemon timestamps or an LRU list.
func FuzzReadOverlap(f *testing.F) {
	f.Add(byte(2), []byte{0, 0, 0, 16, 1, 16, 1, 0, 9, 8, 0, 16})
	f.Add(byte(0), []byte{0, 0, 0, 1, 0, 16})
	f.Fuzz(func(t *testing.T, capacityByte byte, operations []byte) {
		type observationEvent struct {
			key    requestKey
			daemon int
			at     int
		}
		capacity := int(capacityByte%8) + 1
		seconds := 1
		h := history{capacity: capacity, entries: map[requestKey]*list.Element{}, now: func() time.Time { return time.Unix(int64(seconds), 0) }}
		var log []observationEvent
		clockSteps := []int{0, 1, 30, 31, 120, 121, 300, 301}
		for i := 0; i+1 < len(operations) && i < 256; i += 2 {
			seconds += clockSteps[operations[i]%8]
			data := operations[i+1]
			key := requestKey{method: []string{"identity", "record", "page"}[int(data>>5)%3]}
			key.hash[0] = data % 16
			daemon := int(data>>4) & 1
			lastUse := map[requestKey]int{}
			var want [3]bool
			for j, e := range log {
				lastUse[e.key] = j
				if e.key == key && e.daemon != daemon {
					for n, limit := range []int{30, 120, 300} {
						want[n] = want[n] || seconds-e.at <= limit
					}
				}
			}
			var wantEviction bool
			if _, present := lastUse[key]; !present && len(lastUse) == capacity {
				oldest := len(log)
				for _, last := range lastUse {
					if last < oldest {
						oldest = last
					}
				}
				evicted := log[oldest]
				wantEviction = seconds-evicted.at <= 300
				kept := log[:0]
				for _, e := range log {
					if e.key != evicted.key {
						kept = append(kept, e)
					}
				}
				log = kept
			}
			got, evicted := h.record(key, daemon)
			if got != want || evicted != wantEviction {
				t.Fatalf("operation %d: matches %v (want %v), eviction %v (want %v)", i/2, got, want, evicted, wantEviction)
			}
			log = append(log, observationEvent{key, daemon, seconds})
		}
	})
}

func TestObservationMetrics(t *testing.T) {
	handler := handler(10)
	request := func(method, path, body string) *httptest.ResponseRecorder {
		t.Helper()
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httptest.NewRequest(method, path, strings.NewReader(body)))
		return w
	}
	key := strings.Repeat("ab", 32)
	body := `{"daemon":"helix","method":"record","key":"` + key + `"}`
	for _, invalid := range []string{body + body, strings.Replace(body, "helix", "other", 1), strings.Replace(body, "record", "getFoo", 1), strings.Replace(body, key, "did:plc:foo", 1), strings.Replace(body, key, strings.Repeat("a", 513), 1)} {
		if w := request(http.MethodPost, "/v1/observations", invalid); w.Code != http.StatusBadRequest {
			t.Fatalf("invalid observation returned %d", w.Code)
		}
	}
	for _, input := range []string{body, body, strings.Replace(body, "helix", "trifolium", 1)} {
		if w := request(http.MethodPost, "/v1/observations", input); w.Code != http.StatusNoContent {
			t.Fatalf("observation returned %d: %s", w.Code, w.Body)
		}
	}
	result := request(http.MethodGet, "/metrics", "")
	b, err := io.ReadAll(result.Result().Body)
	if err != nil {
		t.Fatal(err)
	}
	output := string(b)
	for _, expected := range []string{`terrarium_read_observer_requests_total{daemon="helix",method="record"} 2`, `terrarium_read_observer_cross_daemon_matches_total{daemon="helix",method="record",window="30s"} 0`, `terrarium_read_observer_cross_daemon_matches_total{daemon="trifolium",method="record",window="30s"} 1`} {
		if !strings.Contains(output, expected) {
			t.Fatalf("missing metric %s", expected)
		}
	}
	if strings.Contains(output, key) {
		t.Error("metric exposed request key")
	}
}
