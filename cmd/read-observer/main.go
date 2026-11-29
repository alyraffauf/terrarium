package main

import (
	"container/list"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"io"
	"log"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

var windows = [...]struct {
	label    string
	duration time.Duration
}{{"30s", 30 * time.Second}, {"2m", 2 * time.Minute}, {"5m", 5 * time.Minute}}

type requestKey struct {
	method string
	hash   [sha256.Size]byte
}

type entry struct {
	key      requestKey
	lastSeen [2]time.Time
}

type history struct {
	mu       sync.Mutex
	capacity int
	entries  map[requestKey]*list.Element
	recent   list.List
	now      func() time.Time
}

// record checks when the other daemon last read this key. An eviction before the
// longest window expires means measured overlap may undercount actual overlap.
func (h *history) record(key requestKey, daemon int) (matches [len(windows)]bool, evicted bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	now := h.now()
	element := h.entries[key]
	if element == nil {
		if h.recent.Len() == h.capacity {
			old := h.recent.Remove(h.recent.Back()).(*entry)
			delete(h.entries, old.key)
			latest := old.lastSeen[0]
			if old.lastSeen[1].After(latest) {
				latest = old.lastSeen[1]
			}
			evicted = now.Sub(latest) <= windows[len(windows)-1].duration
		}
		element = h.recent.PushFront(&entry{key: key})
		h.entries[key] = element
	} else {
		h.recent.MoveToFront(element)
	}
	e := element.Value.(*entry)
	previous := e.lastSeen[1-daemon]
	for i, window := range windows {
		matches[i] = !previous.IsZero() && now.Sub(previous) <= window.duration
	}
	e.lastSeen[daemon] = now
	return matches, evicted
}

type observation struct {
	Daemon string `json:"daemon"`
	Method string `json:"method"`
	Key    string `json:"key"`
}

func (o observation) parse() (requestKey, int, bool) {
	var key requestKey
	daemon := 0
	switch o.Daemon {
	case "helix":
	case "trifolium":
		daemon = 1
	default:
		return key, 0, false
	}
	switch o.Method {
	case "identity", "page", "record":
		key.method = o.Method
	default:
		return key, 0, false
	}
	if len(o.Key) != 2*sha256.Size || o.Key != strings.ToLower(o.Key) {
		return key, 0, false
	}
	_, err := hex.Decode(key.hash[:], []byte(o.Key))
	return key, daemon, err == nil
}

func handler(capacity int) http.Handler {
	h := &history{capacity: capacity, entries: make(map[requestKey]*list.Element), now: time.Now}
	requests := prometheus.NewCounterVec(prometheus.CounterOpts{Name: "terrarium_read_observer_requests_total", Help: "Accepted successful public read observations."}, []string{"daemon", "method"})
	matches := prometheus.NewCounterVec(prometheus.CounterOpts{Name: "terrarium_read_observer_cross_daemon_matches_total", Help: "Reads also observed from the other daemon within the lookback window."}, []string{"daemon", "method", "window"})
	evictions := prometheus.NewCounter(prometheus.CounterOpts{Name: "terrarium_read_observer_evictions_total", Help: "Keys evicted while still inside the longest lookback window."})
	reg := prometheus.NewRegistry()
	reg.MustRegister(requests, matches, evictions)
	for _, daemon := range []string{"helix", "trifolium"} {
		for _, method := range []string{"identity", "page", "record"} {
			requests.WithLabelValues(daemon, method)
			for _, w := range windows {
				matches.WithLabelValues(daemon, method, w.label)
			}
		}
	}
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	for _, path := range []string{"/healthz", "/readyz"} {
		mux.HandleFunc("GET "+path, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	}
	mux.HandleFunc("POST /v1/observations", func(w http.ResponseWriter, r *http.Request) {
		var o observation
		d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 512))
		d.DisallowUnknownFields()
		if err := d.Decode(&o); err != nil || d.Decode(new(any)) != io.EOF {
			http.Error(w, "invalid observation", http.StatusBadRequest)
			return
		}
		key, daemon, ok := o.parse()
		if !ok {
			http.Error(w, "invalid observation", http.StatusBadRequest)
			return
		}
		overlap, evicted := h.record(key, daemon)
		requests.WithLabelValues(o.Daemon, o.Method).Inc()
		for i, match := range overlap {
			if match {
				matches.WithLabelValues(o.Daemon, o.Method, windows[i].label).Inc()
			}
		}
		if evicted {
			evictions.Inc()
		}
		w.WriteHeader(http.StatusNoContent)
	})
	return mux
}

func main() {
	listen := flag.String("listen", ":8080", "HTTP listener address")
	capacity := flag.Int("capacity", 100_000, "Maximum number of distinct request keys retained")
	flag.Parse()
	if *capacity < 1 {
		log.Fatal("capacity must be positive")
	}
	s := &http.Server{Addr: *listen, Handler: handler(*capacity), ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 5 * time.Second, WriteTimeout: 10 * time.Second, IdleTimeout: 60 * time.Second}
	log.Fatal(s.ListenAndServe())
}
