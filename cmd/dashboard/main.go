package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"
)

var daemonNames = []string{"capensis", "helix", "cordata", "trifolium"}

type dashboard struct {
	daemons    map[string]string
	prometheus string
	analytics  string
	client     *http.Client
}

func main() {
	address := flag.String("listen", ":8080", "Dashboard HTTP listener address")
	assets := flag.String("assets", "dashboard/web/dist", "Built dashboard frontend directory")
	prometheus := flag.String("prometheus", "", "Prometheus base URL")
	analytics := flag.String("trifolium-analytics", "", "Trifolium analytics base URL")
	endpoints := map[string]*string{}
	for _, name := range daemonNames {
		endpoints[name] = flag.String(name, "", name+" metrics base URL")
	}
	flag.Parse()
	all := []*string{prometheus, analytics}
	for _, endpoint := range endpoints {
		all = append(all, endpoint)
	}
	for _, endpoint := range all {
		if *endpoint == "" {
			continue
		}
		u, err := url.Parse(*endpoint)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || u.User != nil {
			log.Fatal("Upstream URLs must be HTTP(S) base URLs without credentials, queries or fragments")
		}
		*endpoint = strings.TrimRight(*endpoint, "/")
	}
	d := &dashboard{
		client:  &http.Client{Timeout: 45 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }},
		daemons: map[string]string{}, prometheus: *prometheus, analytics: *analytics,
	}
	for name, endpoint := range endpoints {
		d.daemons[name] = *endpoint
	}
	if _, err := os.Stat(filepath.Join(*assets, "index.html")); err != nil {
		log.Fatal(err)
	}
	server := &http.Server{Addr: *address, Handler: d.handler(*assets), ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 15 * time.Second, WriteTimeout: 60 * time.Second, IdleTimeout: 60 * time.Second}
	log.Fatal(server.ListenAndServe())
}

func (d *dashboard) handler(assets string) http.Handler {
	mux := http.NewServeMux()
	for _, path := range []string{"/healthz", "/readyz"} {
		mux.HandleFunc("GET "+path, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	}
	mux.HandleFunc("GET /api/services", d.services)
	mux.HandleFunc("GET /api/history", d.history)
	mux.HandleFunc("GET /api/trifolium/clusters", d.analyticsRoute("/api/v1/clusters"))
	mux.HandleFunc("GET /api/trifolium/target-labels", d.analyticsRoute("/api/v1/target-labels"))
	mux.HandleFunc("POST /api/trifolium/preview", d.analyticsRoute("/api/v1/preview"))
	mux.Handle("GET /api/", http.NotFoundHandler())
	mux.Handle("GET /", http.FileServer(http.Dir(assets)))
	return mux
}

func jsonResponse(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func fail(w http.ResponseWriter, status int, message string) {
	jsonResponse(w, status, map[string]string{"error": message})
}

func readLimited(r io.Reader, limit int64) ([]byte, error) {
	data, err := io.ReadAll(io.LimitReader(r, limit+1))
	if int64(len(data)) > limit {
		return nil, fmt.Errorf("response exceeds %d bytes", limit)
	}
	return data, err
}

func (d *dashboard) get(ctx context.Context, endpoint string) ([]byte, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, err
	}
	response, err := d.client.Do(request)
	if err != nil {
		return nil, err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("upstream returned HTTP %d", response.StatusCode)
	}
	return readLimited(response.Body, 4<<20)
}

func (d *dashboard) analyticsRoute(path string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if d.analytics == "" {
			fail(w, 503, "Trifolium analytics is not configured.")
			return
		}
		var body io.Reader
		if r.Method == http.MethodPost {
			data, err := readLimited(r.Body, 64<<10)
			if err != nil {
				fail(w, 413, "Preview request is too large.")
				return
			}
			body = bytes.NewReader(data)
		}
		req, err := http.NewRequestWithContext(r.Context(), r.Method, d.analytics+path, body)
		if err != nil {
			fail(w, 500, "Invalid analytics endpoint.")
			return
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := d.client.Do(req)
		if err != nil {
			fail(w, 502, "Trifolium analytics is unavailable.")
			return
		}
		defer resp.Body.Close()
		data, err := readLimited(resp.Body, 8<<20)
		if err == nil && resp.StatusCode >= 400 && resp.StatusCode < 500 && !json.Valid(data) {
			message := strings.TrimSpace(string(data))
			if message == "" || len(message) > 512 {
				message = "Trifolium rejected the request."
			}
			fail(w, resp.StatusCode, message)
			return
		}
		if err != nil || !json.Valid(data) || (resp.StatusCode >= 300 && resp.StatusCode < 400) {
			fail(w, 502, "Invalid response from Trifolium analytics.")
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		w.WriteHeader(resp.StatusCode)
		_, _ = w.Write(data)
	}
}
