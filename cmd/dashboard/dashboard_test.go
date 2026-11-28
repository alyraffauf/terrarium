package main

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestServicesIsolatesBrokenScrapes(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/healthy/metrics" {
			io.WriteString(w, "# TYPE terrarium_pending_accounts gauge\nterrarium_pending_accounts{lane=\"follow\"} 0\n")
			return
		}
		http.Error(w, "busy", 503)
	}))
	defer upstream.Close()
	d := dashboard{client: upstream.Client(), daemons: map[string]string{"helix": upstream.URL + "/healthy", "trifolium": upstream.URL + "/busy"}}
	w := httptest.NewRecorder()
	d.handler(t.TempDir()).ServeHTTP(w, httptest.NewRequest("GET", "/api/services", nil))
	var data struct{ Services []service }
	if err := json.Unmarshal(w.Body.Bytes(), &data); err != nil {
		t.Fatal(err)
	}
	if len(data.Services) != 4 {
		t.Fatal(data)
	}
	for _, daemon := range data.Services {
		switch daemon.Name {
		case "helix":
			if !daemon.Healthy || len(daemon.Metrics) != 1 || daemon.Metrics[0].Value != 0 || daemon.Metrics[0].Labels["lane"] != "follow" {
				t.Fatal(daemon)
			}
		case "trifolium":
			if !daemon.Configured || daemon.Healthy || daemon.Error == "" {
				t.Fatal(daemon)
			}
		default:
			if daemon.Configured || daemon.Healthy {
				t.Fatal(daemon)
			}
		}
	}
}

func TestPreviewForwardsOnlyTheDedicatedOperation(t *testing.T) {
	const body = `{"cluster":"garden","threshold":2,"targets":[]}`
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		data, _ := io.ReadAll(r.Body)
		if r.URL.RequestURI() != "/api/v1/preview" || r.Method != "POST" || string(data) != body {
			t.Errorf("unexpected request %s %s %s", r.Method, r.URL, data)
		}
		w.WriteHeader(422)
		io.WriteString(w, "Unknown cluster.\n")
	}))
	defer upstream.Close()
	d := dashboard{client: upstream.Client(), analytics: upstream.URL}
	handler := d.handler(t.TempDir())
	for _, tc := range []struct {
		method, path string
		want         int
	}{
		{"POST", "/api/trifolium/preview?debug=true", 422},
		{"DELETE", "/api/trifolium/preview", 405},
		{"POST", "/api/trifolium/publish", 405},
	} {
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httptest.NewRequest(tc.method, tc.path, strings.NewReader(body)))
		if tc.want == 422 && !strings.Contains(w.Body.String(), `"error":"Unknown cluster."`) {
			t.Fatal(w.Body.String())
		}
		if w.Code != tc.want {
			t.Errorf("%s %s returned %d", tc.method, tc.path, w.Code)
		}
	}
}

func TestHistoryPreservesMissingAndZeroSamples(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/query_range" || !strings.Contains(r.URL.Query().Get("query"), `{daemon="helix"}`) {
			t.Error(r.URL)
		}
		io.WriteString(w, `{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"series":"Added"},"values":[[500,"0"],[510,"NaN"],[520,"3.5"]]}]}}`)
	}))
	defer upstream.Close()
	d := dashboard{client: upstream.Client(), prometheus: upstream.URL, daemons: map[string]string{"helix": ""}}
	w := httptest.NewRecorder()
	d.handler(t.TempDir()).ServeHTTP(w, httptest.NewRequest("GET", "/api/history?service=helix", nil))
	var data struct{ Series []series }
	if err := json.Unmarshal(w.Body.Bytes(), &data); err != nil {
		t.Fatal(err)
	}
	if len(data.Series) != 1 || data.Series[0].Name != "Added" || len(data.Series[0].Points) != 2 || data.Series[0].Points[0] != [2]float64{500, 0} || data.Series[0].Points[1] != [2]float64{520, 3.5} {
		t.Fatal(data)
	}
}
