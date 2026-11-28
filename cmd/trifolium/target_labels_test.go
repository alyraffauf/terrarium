package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/alyraffauf/terrarium/palustre"
)

func TestTargetLabelsOnlyResolvesConfiguredTargets(t *testing.T) {
	const did = "did:example:configured"
	sl := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("identifier") != did {
			t.Errorf("unexpected resolver query %s", r.URL)
		}
		json.NewEncoder(w).Encode(map[string]string{"did": did, "handle": "garden.example", "pds": "https://pds.example"})
	}))
	defer sl.Close()
	api := analyticsAPI{service: &service{targets: map[string]bool{did: true}, api: &palustre.Session{Config: palustre.Config{Slingshot: sl.URL}, HTTP: sl.Client()}}}
	w := httptest.NewRecorder()
	api.targetLabels().ServeHTTP(w, httptest.NewRequest("GET", "/api/v1/target-labels?did=did:example:unconfigured", nil))
	var result struct{ Labels map[string]string }
	if err := json.Unmarshal(w.Body.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	if len(result.Labels) != 1 || result.Labels[did] != "garden.example" {
		t.Fatal(result)
	}
}
