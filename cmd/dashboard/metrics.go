package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
)

type metric struct {
	Name   string            `json:"name"`
	Value  float64           `json:"value"`
	Labels map[string]string `json:"labels"`
}
type service struct {
	Name       string   `json:"name"`
	Configured bool     `json:"configured"`
	Healthy    bool     `json:"healthy"`
	Error      string   `json:"error,omitempty"`
	Metrics    []metric `json:"metrics"`
}

func (d *dashboard) services(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 7*time.Second)
	defer cancel()
	result := make([]service, len(daemonNames))
	var wg sync.WaitGroup
	for i, name := range daemonNames {
		result[i] = service{Name: name, Configured: d.daemons[name] != "", Metrics: []metric{}}
		if !result[i].Configured {
			continue
		}
		wg.Go(func() {
			data, err := d.get(ctx, d.daemons[name]+"/metrics")
			if err != nil {
				result[i].Error = "Metrics endpoint unavailable."
				return
			}
			samples, err := parseMetrics(data)
			if err != nil {
				result[i].Error = "Could not read the metrics response."
				return
			}
			result[i].Metrics = samples
			result[i].Healthy = true
		})
	}
	wg.Wait()
	jsonResponse(w, 200, map[string]any{"services": result})
}

func parseMetrics(data []byte) ([]metric, error) {
	decoder := expfmt.SampleDecoder{Dec: expfmt.NewDecoder(bytes.NewReader(data), expfmt.NewFormat(expfmt.TypeTextPlain)), Opts: &expfmt.DecodeOptions{}}
	out := []metric{}
	for {
		var samples model.Vector
		err := decoder.Decode(&samples)
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
		for _, sample := range samples {
			name := string(sample.Metric[model.MetricNameLabel])
			value := float64(sample.Value)
			if !strings.HasPrefix(name, "terrarium_") || math.IsNaN(value) || math.IsInf(value, 0) {
				continue
			}
			labels := map[string]string{}
			for k, v := range sample.Metric {
				if k != model.MetricNameLabel {
					labels[string(k)] = string(v)
				}
			}
			out = append(out, metric{Name: name, Value: value, Labels: labels})
		}
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

type series struct {
	Name   string       `json:"name"`
	Unit   string       `json:"unit"`
	Points [][2]float64 `json:"points"`
}

var metricName = regexp.MustCompile(`^terrarium_[a-z0-9_]{1,128}$`)

func metricUnit(name string) string {
	switch {
	case strings.HasSuffix(name, "_bucket"), strings.HasSuffix(name, "_count"):
		return "observations"
	case strings.HasSuffix(name, "_seconds"), strings.HasSuffix(name, "_seconds_sum"):
		return "seconds"
	case strings.Contains(name, "accounts"), strings.Contains(name, "members_"):
		return "accounts"
	default:
		return "count"
	}
}

func (d *dashboard) history(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	name := q.Get("service")
	if _, ok := d.daemons[name]; !ok {
		fail(w, 400, "Unknown daemon.")
		return
	}
	window := q.Get("range")
	if window == "" {
		window = "6h"
	}
	duration, ok := map[string]time.Duration{"1h": time.Hour, "6h": 6 * time.Hour, "24h": 24 * time.Hour}[window]
	if !ok {
		fail(w, 400, "Choose a 1h, 6h or 24h history.")
		return
	}
	if d.prometheus == "" {
		fail(w, 503, "Prometheus is not configured.")
		return
	}

	filter := fmt.Sprintf("{daemon=%q}", name)
	query := "label_replace(sum(rate(terrarium_members_added_total" + filter + "[5m])) * 60, \"series\", \"Added\", \"\", \"\") or " +
		"label_replace(sum(rate(terrarium_members_removed_total" + filter + "[5m])) * 60, \"series\", \"Removed\", \"\", \"\") or " +
		"label_replace(sum(terrarium_pending_accounts" + filter + "), \"series\", \"Pending\", \"\", \"\")"
	metric := q.Get("metric")
	if metric != "" {
		if !metricName.MatchString(metric) {
			fail(w, 400, "Choose a Terrarium metric.")
			return
		}
		query = metric + filter
	}
	now := time.Now()
	params := url.Values{"query": {query}, "start": {strconv.FormatInt(now.Add(-duration).Unix(), 10)}, "end": {strconv.FormatInt(now.Unix(), 10)}, "step": {strconv.FormatInt(max(30, int64(duration.Seconds())/120), 10)}}
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()
	data, err := d.get(ctx, d.prometheus+"/api/v1/query_range?"+params.Encode())
	if err != nil {
		fail(w, 502, "Prometheus history unavailable.")
		return
	}
	var resp struct {
		Status string
		Data   struct {
			ResultType string
			Result     model.Matrix
		}
	}
	if json.Unmarshal(data, &resp) != nil || resp.Status != "success" || resp.Data.ResultType != "matrix" {
		fail(w, 502, "Could not read Prometheus history.")
		return
	}
	history := []series{}
	for _, stream := range resp.Data.Result {
		label := string(stream.Metric["series"])
		unit := "accounts/min"
		if label == "Pending" {
			unit = "accounts"
		}
		if metric != "" {
			label = stream.Metric.String()
			unit = metricUnit(metric)
		}
		s := series{Name: label, Unit: unit, Points: [][2]float64{}}
		for _, point := range stream.Values {
			val := float64(point.Value)
			if !math.IsNaN(val) && !math.IsInf(val, 0) {
				s.Points = append(s.Points, [2]float64{float64(point.Timestamp) / 1000, val})
			}
		}
		history = append(history, s)
	}
	jsonResponse(w, 200, map[string]any{"series": history})
}
