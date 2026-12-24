//go:build helm

package charttest

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"testing"

	"go.yaml.in/yaml/v3"
)

type port struct {
	Name          string
	Port          int
	ContainerPort int `yaml:"containerPort"`
}
type probe struct {
	HTTPGet struct{ Path, Port string } `yaml:"httpGet"`
}
type container struct {
	Startup   probe `yaml:"startupProbe"`
	Liveness  probe `yaml:"livenessProbe"`
	Readiness probe `yaml:"readinessProbe"`
	Resources struct{ Requests, Limits map[string]string }

	Args  []string
	Ports []port
}
type manifest struct {
	Kind     string
	Metadata struct{ Name string }
	Spec     struct {
		Ports    []port
		Strategy struct{ Type string }
		Selector map[string]any
		Template struct {
			Metadata struct {
				Annotations map[string]string
				Labels      map[string]any
			}
			Spec struct{ Containers []container }
		}
	}
}

func render(t *testing.T, app string, values map[string]any) (map[string]manifest, error) {
	t.Helper()
	return renderRelease(t, "null", app, values)
}

func renderRelease(t *testing.T, release, app string, values map[string]any) (map[string]manifest, error) {
	t.Helper()
	helm := os.Getenv("HELM")
	if helm == "" {
		helm = "helm"
	}
	cmd := exec.CommandContext(t.Context(), helm, "template", release, "../../"+app+"/charts/"+app, "--values", "-")
	data, err := json.Marshal(values)
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stdin = bytes.NewReader(data)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	raw, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("%w: %s", err, stderr.String())
	}
	docs := map[string]manifest{}
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	for {
		var doc manifest
		err := dec.Decode(&doc)
		if errors.Is(err, io.EOF) {
			return docs, nil
		}
		if err != nil {
			t.Fatal(err)
		}
		docs[doc.Kind] = doc
	}
}

func TestRenderedDaemonArguments(t *testing.T) {
	apps := []struct {
		name, key string
		input     any
		args      []string
	}{
		{"capensis", "pds", []string{"a.example", "b.example"}, []string{"--pds=a.example", "--pds=b.example"}},
		{"helix", "accounts", []string{"a.example", "b.example"}, []string{"--account=a.example", "--account=b.example"}},
		{"cordata", "post", "at://did:example:a/app.bsky.feed.post/key", []string{"at://did:example:a/app.bsky.feed.post/key"}},
		{"trifolium", "accounts", []string{"a.example", "b.example"}, []string{"--accounts=a.example,b.example"}},
		{"terrarium", "helixAccounts", []string{"a.example", "b.example"}, []string{"--helix-account=a.example", "--helix-account=b.example"}},
	}
	for _, app := range apps {
		t.Run(app.name, func(t *testing.T) {
			values := map[string]any{"identifier": "owner.example", "existingSecret": "secret", app.key: app.input}
			for _, identifier := range []any{"123", 123} {
				values["identifier"] = identifier
				docs, err := render(t, app.name, values)
				if err != nil {
					t.Fatal(err)
				}
				deploy := docs["Deployment"]
				matchLabels, _ := deploy.Spec.Selector["matchLabels"].(map[string]any)
				for _, labels := range []map[string]any{matchLabels, deploy.Spec.Template.Metadata.Labels} {
					if got := labels["app.kubernetes.io/instance"]; got != "null" {
						t.Errorf("expected string instance label %q, got %#v", "null", got)
					}
				}
				if len(deploy.Spec.Template.Spec.Containers) != 1 {
					t.Fatal("expected one daemon")
				}
				args := deploy.Spec.Template.Spec.Containers[0].Args
				c := deploy.Spec.Template.Spec.Containers[0]
				if !slices.Contains(c.Ports, port{Name: "health", ContainerPort: 8081}) || c.Startup.HTTPGet.Path != "/livez" || c.Liveness.HTTPGet.Path != "/livez" || c.Readiness.HTTPGet.Path != "/readyz" {
					t.Fatal("missing health listener or probe")
				}
				for _, p := range []probe{c.Startup, c.Liveness, c.Readiness} {
					if p.HTTPGet.Port != "health" {
						t.Fatal("probe does not use the health port")
					}
				}
				if deploy.Spec.Strategy.Type != "Recreate" || c.Resources.Requests["cpu"] != "25m" || c.Resources.Requests["memory"] != "64Mi" || c.Resources.Limits["cpu"] != "1" || c.Resources.Limits["memory"] != "512Mi" {
					t.Fatal("unexpected rollout strategy or resource defaults")
				}
				for _, want := range append(slices.Clone(app.args), "--identifier=123", "--health-address=:8081") {
					if !slices.Contains(args, want) {
						t.Fatalf("missing %q in %v", want, args)
					}
				}
				for _, arg := range args {
					if strings.Contains(arg, "%!") {
						t.Fatalf("malformed argument %q", arg)
					}
				}
			}
			for _, required := range []string{"identifier", "existingSecret", app.key} {
				saved := values[required]
				delete(values, required)
				if _, err := render(t, app.name, values); err == nil {
					t.Errorf("accepted missing %s", required)
				}
				values[required] = saved
			}
		})
	}
}

func TestMetricsPortsAgree(t *testing.T) {
	for _, app := range []string{"helix", "capensis", "cordata", "trifolium", "terrarium"} {
		for _, n := range []int{8081, 9090, 18128} {
			values := map[string]any{"identifier": "owner.example", "existingSecret": "secret", "post": "at://did:example:a/app.bsky.feed.post/key", "pds": []string{"a.example"}, "accounts": []string{"a.example"}, "metrics": map[string]any{"enabled": true, "port": n}}
			docs, err := render(t, app, values)
			if n == 8081 {
				if err == nil || !strings.Contains(err.Error(), "health.port and metrics.port must differ") {
					t.Fatalf("%s accepted or misreported a listener port collision: %v", app, err)
				}
				continue
			}
			if err != nil {
				t.Fatal(err)
			}
			pod := docs["Deployment"].Spec.Template
			c := pod.Spec.Containers[0]
			if !slices.Contains(c.Args, "--metrics-address=:"+strconv.Itoa(n)) || !slices.Contains(c.Ports, port{Name: "metrics", ContainerPort: n}) || pod.Metadata.Annotations["prometheus.io/port"] != strconv.Itoa(n) {
				t.Fatalf("%s pod metrics mismatch for %d", app, n)
			}
			service := docs["Service"]
			if service.Metadata.Name != "null-"+app+"-metrics" {
				t.Errorf("%s Service name changed to %q", app, service.Metadata.Name)
			}
			if service.Spec.Selector["app.kubernetes.io/instance"] != "null" {
				t.Errorf("%s Service selector does not match the instance label", app)
			}
			if len(service.Spec.Ports) != 1 || service.Spec.Ports[0].Port != n {
				t.Fatalf("%s Service port mismatch", app)
			}
		}
	}
}

func TestMetricsServiceNameFitsHelmReleases(t *testing.T) {
	for _, app := range []string{"helix", "capensis", "cordata", "trifolium", "terrarium"} {
		t.Run(app, func(t *testing.T) {
			values := map[string]any{"identifier": "owner.example", "existingSecret": "secret", "post": "at://did:example:a/app.bsky.feed.post/key", "pds": []string{"a.example"}, "accounts": []string{"a.example"}, "metrics": map[string]any{"enabled": true}}
			names := map[string]bool{}
			longPrefix := strings.Repeat("x", 52)
			for _, release := range []string{longPrefix + "a", longPrefix + "b", "east.prod-1", "east-prod.1", "east-prod-1", "1-east"} {
				docs, err := renderRelease(t, release, app, values)
				if err != nil {
					t.Fatal(err)
				}
				service := docs["Service"]
				name := service.Metadata.Name
				if len(name) > 63 || strings.Contains(name, ".") || !strings.HasSuffix(name, "-"+app+"-metrics") {
					t.Errorf("invalid metrics Service name %q", name)
				}
				if release == "1-east" && name != release+"-"+app+"-metrics" {
					t.Errorf("changed the existing name for numeric release %q to %q", release, name)
				}
				if names[name] {
					t.Errorf("colliding metrics Service name %q", name)
				}
				names[name] = true
				if service.Spec.Selector["app.kubernetes.io/instance"] != release {
					t.Errorf("Service selector does not match the release %q", release)
				}
			}
		})
	}
}

func TestDefaultClusterHasOneSource(t *testing.T) {
	for mask := 0; mask < 8; mask++ {
		values := map[string]any{"identifier": "owner.example", "existingSecret": "secret"}
		clusters := map[string]any{}
		for i, id := range []string{"default", "garden"} {
			if mask&(1<<i) != 0 {
				clusters[id] = map[string]any{"accounts": []string{"a.example"}, "threshold": 1}
			}
		}
		values["clusters"] = clusters
		if mask&4 != 0 {
			values["accounts"] = []string{"a.example"}
		}
		docs, err := render(t, "trifolium", values)
		valid := mask != 0 && mask&5 != 5
		if (err == nil) != valid {
			t.Fatalf("sources mask %d: %v", mask, err)
		}
		if valid && len(clusters) > 0 {
			raw, _ := json.Marshal(clusters)
			if !slices.Contains(docs["Deployment"].Spec.Template.Spec.Containers[0].Args, "--clusters="+string(raw)) {
				t.Fatalf("lost cluster settings %s", raw)
			}
		}
	}
}

func TestNumericIntervalsRenderAsSeconds(t *testing.T) {
	for _, app := range []string{"capensis", "helix", "cordata", "trifolium", "terrarium"} {
		for _, value := range []any{6, "6"} {
			docs, err := render(t, app, map[string]any{
				"identifier": "owner.example", "existingSecret": "secret", "accounts": []string{"a.example"}, "pds": []string{"a.example"},
				"post": "at://did:example:a/app.bsky.feed.post/key", "writeInterval": value, "rescanInterval": value,
			})
			if err != nil {
				t.Fatal(err)
			}
			args := docs["Deployment"].Spec.Template.Spec.Containers[0].Args
			for _, flag := range []string{"write-interval", "rescan-interval"} {
				if !slices.Contains(args, "--"+flag+"=6s") {
					t.Errorf("%s rendered %s without seconds: %v", app, flag, args)
				}
			}
		}
	}
}

func TestClusterValuesAgreeWithDaemon(t *testing.T) {
	for _, scope := range []string{"legacy", "named"} {
		for _, accounts := range [][]string{{}, {"  "}, {"a.example"}} {
			for _, threshold := range []int{-1, 0, 1, 3} {
				values := map[string]any{"identifier": "owner.example", "existingSecret": "secret"}
				if scope == "legacy" {
					values["accounts"] = accounts
					values["threshold"] = threshold
				} else {
					values["clusters"] = map[string]any{"garden": map[string]any{"accounts": accounts, "threshold": threshold}}
				}
				_, err := render(t, "trifolium", values)
				want := threshold > 0 && len(accounts) > 0 && strings.TrimSpace(accounts[0]) != ""
				if (err == nil) != want {
					t.Errorf("%s accounts=%q threshold=%d: %v", scope, accounts, threshold, err)
				}
			}
		}
	}
}

func TestTerrariumPostListsRenderAndValidate(t *testing.T) {
	postLists := map[string]any{
		"reactions": map[string]any{
			"list":  "at://did:example:owner/app.bsky.graph.list/255rssuvqxgdi",
			"posts": []string{"at://did:example:a/app.bsky.feed.post/1", "at://did:example:b/app.bsky.feed.post/2"},
		},
	}
	docs, err := render(t, "terrarium", map[string]any{
		"identifier":     "owner.example",
		"existingSecret": "secret",
		"postLists":      postLists,
	})
	if err != nil {
		t.Fatalf("render terrarium with postLists: %v", err)
	}
	raw, _ := json.Marshal(postLists)
	args := docs["Deployment"].Spec.Template.Spec.Containers[0].Args
	if !slices.Contains(args, "--post-lists="+string(raw)) {
		t.Fatalf("missing --post-lists flag: %v", args)
	}

	if _, err := render(t, "terrarium", map[string]any{
		"identifier":     "owner.example",
		"existingSecret": "secret",
		"postLists":      map[string]any{"reactions": map[string]any{"posts": []string{}}},
	}); err == nil {
		t.Fatal("expected schema error for empty postLists.reactions.posts")
	}
}
