package terrarium

import (
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/alyraffauf/terrarium/cordata"
	"github.com/alyraffauf/terrarium/palustre"
	"github.com/bluesky-social/indigo/atproto/syntax"
)

const (
	defaultClusterID        = "default"
	defaultFollowInterval   = 24 * time.Hour
	defaultPDSInterval      = time.Hour
	defaultPDSAuditInterval = 7 * 24 * time.Hour
	defaultPostInterval     = 5 * time.Minute
	defaultMaxPostInterval  = 2 * time.Hour
	defaultVerifyWorkers    = 16
	defaultPageBurst        = 4
)

// ClusterConfig configures one Trifolium overlap cluster.
type ClusterConfig struct {
	Accounts  []string `json:"accounts"`
	Threshold int      `json:"threshold"`
}

// HelixTarget configures one Helix individual follower list.
type HelixTarget struct {
	Actor   string `json:"actor"`
	ListURI string `json:"list,omitempty"`
}

// CapensisTarget configures one Capensis PDS host list.
type CapensisTarget struct {
	PDS     string `json:"pds"`
	ListURI string `json:"list,omitempty"`
}

// PostListConfig configures one shared Cordata moderation list fed by multiple posts.
type PostListConfig struct {
	Posts   []string `json:"posts"`
	ListURI string   `json:"list,omitempty"`
}

// Config configures the unified Terrarium process. Any subset of Capensis
// PDSes, Helix accounts, Trifolium clusters, and Cordata posts may be enabled.
type Config struct {
	Identifier       string `json:"identifier"`
	Password         string `json:"app_password"`
	LoginPDS         string `json:"login_pds,omitempty"`
	Slingshot        string `json:"slingshot,omitempty"`
	Constellation    string `json:"constellation,omitempty"`
	AppView          string `json:"appview,omitempty"`
	Jetstream        string `json:"jetstream,omitempty"`
	Database         string `json:"database,omitempty"`
	HealthAddress    string `json:"health_address,omitempty"`
	MetricsAddress   string `json:"metrics_address,omitempty"`
	AnalyticsAddress string `json:"analytics_address,omitempty"`
	ReadObserverURL  string `json:"read_observer_url,omitempty"`

	// Optional single output list URI. When set, all configured Capensis,
	// Helix, Trifolium, and Cordata rules union into this moderation list
	// while keeping backend clusters distinct for analytics and auditability.
	OutputList string `json:"output_list,omitempty"`

	// Targets across all four subsystems.
	PDSes     []CapensisTarget          `json:"pdses,omitempty"`
	Helix     []HelixTarget             `json:"helix,omitempty"`
	Clusters  map[string]ClusterConfig  `json:"clusters,omitempty"`
	Posts     []string                  `json:"posts,omitempty"`
	PostLists map[string]PostListConfig `json:"post_lists,omitempty"`

	// Scheduling and concurrency bounds.
	WriteInterval       time.Duration `json:"write_interval,omitempty"`
	RescanInterval      time.Duration `json:"rescan_interval,omitempty"`
	PDSRescanInterval   time.Duration `json:"pds_rescan_interval,omitempty"`
	PDSAuditInterval    time.Duration `json:"pds_audit_interval,omitempty"`
	PostRescanInterval  time.Duration `json:"post_rescan_interval,omitempty"`
	MaxPostInterval     time.Duration `json:"max_post_rescan_interval,omitempty"`
	VerificationWorkers int           `json:"verification_workers,omitempty"`
	VerificationBurst   int           `json:"verification_page_burst,omitempty"`
}

// LoadConfigFile reads a JSON configuration file into Config.
func LoadConfigFile(path string) (Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return Config{}, err
	}
	var cfg Config
	dec := json.NewDecoder(strings.NewReader(string(data)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&cfg); err != nil {
		return Config{}, fmt.Errorf("parse config %s: %w", path, err)
	}
	return cfg, nil
}

// ParseHelixTargets parses comma-separated Helix accounts and ACCOUNT=ATURI bindings.
func ParseHelixTargets(accounts, bindings []string) ([]HelixTarget, error) {
	var targets []HelixTarget
	index := map[string]int{}
	for _, raw := range accounts {
		for _, entry := range strings.Split(raw, ",") {
			entry = strings.TrimSpace(entry)
			if entry == "" {
				continue
			}
			actor, err := normalizeActor(entry)
			if err != nil {
				return nil, err
			}
			if _, exists := index[actor]; exists {
				return nil, fmt.Errorf("duplicate helix account %s", actor)
			}
			index[actor] = len(targets)
			targets = append(targets, HelixTarget{Actor: actor})
		}
	}
	for _, raw := range bindings {
		for _, entry := range strings.Split(raw, ",") {
			entry = strings.TrimSpace(entry)
			if entry == "" {
				continue
			}
			actor, uri, ok := strings.Cut(entry, "=")
			actor, uri = strings.TrimSpace(actor), strings.TrimSpace(uri)
			if !ok || uri == "" {
				return nil, fmt.Errorf("helix list binding expects ACCOUNT=at://DID/app.bsky.graph.list/record-key")
			}
			actor, err := normalizeActor(actor)
			if err != nil {
				return nil, err
			}
			i, exists := index[actor]
			if !exists {
				return nil, fmt.Errorf("helix list binding refers to unwatched account %s", actor)
			}
			if targets[i].ListURI != "" {
				return nil, fmt.Errorf("duplicate helix list binding for %s", actor)
			}
			targets[i].ListURI = uri
		}
	}
	return targets, nil
}

// ParseCapensisTargets parses comma-separated PDS URLs and PDS=ATURI bindings.
func ParseCapensisTargets(pdses, bindings []string) ([]CapensisTarget, error) {
	var targets []CapensisTarget
	index := map[string]int{}
	for _, raw := range pdses {
		for _, entry := range strings.Split(raw, ",") {
			entry = strings.TrimSpace(entry)
			if entry == "" {
				continue
			}
			pds, err := palustre.NormalizePDS(entry)
			if err != nil {
				return nil, err
			}
			if _, exists := index[pds]; exists {
				return nil, fmt.Errorf("duplicate PDS %s", pds)
			}
			index[pds] = len(targets)
			targets = append(targets, CapensisTarget{PDS: pds})
		}
	}
	for _, raw := range bindings {
		for _, entry := range strings.Split(raw, ",") {
			entry = strings.TrimSpace(entry)
			if entry == "" {
				continue
			}
			pds, uri, ok := strings.Cut(entry, "=")
			pds, uri = strings.TrimSpace(pds), strings.TrimSpace(uri)
			if !ok || uri == "" {
				return nil, fmt.Errorf("pds list binding expects PDS=at://DID/app.bsky.graph.list/record-key")
			}
			pds, err := palustre.NormalizePDS(pds)
			if err != nil {
				return nil, err
			}
			i, exists := index[pds]
			if !exists {
				return nil, fmt.Errorf("pds list binding refers to unwatched PDS %s", pds)
			}
			if targets[i].ListURI != "" {
				return nil, fmt.Errorf("duplicate pds list binding for %s", pds)
			}
			targets[i].ListURI = uri
		}
	}
	return targets, nil
}

// ParseClusters parses Trifolium JSON cluster map and/or default cluster accounts.
func ParseClusters(rawJSON, accounts string, threshold int) (map[string]ClusterConfig, error) {
	configs := map[string]ClusterConfig{}
	if strings.TrimSpace(rawJSON) != "" {
		if err := json.Unmarshal([]byte(rawJSON), &configs); err != nil {
			return nil, fmt.Errorf("parse clusters: %w", err)
		}
		if configs == nil {
			return nil, fmt.Errorf("clusters must be a JSON object")
		}
	}
	if strings.TrimSpace(accounts) != "" {
		if _, exists := configs[defaultClusterID]; exists {
			return nil, fmt.Errorf("default cluster specified twice")
		}
		if threshold < 1 {
			return nil, fmt.Errorf("trifolium threshold must be positive")
		}
		var list []string
		for _, entry := range strings.Split(accounts, ",") {
			if trimmed := strings.TrimSpace(entry); trimmed != "" {
				list = append(list, trimmed)
			}
		}
		if len(list) == 0 {
			return nil, fmt.Errorf("trifolium accounts list is empty")
		}
		configs[defaultClusterID] = ClusterConfig{Accounts: list, Threshold: threshold}
	}
	for id, cfg := range configs {
		if strings.TrimSpace(id) != id || id == "" || len(cfg.Accounts) == 0 || cfg.Threshold < 1 {
			return nil, fmt.Errorf("cluster %q requires a non-empty ID, accounts, and a positive threshold", id)
		}
		for _, actor := range cfg.Accounts {
			if strings.TrimSpace(actor) == "" {
				return nil, fmt.Errorf("empty account in cluster %q", id)
			}
		}
	}
	return configs, nil
}

// ParsePostLists parses a JSON map of grouped Cordata post lists.
func ParsePostLists(rawJSON string) (map[string]PostListConfig, error) {
	configs := map[string]PostListConfig{}
	if strings.TrimSpace(rawJSON) == "" {
		return configs, nil
	}
	if err := json.Unmarshal([]byte(rawJSON), &configs); err != nil {
		return nil, fmt.Errorf("parse post-lists: %w", err)
	}
	if configs == nil {
		return nil, fmt.Errorf("post-lists must be a JSON object")
	}
	groups := postGroupsFromMap(configs)
	if _, err := cordata.ParsePostGroups(groups); err != nil {
		return nil, err
	}
	return configs, nil
}

func postGroupsFromMap(configs map[string]PostListConfig) []cordata.PostGroup {
	ids := make([]string, 0, len(configs))
	for id := range configs {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	groups := make([]cordata.PostGroup, 0, len(ids))
	for _, id := range ids {
		group := configs[id]
		groups = append(groups, cordata.PostGroup{
			ID:      id,
			Posts:   slices.Clone(group.Posts),
			ListURI: strings.TrimSpace(group.ListURI),
		})
	}
	return groups
}

func normalizeActor(raw string) (string, error) {
	actor := strings.TrimPrefix(strings.TrimSpace(raw), "@")
	if actor == "" {
		return "", fmt.Errorf("account cannot be empty")
	}
	if did, err := syntax.ParseDID(actor); err == nil {
		return did.String(), nil
	}
	handle, err := syntax.ParseHandle(actor)
	if err != nil {
		return "", fmt.Errorf("invalid account %q: expected a DID or handle", raw)
	}
	return handle.Normalize().String(), nil
}

func validateListURI(raw string) error {
	uri, err := syntax.ParseATURI(raw)
	if err != nil || uri.Collection().String() != palustre.ListCollection || uri.RecordKey() == "" || !strings.HasPrefix(uri.Authority().String(), "did:") {
		return fmt.Errorf("list %q must be an at://DID/app.bsky.graph.list/record-key URI", raw)
	}
	return nil
}

func (cfg *Config) normalize() error {
	if cfg.Identifier == "" || cfg.Password == "" {
		return fmt.Errorf("identifier and app-password are required")
	}
	if len(cfg.PDSes) == 0 && len(cfg.Helix) == 0 && len(cfg.Clusters) == 0 && len(cfg.Posts) == 0 && len(cfg.PostLists) == 0 {
		return fmt.Errorf("configure at least one PDS, Helix account, Trifolium cluster, or Cordata post")
	}
	cfg.OutputList = strings.TrimSpace(cfg.OutputList)
	if cfg.OutputList != "" {
		if err := validateListURI(cfg.OutputList); err != nil {
			return fmt.Errorf("output-list: %w", err)
		}
	}
	if cfg.Slingshot == "" {
		cfg.Slingshot = "https://slingshot.aly.town"
	}
	if cfg.Constellation == "" {
		cfg.Constellation = palustre.DefaultConstellation
	}
	if cfg.AppView == "" {
		cfg.AppView = "https://public.api.bsky.app"
	}
	if cfg.Jetstream == "" {
		cfg.Jetstream = "wss://jetstream.waow.tech"
	}
	if cfg.Database == "" {
		cfg.Database = "terrarium.sqlite"
	}
	if cfg.WriteInterval == 0 {
		cfg.WriteInterval = palustre.DefaultFollowerWriteInterval
	}
	if cfg.WriteInterval < 0 {
		return fmt.Errorf("write-interval cannot be negative")
	}
	if cfg.RescanInterval == 0 {
		cfg.RescanInterval = defaultFollowInterval
	}
	if cfg.RescanInterval <= 0 {
		return fmt.Errorf("rescan-interval must be positive")
	}
	if cfg.PDSRescanInterval == 0 {
		cfg.PDSRescanInterval = defaultPDSInterval
	}
	if cfg.PDSRescanInterval <= 0 {
		return fmt.Errorf("pds-rescan-interval must be positive")
	}
	if cfg.PDSAuditInterval == 0 {
		cfg.PDSAuditInterval = max(defaultPDSAuditInterval, cfg.PDSRescanInterval)
	}
	if cfg.PDSAuditInterval <= 0 {
		return fmt.Errorf("pds-audit-interval must be positive")
	}
	if cfg.PostRescanInterval == 0 {
		cfg.PostRescanInterval = defaultPostInterval
	}
	if cfg.PostRescanInterval <= 0 {
		return fmt.Errorf("post-rescan-interval must be positive")
	}
	if cfg.MaxPostInterval == 0 {
		cfg.MaxPostInterval = max(defaultMaxPostInterval, cfg.PostRescanInterval)
	}
	if cfg.VerificationWorkers == 0 {
		cfg.VerificationWorkers = defaultVerifyWorkers
	}
	if cfg.VerificationWorkers < 1 {
		return fmt.Errorf("verification-workers must be positive")
	}
	if cfg.VerificationBurst == 0 {
		cfg.VerificationBurst = defaultPageBurst
	}
	if cfg.VerificationBurst < 1 {
		return fmt.Errorf("verification-page-burst must be positive")
	}
	var err error
	for _, endpoint := range []*string{&cfg.Slingshot, &cfg.Constellation, &cfg.AppView} {
		*endpoint, err = palustre.NormalizePDS(*endpoint)
		if err != nil {
			return err
		}
	}
	if cfg.LoginPDS != "" {
		cfg.LoginPDS, err = palustre.NormalizePDS(cfg.LoginPDS)
		if err != nil {
			return err
		}
	}
	cfg.Jetstream, err = palustre.NormalizeJetstream(cfg.Jetstream)
	if err != nil {
		return err
	}
	cfg.PDSes = slices.Clone(cfg.PDSes)
	seenPDS := map[string]bool{}
	for i := range cfg.PDSes {
		cfg.PDSes[i].PDS, err = palustre.NormalizePDS(cfg.PDSes[i].PDS)
		if err != nil {
			return err
		}
		if seenPDS[cfg.PDSes[i].PDS] {
			return fmt.Errorf("duplicate PDS %s", cfg.PDSes[i].PDS)
		}
		seenPDS[cfg.PDSes[i].PDS] = true
		if cfg.PDSes[i].ListURI != "" {
			if err := validateListURI(cfg.PDSes[i].ListURI); err != nil {
				return err
			}
		}
	}
	cfg.Helix = slices.Clone(cfg.Helix)
	seenHelix := map[string]bool{}
	for i := range cfg.Helix {
		cfg.Helix[i].Actor, err = normalizeActor(cfg.Helix[i].Actor)
		if err != nil {
			return err
		}
		if seenHelix[cfg.Helix[i].Actor] {
			return fmt.Errorf("duplicate helix account %s", cfg.Helix[i].Actor)
		}
		seenHelix[cfg.Helix[i].Actor] = true
		if cfg.Helix[i].ListURI != "" {
			if err := validateListURI(cfg.Helix[i].ListURI); err != nil {
				return err
			}
		}
	}
	for id, cluster := range cfg.Clusters {
		if strings.TrimSpace(id) != id || id == "" || len(cluster.Accounts) == 0 || cluster.Threshold < 1 {
			return fmt.Errorf("cluster %q requires a non-empty ID, accounts, and a positive threshold", id)
		}
		for _, actor := range cluster.Accounts {
			if _, err := normalizeActor(actor); err != nil {
				return fmt.Errorf("cluster %q: %w", id, err)
			}
		}
	}
	if len(cfg.Posts) > 0 {
		if _, err := cordata.ParsePosts(cfg.Posts); err != nil {
			return err
		}
	}
	if len(cfg.PostLists) > 0 {
		if _, err := cordata.ParsePostGroups(postGroupsFromMap(cfg.PostLists)); err != nil {
			return err
		}
	}
	return nil
}
