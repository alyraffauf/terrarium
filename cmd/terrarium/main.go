package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/alyraffauf/terrarium/palustre"
	"github.com/alyraffauf/terrarium/terrarium"
	"github.com/spf13/cast"
	"github.com/spf13/cobra"
	"github.com/spf13/viper"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := command().ExecuteContext(ctx); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func readDuration(v *viper.Viper, key string) (time.Duration, error) {
	d, err := cast.ToDurationE(v.Get(key))
	if err != nil {
		return 0, fmt.Errorf("%s: %w", key, err)
	}
	return d, nil
}

func command() *cobra.Command {
	config := viper.New()
	config.SetEnvPrefix("TERRARIUM")
	config.SetEnvKeyReplacer(strings.NewReplacer("-", "_"))
	config.AutomaticEnv()

	cmd := &cobra.Command{
		Use:   "terrarium",
		Short: "Run Capensis, Helix, Trifolium, and Cordata in one process",
		Long: `Unified single-process Terrarium daemon. Runs any combination of PDS host lists (Capensis),
individual follower lists (Helix), follower overlap clusters (Trifolium), and post reaction
lists (Cordata) on one SQLite database, one Jetstream connection, and one owner session.

Flags override matching TERRARIUM_ environment variables (replace hyphens with underscores).`,
		Args:          cobra.NoArgs,
		SilenceUsage:  true,
		SilenceErrors: true,
		RunE: func(cmd *cobra.Command, _ []string) error {
			var cfg terrarium.Config
			if path := strings.TrimSpace(config.GetString("config")); path != "" {
				loaded, err := terrarium.LoadConfigFile(path)
				if err != nil {
					return err
				}
				cfg = loaded
			}

			applyString := func(dst *string, key string) {
				if val := config.GetString(key); val != "" && (*dst == "" || cmd.Flags().Changed(key) || os.Getenv("TERRARIUM_"+strings.ToUpper(strings.ReplaceAll(key, "-", "_"))) != "") {
					*dst = val
				}
			}
			applyString(&cfg.Identifier, "identifier")
			applyString(&cfg.Password, "app-password")
			applyString(&cfg.LoginPDS, "login-pds")
			applyString(&cfg.Slingshot, "slingshot")
			applyString(&cfg.Constellation, "constellation")
			applyString(&cfg.AppView, "appview")
			applyString(&cfg.Jetstream, "jetstream")
			applyString(&cfg.Database, "database")
			applyString(&cfg.HealthAddress, "health-address")
			applyString(&cfg.MetricsAddress, "metrics-address")
			applyString(&cfg.AnalyticsAddress, "analytics-address")
			applyString(&cfg.ReadObserverURL, "read-observer-url")
			applyString(&cfg.OutputList, "output-list")

			applyDuration := func(dst *time.Duration, key string) error {
				if *dst != 0 && !cmd.Flags().Changed(key) && os.Getenv("TERRARIUM_"+strings.ToUpper(strings.ReplaceAll(key, "-", "_"))) == "" {
					return nil
				}
				d, err := readDuration(config, key)
				if err != nil {
					return err
				}
				*dst = d
				return nil
			}
			for _, item := range []struct {
				dst *time.Duration
				key string
			}{
				{&cfg.WriteInterval, "write-interval"},
				{&cfg.RescanInterval, "rescan-interval"},
				{&cfg.PDSRescanInterval, "pds-rescan-interval"},
				{&cfg.PDSAuditInterval, "pds-audit-interval"},
				{&cfg.PostRescanInterval, "post-rescan-interval"},
				{&cfg.MaxPostInterval, "max-post-rescan-interval"},
			} {
				if err := applyDuration(item.dst, item.key); err != nil {
					return err
				}
			}

			if cfg.VerificationWorkers == 0 || cmd.Flags().Changed("verification-workers") || os.Getenv("TERRARIUM_VERIFICATION_WORKERS") != "" {
				cfg.VerificationWorkers = config.GetInt("verification-workers")
			}
			if cfg.VerificationBurst == 0 || cmd.Flags().Changed("verification-page-burst") || os.Getenv("TERRARIUM_VERIFICATION_PAGE_BURST") != "" {
				cfg.VerificationBurst = config.GetInt("verification-page-burst")
			}

			if pdsFlags := config.GetStringSlice("pds"); len(pdsFlags) > 0 {
				parsed, err := terrarium.ParseCapensisTargets(pdsFlags, config.GetStringSlice("pds-list"))
				if err != nil {
					return err
				}
				cfg.PDSes = parsed
			}
			if helixFlags := config.GetStringSlice("helix-account"); len(helixFlags) > 0 {
				parsed, err := terrarium.ParseHelixTargets(helixFlags, config.GetStringSlice("helix-list"))
				if err != nil {
					return err
				}
				cfg.Helix = parsed
			}
			rawClusters := config.GetString("trifolium-clusters")
			trifoliumAccounts := config.GetString("trifolium-accounts")
			if rawClusters != "" || trifoliumAccounts != "" {
				parsed, err := terrarium.ParseClusters(rawClusters, trifoliumAccounts, config.GetInt("trifolium-threshold"))
				if err != nil {
					return err
				}
				cfg.Clusters = parsed
			}
			if posts := config.GetStringSlice("post"); len(posts) > 0 {
				cfg.Posts = posts
			}
			if rawPostLists := config.GetString("post-lists"); rawPostLists != "" {
				parsed, err := terrarium.ParsePostLists(rawPostLists)
				if err != nil {
					return err
				}
				cfg.PostLists = parsed
			}

			return terrarium.Run(cmd.Context(), cfg)
		},
	}

	flags := cmd.Flags()
	flags.String("config", "", "Optional JSON configuration file path")
	flags.String("identifier", "", "List owner's handle or DID")
	flags.String("app-password", "", "List owner's app password")
	flags.String("login-pds", "", "List owner's PDS (default: resolve automatically)")
	flags.String("slingshot", "https://slingshot.aly.town", "Identity resolver URL")
	flags.String("constellation", palustre.DefaultConstellation, "Constellation backlink index URL")
	flags.String("appview", "https://public.api.bsky.app", "AppView URL")
	flags.String("jetstream", "wss://jetstream.waow.tech", "Jetstream v2 endpoint")
	flags.String("database", "terrarium.sqlite", "SQLite state file")
	flags.String("health-address", "", "HTTP listen address for /readyz and /livez (disabled by default)")
	flags.String("metrics-address", "", "Prometheus listen address, such as :9090 (disabled by default)")
	flags.String("analytics-address", "", "Private HTTP listener for the Trifolium dashboard API (disabled by default)")
	flags.String("read-observer-url", "", "Optional read-observer ingest URL")
	flags.String("output-list", "", "Optional single moderation list AT URI uniting all configured rules while keeping backend clusters distinct")

	flags.StringSlice("pds", nil, "Watched Capensis PDS URLs (repeatable or comma-separated)")
	flags.StringSlice("pds-list", nil, "Bind a watched PDS to an existing list URI: PDS=at://...")
	flags.StringSlice("helix-account", nil, "Watched Helix follower list accounts (repeatable or comma-separated)")
	flags.StringSlice("helix-list", nil, "Bind a watched Helix account to an existing list URI: ACCOUNT=at://...")
	flags.String("trifolium-accounts", "", "Watched handles or DIDs for the default Trifolium cluster, comma-separated")
	flags.Int("trifolium-threshold", 2, "Minimum distinct watched accounts followed for the default Trifolium cluster")
	flags.String("trifolium-clusters", "", `Trifolium clusters JSON map, e.g. {"garden":{"accounts":["a.example"],"threshold":1}}`)
	flags.StringSlice("post", nil, "Watched Cordata post URLs or AT URIs (repeatable or comma-separated)")
	flags.String("post-lists", "", `Grouped Cordata post lists JSON map, e.g. {"reactions":{"posts":["at://..."],"list":"at://..."}}`)

	flags.Duration("write-interval", palustre.DefaultFollowerWriteInterval, "Minimum interval between remote list writes")
	flags.Duration("rescan-interval", 24*time.Hour, "Interval between full follower discovery passes")
	flags.Duration("pds-rescan-interval", time.Hour, "Interval between Capensis PDS roster scans")
	flags.Duration("pds-audit-interval", 7*24*time.Hour, "Periodic audit window for unchanged Capensis PDS accounts")
	flags.Duration("post-rescan-interval", 5*time.Minute, "Base interval between active Cordata post scans")
	flags.Duration("max-post-rescan-interval", 2*time.Hour, "Maximum backoff interval for unchanged Cordata posts")
	flags.Int("verification-workers", 16, "Concurrent PDS verification workers")
	flags.Int("verification-page-burst", 4, "Maximum consecutive pages per follow-inventory claim")

	if err := config.BindPFlags(flags); err != nil {
		panic(err)
	}
	return cmd
}
