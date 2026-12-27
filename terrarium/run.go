package terrarium

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/alyraffauf/terrarium/cordata"
	"github.com/alyraffauf/terrarium/internal/followers"
	"github.com/alyraffauf/terrarium/palustre"
	"github.com/alyraffauf/terrarium/terrarium/storage"
	"github.com/bluesky-social/indigo/xrpc"
	"github.com/gofrs/flock"
)

// Service coordinates the unified single-process Terrarium daemon.
type Service struct {
	store
	api *palustre.Session

	ownerMu sync.Mutex
	owner   string

	stream        string
	constellation string
	appView       string
	http          *http.Client

	followTargets     map[string]bool
	pdsTargets        map[string]bool
	targetClusters    map[string][]string
	pdsClusters       map[string][]string
	outputList        string
	analyticsClusters []analyticsCluster

	wakeBackfill chan struct{}
	wakePDSScan  chan struct{}
	ownerWake    wakeBroadcaster
	publish      publishTracker

	hostMu    sync.Mutex
	hostReads map[string]int
	cooldowns map[string]time.Time
	cordHosts palustre.HostLimiter

	nextSweep         time.Time
	pageBurst         int
	rescanInterval    time.Duration
	pdsRescanInterval time.Duration
	pdsAuditInterval  time.Duration

	streamFrames *atomic.Uint64
}

func (a *Service) withOwnerWrite(ctx context.Context, apply func() error) error {
	resume := palustre.HealthWait(ctx)
	a.ownerMu.Lock()
	resume()
	defer a.ownerMu.Unlock()
	if err := a.api.Refresh(ctx); err != nil {
		return err
	}
	return apply()
}

func (a *Service) ownerReader(ctx context.Context) (*xrpc.Client, error) {
	resume := palustre.HealthWait(ctx)
	a.ownerMu.Lock()
	resume()
	defer a.ownerMu.Unlock()
	if err := a.api.Refresh(ctx); err != nil {
		return nil, err
	}
	client := *a.api.Client
	auth := *client.Auth
	client.Auth = &auth
	return &client, nil
}

func workLoop(ctx context.Context, name string, next func(context.Context) error) {
	for ctx.Err() == nil {
		palustre.HealthProgress(ctx)
		if err := next(ctx); err != nil {
			if !errors.Is(err, sql.ErrNoRows) {
				slog.Warn(name, "error", err)
			}
			palustre.Pause(ctx, time.Second)
		}
	}
}

// Run starts the unified Terrarium daemon and blocks until ctx is canceled.
func Run(ctx context.Context, cfg Config) error {
	if err := cfg.normalize(); err != nil {
		return err
	}
	health, err := palustre.StartHealth(cfg.HealthAddress)
	if err != nil {
		return fmt.Errorf("start health listener: %w", err)
	}
	defer health.Close()
	ctx = health.StartupContext(ctx)

	httpClient := health.HTTPClient()
	api := &palustre.Session{
		HTTP: httpClient,
		Config: palustre.Config{
			Identifier:    cfg.Identifier,
			Password:      cfg.Password,
			LoginPDS:      cfg.LoginPDS,
			Slingshot:     cfg.Slingshot,
			WriteInterval: cfg.WriteInterval,
		},
	}
	stopObserving, err := api.StartReadObserver(ctx, "terrarium", cfg.ReadObserverURL)
	if err != nil {
		return err
	}
	defer stopObserving()

	lock := flock.New(cfg.Database + ".lock")
	locked, err := lock.TryLock()
	if err != nil {
		return err
	}
	if !locked {
		return errors.New("database already in use")
	}
	defer lock.Close()

	db, err := palustre.OpenSQLite(ctx, cfg.Database)
	if err != nil {
		return err
	}
	defer db.Close()
	if err := storage.Migrate(ctx, db); err != nil {
		return err
	}
	readDB, err := palustre.OpenSQLiteReadOnly(ctx, cfg.Database, 4)
	if err != nil {
		return err
	}
	defer readDB.Close()

	pacer := &palustre.WritePacer{}
	stopMetrics, err := api.StartMetricsWithCollectors(cfg.MetricsAddress, nil, verificationCollectors(), queueAges(readDB, pacer)...)
	if err != nil {
		return err
	}
	defer stopMetrics()

	if err := api.Login(ctx); err != nil {
		return err
	}
	owner := api.Client.Auth.Did

	svc := &Service{
		store:             store{DB: db, readDB: readDB, pacer: pacer},
		api:               api,
		owner:             owner,
		stream:            cfg.Jetstream,
		constellation:     cfg.Constellation,
		appView:           cfg.AppView,
		http:              httpClient,
		followTargets:     map[string]bool{},
		pdsTargets:        map[string]bool{},
		wakeBackfill:      make(chan struct{}, 1),
		wakePDSScan:       make(chan struct{}, 1),
		pageBurst:         cfg.VerificationBurst,
		rescanInterval:    cfg.RescanInterval,
		pdsRescanInterval: cfg.PDSRescanInterval,
		pdsAuditInterval:  cfg.PDSAuditInterval,
	}

	lists, err := svc.setupLists(ctx, cfg)
	if err != nil {
		return err
	}
	stopAnalytics, err := svc.startAnalytics(ctx, cfg.AnalyticsAddress, cfg.Database, lists)
	if err != nil {
		return err
	}
	defer stopAnalytics()

	if err := svc.prepareStream(ctx); err != nil {
		return err
	}
	for _, list := range lists {
		slog.Info("maintaining moderation list", "id", list.id, "kind", list.kind, "list", list.listURI, "threshold", list.threshold)
	}

	followTargetList := slices.Sorted(maps.Keys(svc.followTargets))
	pdsList := slices.Sorted(maps.Keys(svc.pdsTargets))

	refreshBlocks := func(ctx context.Context) {
		if len(followTargetList) == 0 {
			return
		}
		blocksChanged := false
		followers.RefreshBlocks(ctx, db, &xrpc.Client{Host: cfg.Constellation, Client: httpClient}, followTargetList, func(context.Context, *sql.Tx, string) error {
			blocksChanged = true
			return nil
		})
		if blocksChanged {
			svc.markAllPublishDirty()
		}
	}
	refreshBlocks(ctx)

	var wg sync.WaitGroup
	if len(followTargetList) > 0 {
		wg.Go(func() { followers.PollBlocks(ctx, refreshBlocks) })
	}
	// One Jetstream connection serves Capensis, Helix, Trifolium, and owner-follow exclusions for Cordata.
	wg.Go(func() { svc.listen(ctx) })
	wg.Go(func() { svc.backfill(ctx) })

	for i := range cfg.VerificationWorkers {
		lane := workerLane(i)
		wg.Go(func() {
			ctx, done := health.Worker(ctx)
			defer done()
			workLoop(ctx, "follow verification", func(ctx context.Context) error { return svc.verify(ctx, lane) })
		})
	}

	if len(pdsList) > 0 {
		wg.Go(func() {
			ctx, done := health.Worker(ctx)
			defer done()
			svc.scanPDSesLoop(ctx, pdsList)
		})
		pdsWorkers := min(4, max(1, cfg.VerificationWorkers/4))
		for range pdsWorkers {
			wg.Go(func() {
				ctx, done := health.Worker(ctx)
				defer done()
				workLoop(ctx, "pds verification", func(ctx context.Context) error { return svc.verifyPDSCheck(ctx, pdsList) })
			})
		}
	}

	if len(lists) > 0 {
		wg.Go(func() {
			ctx, done := health.Worker(ctx)
			defer done()
			svc.publishLoop(ctx, lists)
		})
	}

	if len(cfg.Posts) > 0 || len(cfg.PostLists) > 0 {
		embedded := cordata.EmbeddedConfig{
			Session:           api,
			Health:            health,
			Write:             svc.withOwnerWrite,
			HostLimiter:       &svc.cordHosts,
			AppView:           cfg.AppView,
			Constellation:     cfg.Constellation,
			Posts:             cfg.Posts,
			PostGroups:        postGroupsFromMap(cfg.PostLists),
			RescanInterval:    cfg.PostRescanInterval,
			MaxRescanInterval: cfg.MaxPostInterval,
			Pause:             svc.ownerWake.pause,
			ReadOwnerFollows: func(ctx context.Context, client *xrpc.Client) (map[string]bool, error) {
				if follows, ok, err := svc.ownerFollowSnapshot(ctx, svc.owner); err == nil && ok {
					return follows, nil
				}
				return palustre.FetchFollows(ctx, client, svc.owner)
			},
		}
		if cfg.OutputList != "" {
			embedded.OnPostSync = svc.syncPostMembers
		}
		wg.Go(func() {
			err := cordata.RunEmbedded(ctx, embedded)
			if err != nil && ctx.Err() == nil {
				slog.Error("cordata subsystem failed", "error", err)
			}
		})
	}

	health.Ready()
	wg.Wait()
	return nil
}
