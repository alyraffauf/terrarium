package terrarium

import (
	"context"
	"database/sql"

	"github.com/alyraffauf/terrarium/palustre"
	"github.com/prometheus/client_golang/prometheus"
)

var (
	pagesCommitted = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "terrarium_verification_pages_total",
		Help: "Inventory pages committed, including final and confirmed empty inventories.",
	})
	verifiedHints = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "terrarium_verification_hints_total",
		Help: "Hint jobs resolved successfully.",
	})
	pdsChecksCompleted = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "terrarium_pds_checks_total",
		Help: "Capensis PDS account verification checks completed.",
	})
	rateLimited = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "terrarium_verification_pds_429_total",
		Help: "PDS verification responses with status 429.",
	})
	inflight = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "terrarium_verification_inflight",
		Help: "Verification jobs holding a PDS read slot.",
	})
	txSeconds = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "terrarium_sqlite_transaction_seconds",
		Help:    "Terrarium SQLite transaction duration including waiting for the connection.",
		Buckets: prometheus.ExponentialBuckets(.001, 2, 15),
	})
)

func verificationCollectors() []prometheus.Collector {
	return []prometheus.Collector{pagesCommitted, verifiedHints, pdsChecksCompleted, rateLimited, inflight, txSeconds}
}

func queueAges(db *sql.DB, pacer *palustre.WritePacer) []palustre.QueueGauge {
	gauges := []palustre.QueueGauge{
		{
			Name: "terrarium_backpressure_yields_total",
			Help: "Number of times background backfill workers yielded to slow SQLite commits.",
			Read: func(context.Context) (int64, error) {
				if pacer == nil {
					return 0, nil
				}
				return int64(pacer.Yields()), nil
			},
		},
	}
	for lane, source := range map[string]string{
		"fresh":        "scans WHERE continuation=0",
		"continuation": "scans WHERE continuation=1",
		"hint":         "hints WHERE 1=1",
		"pds":          "pds_checks WHERE 1=1",
	} {
		gauges = append(gauges, palustre.QueueGauge{
			Name: "terrarium_verification_" + lane + "_oldest_seconds",
			Help: "Age of the oldest ready " + lane + " verification job.",
			Read: func(ctx context.Context) (int64, error) {
				var age int64
				err := db.QueryRowContext(ctx, "SELECT coalesce(unixepoch()-min(max(queued,due)),0) FROM "+source+" AND due<=unixepoch()").Scan(&age)
				return age, err
			},
		})
	}
	return append(gauges, palustre.QueueGauge{
		Name: "terrarium_verification_last_first_hundred_seconds",
		Help: "Configuration-to-100-distinct-followers duration for the latest measured watched target, or -1 before a measurement.",
		Read: func(ctx context.Context) (int64, error) {
			var seconds int64
			err := db.QueryRowContext(ctx, `SELECT coalesce((SELECT completed-started FROM verification_first_pass
WHERE started IS NOT NULL AND completed IS NOT NULL ORDER BY completed DESC,target LIMIT 1),-1)`).Scan(&seconds)
			return seconds, err
		},
	})
}
