package palustre

import (
	"context"
	"database/sql"
	"net/url"
	"path/filepath"

	_ "modernc.org/sqlite"
)

// OpenSQLite configures the single writer used by the stateful daemons.
// In WAL mode, synchronous=NORMAL preserves crash consistency without forcing
// an fsync on every small cursor or queue transaction.
func OpenSQLite(ctx context.Context, path string) (*sql.DB, error) {
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	const pragmas = `
PRAGMA journal_mode=WAL;
PRAGMA synchronous=NORMAL;
PRAGMA busy_timeout=5000;
PRAGMA temp_store=MEMORY;
PRAGMA cache_size=-16000;
PRAGMA wal_autocheckpoint=2000;
`
	if _, err := db.ExecContext(ctx, pragmas); err != nil {
		db.Close()
		return nil, err
	}
	return db, nil
}

// OpenSQLiteReadOnly opens a concurrent read-only pool against a WAL-mode
// SQLite database so read queries never contend with the single writer.
func OpenSQLiteReadOnly(ctx context.Context, path string, maxConns int) (*sql.DB, error) {
	absolute, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	query := url.Values{
		"mode": {"ro"},
		"_pragma": {
			"busy_timeout(5000)",
			"query_only(1)",
			"temp_store(2)",
			"cache_size(-16000)",
		},
	}
	dsn := url.URL{Scheme: "file", Path: absolute, RawQuery: query.Encode()}
	db, err := sql.Open("sqlite", dsn.String())
	if err != nil {
		return nil, err
	}
	if maxConns < 1 {
		maxConns = 1
	}
	db.SetMaxOpenConns(maxConns)
	db.SetMaxIdleConns(maxConns)
	if err := db.PingContext(ctx); err != nil {
		db.Close()
		return nil, err
	}
	return db, nil
}
