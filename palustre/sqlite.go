package palustre

import (
	"context"
	"database/sql"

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
