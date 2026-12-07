package storage

import (
	"context"
	"database/sql"
	"embed"
	"io/fs"

	"github.com/alyraffauf/terrarium/palustre"
)

//go:embed migrations/*.sql
var migrationFiles embed.FS

// Migrations exposes the embedded SQL migrations directory.
var Migrations, _ = fs.Sub(migrationFiles, "migrations")

// Migrate applies all embedded SQLite migrations for the unified Terrarium store.
func Migrate(ctx context.Context, db *sql.DB) error {
	return palustre.MigrateSQLite(ctx, db, Migrations)
}
