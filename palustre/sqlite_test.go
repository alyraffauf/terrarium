package palustre

import (
	"path/filepath"
	"testing"
)

func TestOpenSQLiteReadOnlyConcurrentWithWriteTx(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "state.sqlite")
	writer, err := OpenSQLite(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()

	if _, err := writer.ExecContext(ctx, "CREATE TABLE items(k TEXT PRIMARY KEY, v INT)"); err != nil {
		t.Fatal(err)
	}
	if _, err := writer.ExecContext(ctx, "INSERT INTO items VALUES('a', 1)"); err != nil {
		t.Fatal(err)
	}

	reader, err := OpenSQLiteReadOnly(ctx, path, 2)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()

	// Hold an open write transaction on the single writer while reading concurrently.
	tx, err := writer.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, "INSERT INTO items VALUES('b', 2)"); err != nil {
		_ = tx.Rollback()
		t.Fatal(err)
	}

	var count int
	if err := reader.QueryRowContext(ctx, "SELECT count(*) FROM items").Scan(&count); err != nil {
		_ = tx.Rollback()
		t.Fatalf("read during open write tx failed: %v", err)
	}
	if count != 1 {
		_ = tx.Rollback()
		t.Fatalf("read saw uncommitted rows: count = %d, want 1", count)
	}

	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := reader.QueryRowContext(ctx, "SELECT count(*) FROM items").Scan(&count); err != nil {
		t.Fatalf("read after commit failed: %v", err)
	}
	if count != 2 {
		t.Fatalf("read after commit: count = %d, want 2", count)
	}

	// Read-only pool must reject writes.
	if _, err := reader.ExecContext(ctx, "INSERT INTO items VALUES('c', 3)"); err == nil {
		t.Fatal("expected read-only pool to reject INSERT")
	}
}
