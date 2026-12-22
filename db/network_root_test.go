package db

import (
	"context"
	"os"
	"testing"

	"github.com/jackc/pgx/v5"
)

// Needs a throwaway Postgres: TEST_POSTGRES_DSN=postgres://user@host/db go test ./db
// The test drops and recreates the ipld_* tables, so never point it at real data.
func testClient(t *testing.T) *Client {
	t.Helper()
	dsn := os.Getenv("TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("TEST_POSTGRES_DSN not set")
	}
	ctx := context.Background()

	// Start from the schema of a deployment that pre-dates the NetworkRoot
	// columns, with a live cursor already stored, to prove the migration keeps it.
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer conn.Close(ctx)
	for _, q := range []string{
		`DROP TABLE IF EXISTS ipld_blobs, ipld_epochs, ipld_state`,
		`CREATE TABLE ipld_state (key TEXT PRIMARY KEY, value BIGINT NOT NULL DEFAULT 0)`,
		`INSERT INTO ipld_state (key, value) VALUES ('live_mainnet', 459029)`,
	} {
		if _, err := conn.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}

	c, err := New(ctx, dsn)
	if err != nil {
		t.Fatalf("New (runs the migrations): %v", err)
	}
	t.Cleanup(c.Close)
	return c
}

func TestNetworkRootState(t *testing.T) {
	ctx := context.Background()
	c := testClient(t)

	got, err := c.GetNetworkRoot(ctx, "mainnet")
	if err != nil || got != nil {
		t.Fatalf("before any save: got %+v, err %v; want nil, nil", got, err)
	}

	const cid1 = "bafyreigdyrzt5sfp7udm7hu76uh7y26nf3efuylqabf3oclgtqy55fbzdi"
	const cid2 = "bafyreigw7of2rvkeagciwpia3eoe7rxxmfzflgx7fjet3s5k6fskr67o2u"

	if err := c.SaveNetworkRoot(ctx, "mainnet", cid1, 459028, 0); err != nil {
		t.Fatalf("save: %v", err)
	}
	got, err = c.GetNetworkRoot(ctx, "mainnet")
	if err != nil || got == nil {
		t.Fatalf("get: %+v, %v", got, err)
	}
	if got.CID != cid1 || got.LatestEpoch != 459028 || got.EpochsWithoutRoot != 0 || got.UpdatedAt.IsZero() {
		t.Errorf("first save read back as %+v", got)
	}

	// A rebuild replaces the pointer in place, it does not add rows.
	if err := c.SaveNetworkRoot(ctx, "mainnet", cid2, 497775, 38750); err != nil {
		t.Fatalf("second save: %v", err)
	}
	got, _ = c.GetNetworkRoot(ctx, "mainnet")
	if got.CID != cid2 || got.LatestEpoch != 497775 || got.EpochsWithoutRoot != 38750 {
		t.Errorf("second save read back as %+v", got)
	}
	var rows int
	if err := c.pool.QueryRow(ctx, `SELECT count(*) FROM ipld_state WHERE key LIKE 'network_root%'`).Scan(&rows); err != nil || rows != 2 {
		t.Errorf("network_root rows = %d (err %v), want 2", rows, err)
	}

	// Another network does not see it, and the pre-existing cursor survived.
	if other, _ := c.GetNetworkRoot(ctx, "sepolia"); other != nil {
		t.Errorf("sepolia sees mainnet's root: %+v", other)
	}
	var live uint64
	if err := c.pool.QueryRow(ctx, `SELECT value FROM ipld_state WHERE key='live_mainnet'`).Scan(&live); err != nil || live != 459029 {
		t.Errorf("live cursor = %d (err %v), want 459029", live, err)
	}

	// New() is run on every start: the migration must be repeatable.
	c2, err := New(ctx, os.Getenv("TEST_POSTGRES_DSN"))
	if err != nil {
		t.Fatalf("second New: %v", err)
	}
	c2.Close()
}
