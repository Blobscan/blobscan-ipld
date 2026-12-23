package db

import (
	"context"
	"testing"
)

// Needs a throwaway Postgres: TEST_POSTGRES_DSN=postgres://user@host/db go test ./db
func TestSummaryStats_EpochsWithoutRoot(t *testing.T) {
	ctx := context.Background()
	c := testClient(t)

	const root = "bafyreigdyrzt5sfp7udm7hu76uh7y26nf3efuylqabf3oclgtqy55fbzdi"
	// epoch is the primary key on its own, so the networks use disjoint epoch numbers.
	// n1: a finalized epoch, two placeholders (a blob arrived, finalize never ran) and a
	// finalized epoch after them. n2: one placeholder, which must not leak into n1.
	for _, r := range []struct {
		epoch     int
		network   string
		cid       string
		blobCount int
	}{
		{10, "n1", root, 5},
		{11, "n1", "", 0},
		{12, "n1", "", 0},
		{13, "n1", root, 3},
		{500, "n2", "", 0},
	} {
		if _, err := c.pool.Exec(ctx,
			`INSERT INTO ipld_epochs (epoch, network, slot, cid, car_path, blob_count, size_bytes)
			 VALUES ($1, $2, $3, $4, '', $5, 0)`, r.epoch, r.network, r.epoch*32, r.cid, r.blobCount); err != nil {
			t.Fatal(err)
		}
	}

	s, err := c.GetSummaryStats(ctx, "n1")
	if err != nil {
		t.Fatal(err)
	}
	if s.EpochsWithoutRoot != 2 || s.OldestEpochWithoutRoot != 11 {
		t.Errorf("n1: without root = %d (oldest %d), want 2 (oldest 11)", s.EpochsWithoutRoot, s.OldestEpochWithoutRoot)
	}
	// The older metric counts the same rows: a placeholder has blob_count 0 until finalize,
	// so empty_epochs cannot tell "no blobs" from "not finalized". Pin that overlap.
	if s.EmptyEpochCount != 2 {
		t.Errorf("n1: empty epochs = %d, want 2 (the placeholders)", s.EmptyEpochCount)
	}

	s, err = c.GetSummaryStats(ctx, "n2")
	if err != nil {
		t.Fatal(err)
	}
	if s.EpochsWithoutRoot != 1 || s.OldestEpochWithoutRoot != 500 {
		t.Errorf("n2: without root = %d (oldest %d), want 1 (oldest 500)", s.EpochsWithoutRoot, s.OldestEpochWithoutRoot)
	}

	// Nothing to report: zero and no oldest, not an error.
	s, err = c.GetSummaryStats(ctx, "nobody")
	if err != nil {
		t.Fatal(err)
	}
	if s.EpochsWithoutRoot != 0 || s.OldestEpochWithoutRoot != 0 {
		t.Errorf("empty network: %d / %d, want 0 / 0", s.EpochsWithoutRoot, s.OldestEpochWithoutRoot)
	}

	// Finalizing the placeholders clears them.
	if _, err := c.pool.Exec(ctx, `UPDATE ipld_epochs SET cid = $1, blob_count = 2 WHERE epoch IN (11, 12)`, root); err != nil {
		t.Fatal(err)
	}
	if s, _ = c.GetSummaryStats(ctx, "n1"); s.EpochsWithoutRoot != 0 || s.OldestEpochWithoutRoot != 0 {
		t.Errorf("after finalizing: %d / %d, want 0 / 0", s.EpochsWithoutRoot, s.OldestEpochWithoutRoot)
	}
}
