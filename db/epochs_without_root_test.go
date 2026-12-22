package db

import (
	"context"
	"reflect"
	"testing"
)

func TestGetEpochsWithoutRoot(t *testing.T) {
	ctx := context.Background()
	c := testClient(t)

	// 100 and 103 are finalized; 101, 102, 104 and 105 are placeholders; mainnet only.
	for _, r := range []struct {
		epoch   int64
		network string
		cid     string
	}{
		{100, "mainnet", "bafyreigdyrzt5sfp7udm7hu76uh7y26nf3efuylqabf3oclgtqy55fbzdi"},
		{101, "mainnet", ""},
		{102, "mainnet", ""},
		{103, "mainnet", "bafyreigw7of2rvkeagciwpia3eoe7rxxmfzflgx7fjet3s5k6fskr67o2u"},
		{104, "mainnet", ""},
		{105, "sepolia", ""},
		{200, "mainnet", ""},
	} {
		if _, err := c.pool.Exec(ctx, `
			INSERT INTO ipld_epochs (epoch, network, slot, cid, car_path, blob_count, size_bytes)
			VALUES ($1::bigint, $2, $1::bigint*32, $3, '', 0, 0)`, r.epoch, r.network, r.cid); err != nil {
			t.Fatalf("insert %d: %v", r.epoch, err)
		}
	}

	got, err := c.GetEpochsWithoutRoot(ctx, "mainnet", 100, 199)
	if err != nil {
		t.Fatal(err)
	}
	if want := []uint64{101, 102, 104}; !reflect.DeepEqual(got, want) {
		t.Errorf("range 100-199 = %v, want %v (no finalized epochs, no other network, nothing past 199)", got, want)
	}

	got, _ = c.GetEpochsWithoutRoot(ctx, "mainnet", 1, 99)
	if len(got) != 0 {
		t.Errorf("empty range returned %v", got)
	}
	got, _ = c.GetEpochsWithoutRoot(ctx, "mainnet", 104, 200)
	if want := []uint64{104, 200}; !reflect.DeepEqual(got, want) {
		t.Errorf("bounds are inclusive: got %v, want %v", got, want)
	}
}
