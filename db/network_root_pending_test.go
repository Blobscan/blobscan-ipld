package db

import (
	"context"
	"reflect"
	"testing"
)

func TestNetworkRootPending(t *testing.T) {
	ctx := context.Background()
	c := testClient(t)

	got, err := c.GetNetworkRootPending(ctx, "mainnet")
	if err != nil || got != nil {
		t.Fatalf("nothing stored: got %v, %v; want nil, nil", got, err)
	}

	if err := c.SetNetworkRootPending(ctx, "mainnet", []string{"bafyA", "bafyB"}); err != nil {
		t.Fatal(err)
	}
	got, _ = c.GetNetworkRootPending(ctx, "mainnet")
	if !reflect.DeepEqual(got, []string{"bafyA", "bafyB"}) {
		t.Errorf("got %v, want [bafyA bafyB] in order", got)
	}

	// Replaced, not appended; and another network does not see it.
	if err := c.SetNetworkRootPending(ctx, "mainnet", []string{"bafyC"}); err != nil {
		t.Fatal(err)
	}
	got, _ = c.GetNetworkRootPending(ctx, "mainnet")
	if !reflect.DeepEqual(got, []string{"bafyC"}) {
		t.Errorf("got %v, want [bafyC]", got)
	}
	if other, _ := c.GetNetworkRootPending(ctx, "sepolia"); other != nil {
		t.Errorf("sepolia sees mainnet's pending list: %v", other)
	}

	// An empty list removes the row, so a clean state leaves nothing behind.
	if err := c.SetNetworkRootPending(ctx, "mainnet", nil); err != nil {
		t.Fatal(err)
	}
	var rows int
	if err := c.pool.QueryRow(ctx, `SELECT count(*) FROM ipld_state WHERE key LIKE 'network_root_pending%'`).Scan(&rows); err != nil || rows != 0 {
		t.Errorf("rows = %d (err %v), want 0", rows, err)
	}
}
