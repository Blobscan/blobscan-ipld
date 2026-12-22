package generator

import (
	"context"
	"errors"
	"fmt"

	"github.com/ipfs/go-cid"

	"github.com/blobscan/blobscan-ipld/db"
	"github.com/blobscan/blobscan-ipld/ipfs"
)

// structurePinner is the part of *ipfs.Client the NetworkRoot pins use.
type structurePinner interface {
	PinDirect(ctx context.Context, id cid.Cid, name string) error
	Unpin(ctx context.Context, id cid.Cid) error
	NetworkRootStructure(ctx context.Context, root cid.Cid) ([]cid.Cid, error)
}

// networkRootStore is the part of *db.Client they use.
type networkRootStore interface {
	GetNetworkRoot(ctx context.Context, network string) (*db.NetworkRootState, error)
	GetNetworkRootPending(ctx context.Context, network string) ([]string, error)
	SetNetworkRootPending(ctx context.Context, network string, cids []string) error
}

// NetworkRootPinName is the name of the pins that hold the structure of a network's NetworkRoot.
func NetworkRootPinName(network string) string { return networkRootPinName(network) }

func networkRootPinName(network string) string { return "blobscan-network-root-" + network }

func dedupe(in ...string) []string {
	seen := map[string]bool{}
	var out []string
	for _, s := range in {
		if s != "" && !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}
	return out
}

// replaceNetworkRootPins makes the structure of newRoot (the root block and its
// pages, newSet) the only NetworkRoot structure pinned on the node.
//
// Only that structure is pinned, directly: a recursive pin would walk every epoch
// and blob below it (tens of millions of blocks) and would protect the blobs of
// the networks that are meant to be garbage-collected. Nothing pinned it before,
// so with GC enabled the NetworkRoot was collectable.
//
// Order matters, so that the structure is never unprotected and a crash leaks no
// pin that nothing remembers:
//  1. record every root that may hold pins (the previous one, the unfinished ones
//     and the new one) as pending;
//  2. pin the new structure;
//  3. save() records the new root as the current one, whether or not 2 worked;
//  4. only if 2 worked, unpin what the superseded roots hold that the new one does
//     not, and drop them from pending.
//
// Pages shared between versions (every page but the last one, usually) stay
// pinned. A failure to unpin only leaves the root pending for the next rebuild.
func replaceNetworkRootPins(
	ctx context.Context,
	pins structurePinner,
	store networkRootStore,
	network string,
	newRoot cid.Cid,
	newSet []cid.Cid,
	save func(context.Context) error,
) error {
	prev, err := store.GetNetworkRoot(ctx, network)
	if err != nil {
		return fmt.Errorf("read current network root: %w", err)
	}
	pending, err := store.GetNetworkRootPending(ctx, network)
	if err != nil {
		return fmt.Errorf("read pending network roots: %w", err)
	}
	prevCID := ""
	if prev != nil {
		prevCID = prev.CID
	}
	holders := dedupe(append(append(pending, prevCID), newRoot.String())...)

	if err := store.SetNetworkRootPending(ctx, network, holders); err != nil {
		return fmt.Errorf("record pending network roots: %w", err)
	}

	name := networkRootPinName(network)
	var pinErr error
	for _, c := range newSet {
		if err := pins.PinDirect(ctx, c, name); err != nil {
			pinErr = fmt.Errorf("pin network root block %s: %w", c, err)
			break
		}
	}

	saveErr := save(ctx)

	if pinErr != nil {
		// Keep the old pins: the new structure is not protected yet. Everything stays
		// pending, so the next rebuild retries and cleans up.
		return errors.Join(pinErr, saveErr)
	}

	keep := map[string]bool{}
	for _, c := range newSet {
		keep[c.String()] = true
	}
	var remaining []string
	var cleanErr error
	for _, h := range holders {
		if h == newRoot.String() {
			continue
		}
		hc, err := cid.Decode(h)
		if err != nil {
			continue // not a CID: nothing to unpin, and nothing to retry
		}
		structure, err := pins.NetworkRootStructure(ctx, hc)
		if errors.Is(err, ipfs.ErrBlockNotLocal) {
			continue // a block that is not local cannot be pinned
		}
		if err != nil {
			remaining = append(remaining, h)
			cleanErr = errors.Join(cleanErr, err)
			continue
		}
		failed := false
		for _, c := range structure {
			if keep[c.String()] {
				continue
			}
			if err := pins.Unpin(ctx, c); err != nil {
				failed = true
				cleanErr = errors.Join(cleanErr, err)
			}
		}
		if failed {
			remaining = append(remaining, h)
		}
	}
	if err := store.SetNetworkRootPending(ctx, network, remaining); err != nil {
		cleanErr = errors.Join(cleanErr, fmt.Errorf("update pending network roots: %w", err))
	}
	return errors.Join(saveErr, cleanErr)
}

// NetworkRootPlan is what a rebuild would put in the NetworkRoot.
type NetworkRootPlan struct {
	EpochsIn          int    // epochs with an EpochNode: they go in the root
	EpochsWithoutRoot int    // placeholder rows, left out until they are finalized
	Pages             int    // pages of the root (pageSize epochs each, aligned)
	LatestEpoch       uint64 // highest epoch in the root
}

// PlanNetworkRoot describes the NetworkRoot the rows would produce, without
// building or uploading anything. pageSize below 1000 is raised to 1000, as
// BuildNetworkRoot does.
func PlanNetworkRoot(records []db.EpochRecord, pageSize int) (NetworkRootPlan, error) {
	if pageSize < 1000 {
		pageSize = 1000
	}
	results, skipped, err := epochResultsFromRecords(records)
	if err != nil {
		return NetworkRootPlan{}, err
	}
	plan := NetworkRootPlan{EpochsIn: len(results), EpochsWithoutRoot: skipped}
	pages := map[uint64]bool{}
	for _, r := range results {
		pages[r.Epoch/uint64(pageSize)] = true
		if r.Epoch > plan.LatestEpoch {
			plan.LatestEpoch = r.Epoch
		}
	}
	plan.Pages = len(pages)
	return plan, nil
}

// RebuildNetworkRoot rebuilds, uploads, pins and records the NetworkRoot now.
// Unlike the internal rebuild, which silently does nothing without a database or
// an IPFS node (the run loop is meant to work without them), a command that was
// asked to rebuild must say it could not.
func (g *Generator) RebuildNetworkRoot(ctx context.Context) error {
	if g.db == nil {
		return errors.New("postgres_dsn is required to rebuild the NetworkRoot")
	}
	if g.ipfs == nil {
		return errors.New("an IPFS node is required to rebuild the NetworkRoot (IPFS_SKIP_UPLOAD is set or IPFS_API_ADDR is empty)")
	}
	return g.rebuildNetworkRoot(ctx)
}
