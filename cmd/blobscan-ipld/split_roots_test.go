package main

import (
	"testing"

	"github.com/blobscan/blobscan-ipld/db"
)

func TestSplitEpochRoots(t *testing.T) {
	const good = "bafyreigz3txjr66s7c7pkvk3qxyfj2mg6zkgr64evtavpasmxlbmdpcaxi"
	records := []db.EpochRecord{
		{Epoch: 1, CID: good},
		{Epoch: 2, CID: ""},     // placeholder: no root yet
		{Epoch: 3, CID: ""},     // placeholder
		{Epoch: 4, CID: "nope"}, // corrupt
		{Epoch: 5, CID: good},
	}
	roots, withoutRoot, unparseable := splitEpochRoots(records)
	if len(roots) != 2 || roots[0].epoch != 1 || roots[1].epoch != 5 {
		t.Fatalf("roots = %+v, want epochs 1 and 5", roots)
	}
	if withoutRoot != 2 {
		t.Errorf("withoutRoot = %d, want 2 (empty CIDs are a backlog, not corruption)", withoutRoot)
	}
	if unparseable != 1 {
		t.Errorf("unparseable = %d, want 1 (only the non-empty bad CID)", unparseable)
	}
}

func TestSplitEpochRootsEmpty(t *testing.T) {
	roots, withoutRoot, unparseable := splitEpochRoots(nil)
	if len(roots) != 0 || withoutRoot != 0 || unparseable != 0 {
		t.Fatalf("got %d/%d/%d, want all zero", len(roots), withoutRoot, unparseable)
	}
}
