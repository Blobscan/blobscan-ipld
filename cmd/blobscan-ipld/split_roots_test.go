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

func TestEpochRange(t *testing.T) {
	jobs := []pinJob{{epoch: 5}, {epoch: 10}, {epoch: 11}, {epoch: 20}}
	epochs := func(in []pinJob) []uint64 {
		var e []uint64
		for _, j := range in {
			e = append(e, j.epoch)
		}
		return e
	}
	for _, c := range []struct {
		name     string
		from, to uint64
		want     []uint64
	}{
		{"open both ends", 0, 0, []uint64{5, 10, 11, 20}},
		{"from only", 10, 0, []uint64{10, 11, 20}},
		{"to only", 0, 10, []uint64{5, 10}},
		{"both ends are inclusive", 10, 11, []uint64{10, 11}},
		{"empty range", 12, 19, []uint64{}},
	} {
		got := epochs(epochRange(jobs, c.from, c.to))
		if len(got) != len(c.want) {
			t.Errorf("%s: got %v, want %v", c.name, got, c.want)
			continue
		}
		for i := range got {
			if got[i] != c.want[i] {
				t.Errorf("%s: got %v, want %v", c.name, got, c.want)
			}
		}
	}
	if len(jobs) != 4 {
		t.Fatal("the input must not be modified")
	}
}
