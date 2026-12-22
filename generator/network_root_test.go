package generator

import (
	"strings"
	"testing"

	"github.com/blobscan/blobscan-ipld/db"
)

// A valid CIDv1 (dag-cbor) and a raw one, so the test does not depend on the builder.
const (
	testCIDa = "bafyreigdyrzt5sfp7udm7hu76uh7y26nf3efuylqabf3oclgtqy55fbzdi"
	testCIDb = "bafkreigh2akiscaildcqabsyg3dfr6chu3fgpregiymsck7e7aqa4s52zy"
)

func TestEpochResultsFromRecords_SkipsEpochsWithoutRoot(t *testing.T) {
	records := []db.EpochRecord{
		{Epoch: 10, CID: testCIDa, SizeBytes: 100},
		{Epoch: 11, CID: ""}, // placeholder created by SaveBlobs in push mode
		{Epoch: 12, CID: testCIDb, SizeBytes: 200},
		{Epoch: 13, CID: ""},
	}

	got, skipped, err := epochResultsFromRecords(records)
	if err != nil {
		t.Fatalf("an empty cid must not fail the NetworkRoot: %v", err)
	}
	if skipped != 2 {
		t.Errorf("skipped = %d, want 2", skipped)
	}
	if len(got) != 2 || got[0].Epoch != 10 || got[1].Epoch != 12 {
		t.Fatalf("got epochs %+v, want 10 and 12 in order", got)
	}
	if got[0].CID.String() != testCIDa || got[1].ApproximateSizeBytes != 200 {
		t.Errorf("fields not carried over: %+v", got)
	}
}

func TestEpochResultsFromRecords_AllWithRoot(t *testing.T) {
	got, skipped, err := epochResultsFromRecords([]db.EpochRecord{{Epoch: 1, CID: testCIDa}})
	if err != nil || skipped != 0 || len(got) != 1 {
		t.Fatalf("got %v, skipped %d, err %v", got, skipped, err)
	}
}

func TestEpochResultsFromRecords_OnlyPlaceholders(t *testing.T) {
	got, skipped, err := epochResultsFromRecords([]db.EpochRecord{{Epoch: 1}, {Epoch: 2}})
	if err != nil || skipped != 2 || len(got) != 0 {
		t.Fatalf("got %v, skipped %d, err %v", got, skipped, err)
	}
}

func TestEpochResultsFromRecords_CorruptCIDStillFails(t *testing.T) {
	_, _, err := epochResultsFromRecords([]db.EpochRecord{{Epoch: 7, CID: "not-a-cid"}})
	if err == nil {
		t.Fatal("a non-empty cid that does not parse must be an error")
	}
	if !strings.Contains(err.Error(), "epoch 7") {
		t.Errorf("error should name the epoch: %v", err)
	}
}
