package generator

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"testing"
	"time"

	blocks "github.com/ipfs/go-block-format"
	"github.com/ipfs/go-cid"
	mh "github.com/multiformats/go-multihash"

	"github.com/blobscan/blobscan-ipld/builder"
	"github.com/blobscan/blobscan-ipld/db"
	"github.com/blobscan/blobscan-ipld/ipfs"
	"github.com/blobscan/blobscan-ipld/store"
	"github.com/blobscan/blobscan-ipld/types"
)

// Needs a throwaway Kubo (its repo is garbage-collected): TEST_KUBO_API=http://127.0.0.1:5001.
// It runs `repo gc` for real, so never point it at a node with data.
//
// It runs in both modes of IPFS_PIN_ON_ADD. With it (mainnet, gnosis, staging) block/put pins
// every uploaded block recursively, so each version of the NetworkRoot arrives already pinned
// and the superseded ones must be unpinned; without it (sepolia, hoodi) nothing is pinned and
// the structure must be pinned directly.
func TestNetworkRootPins_SurviveGarbageCollection(t *testing.T) {
	for _, pinOnAdd := range []bool{false, true} {
		name := "pin_on_add_false"
		if pinOnAdd {
			name = "pin_on_add_true"
		}
		t.Run(name, func(t *testing.T) { testNetworkRootPinsSurviveGC(t, pinOnAdd) })
	}
}

func testNetworkRootPinsSurviveGC(t *testing.T, pinOnAdd bool) {
	api := os.Getenv("TEST_KUBO_API")
	if api == "" {
		t.Skip("TEST_KUBO_API not set")
	}
	ctx := context.Background()
	client, err := ipfs.NewClient(api, 30*time.Second, pinOnAdd, 2)
	if err != nil {
		t.Fatal(err)
	}

	local := func(c cid.Cid) bool { // is the block in the repo?
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost,
			api+"/api/v0/block/stat?"+url.Values{"arg": {c.String()}, "offline": {"true"}}.Encode(), nil)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	}
	gc := func() {
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, api+"/api/v0/repo/gc", nil)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		gcBody, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("repo/gc: HTTP %d: %s", resp.StatusCode, gcBody)
		}
	}

	// repo/gc deletes every unpinned block of the node. Refuse to run unless the repo
	// is a fresh one (a new `ipfs init` holds a handful of objects, tango ~87M).
	statReq, _ := http.NewRequestWithContext(ctx, http.MethodPost, api+"/api/v0/repo/stat", nil)
	statResp, err := http.DefaultClient.Do(statReq)
	if err != nil {
		t.Fatal(err)
	}
	var stat struct{ NumObjects uint64 }
	if err := json.NewDecoder(statResp.Body).Decode(&stat); err != nil {
		t.Fatalf("repo/stat: %v", err)
	}
	statResp.Body.Close()
	if stat.NumObjects > 1000 {
		t.Fatalf("refusing to run repo/gc on %s: its repo holds %d objects, this test needs a throwaway node", api, stat.NumObjects)
	}

	// A client that never pins, whatever the mode under test: for the control block and for
	// the epoch nodes, which hold their own pins in production and are not under test.
	plain, err := ipfs.NewClient(api, 30*time.Second, false, 1)
	if err != nil {
		t.Fatal(err)
	}

	// epochs 1..2999 -> pages 0, 1, 2 (pageSize 1000). The epoch nodes are uploaded, as in
	// production: with IPFS_PIN_ON_ADD the pages are pinned recursively and Kubo has to be
	// able to walk down to them.
	epochs := func(last uint64) []types.EpochResult {
		var out []types.EpochResult
		for _, e := range []uint64{1, 1500, 2500, last} {
			text := fmt.Sprintf("epoch %d of %s", e, t.Name())
			data := append([]byte{0x78, byte(len(text))}, text...) // a CBOR text string
			c, err := cid.V1Builder{Codec: cid.DagCBOR, MhType: mh.SHA2_256}.Sum(data)
			if err != nil {
				t.Fatal(err)
			}
			blk, err := blocks.NewBlockWithCid(data, c)
			if err != nil {
				t.Fatal(err)
			}
			if err := plain.PutBlock(ctx, blk); err != nil {
				t.Fatal(err)
			}
			out = append(out, types.EpochResult{Epoch: e, CID: c})
		}
		return out
	}
	build := func(last uint64) (cid.Cid, []cid.Cid) {
		bs := store.NewMemBlockstore()
		res, err := builder.BuildNetworkRoot(ctx, store.NewLinkSystem(bs), "mainnet", epochs(last), 1000)
		if err != nil {
			t.Fatal(err)
		}
		if err := client.PutBlockstore(ctx, bs); err != nil {
			t.Fatal(err)
		}
		var set []cid.Cid
		for _, b := range bs.All() {
			set = append(set, b.Cid())
		}
		return res.CID, set
	}

	st := &fakeStore{}
	run := func(root cid.Cid, set []cid.Cid) {
		t.Helper()
		if err := replaceNetworkRootPins(ctx, client, st, "mainnet", root, set, func(context.Context) error {
			st.current = &db.NetworkRootState{CID: root.String()}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}

	// A control: a raw block that nothing pins must be collected, or the test would pass
	// on a node whose GC does nothing. It is uploaded by a client that never pins,
	// whatever the mode under test.
	ctrlData := []byte("unpinned control block " + t.Name())
	ctrlCID, err := cid.V1Builder{Codec: cid.Raw, MhType: mh.SHA2_256}.Sum(ctrlData)
	if err != nil {
		t.Fatal(err)
	}
	ctrl, err := blocks.NewBlockWithCid(ctrlData, ctrlCID)
	if err != nil {
		t.Fatal(err)
	}
	if err := plain.PutBlock(ctx, ctrl); err != nil {
		t.Fatal(err)
	}

	r1, set1 := build(2600) // pages 0, 1, 2 (epoch 2600 in page 2)
	run(r1, set1)
	gc()
	if local(ctrl.Cid()) {
		t.Fatal("control block survived repo/gc: this node's GC did not run, the test proves nothing")
	}
	for _, c := range set1 {
		if !local(c) {
			t.Fatalf("v1 block %s was collected although it is pinned", c)
		}
	}
	structure, err := client.NetworkRootStructure(ctx, r1)
	if err != nil || len(structure) != len(set1) {
		t.Fatalf("structure of v1 = %v, %v; want the %d blocks it was built with", structure, err, len(set1))
	}

	// v2 adds an epoch to the last page only: the root and that page change, pages 0 and 1 do not.
	r2, set2 := build(2700)
	if r2 == r1 {
		t.Fatal("the test needs a different second root")
	}
	run(r2, set2)
	gc()
	for _, c := range set2 {
		if !local(c) {
			t.Fatalf("v2 block %s was collected although it is pinned", c)
		}
	}
	shared, onlyV1 := 0, 0
	in2 := map[string]bool{}
	for _, c := range set2 {
		in2[c.String()] = true
	}
	for _, c := range set1 {
		if in2[c.String()] {
			shared++
			continue
		}
		onlyV1++
		if local(c) {
			t.Errorf("v1-only block %s survived: it was unpinned and collected? it must be gone", c)
		}
	}
	if shared != 2 || onlyV1 != 2 {
		t.Errorf("shared=%d v1-only=%d, want 2 shared pages and 2 superseded blocks (root + last page)", shared, onlyV1)
	}
	if len(st.pending) != 0 {
		t.Errorf("pending = %v, want none", st.pending)
	}
}
