package ipfs

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sort"
	"testing"
	"time"

	"github.com/ipfs/go-cid"
	mh "github.com/multiformats/go-multihash"
)

func mkCID(t *testing.T, s string) cid.Cid {
	t.Helper()
	c, err := cid.V1Builder{Codec: cid.DagCBOR, MhType: mh.SHA2_256}.Sum([]byte(s))
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// fakeKubo answers the three calls of structure_pins.go and records each request.
type fakeKubo struct {
	t      *testing.T
	calls  []url.Values
	paths  []string
	status int
	body   string
}

func (f *fakeKubo) serve() (*Client, func()) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			f.t.Errorf("%s %s: Kubo's RPC needs POST", r.Method, r.URL.Path)
		}
		f.paths = append(f.paths, r.URL.Path)
		f.calls = append(f.calls, r.URL.Query())
		if f.status != 0 {
			w.WriteHeader(f.status)
		}
		_, _ = w.Write([]byte(f.body))
	}))
	c, err := NewClient(srv.URL, 5*time.Second, false, 1)
	if err != nil {
		f.t.Fatal(err)
	}
	return c, srv.Close
}

func TestPinDirect_NonRecursiveAndNamed(t *testing.T) {
	f := &fakeKubo{t: t}
	c, stop := f.serve()
	defer stop()
	id := mkCID(t, "root")

	if err := c.PinDirect(context.Background(), id, "blobscan-network-root-mainnet"); err != nil {
		t.Fatal(err)
	}
	q := f.calls[0]
	if f.paths[0] != "/api/v0/pin/add" || q.Get("arg") != id.String() ||
		q.Get("recursive") != "false" || q.Get("name") != "blobscan-network-root-mainnet" {
		t.Errorf("request %s %v: must be a NON-recursive pin/add of the block with its name", f.paths[0], q)
	}
}

func TestPinDirect_ReportsAnError(t *testing.T) {
	f := &fakeKubo{t: t, status: 500, body: `{"Message":"boom"}`}
	c, stop := f.serve()
	defer stop()
	if err := c.PinDirect(context.Background(), mkCID(t, "x"), ""); err == nil {
		t.Fatal("an HTTP 500 must be an error")
	}
}

func TestUnpin_NotPinnedIsFine_OtherErrorsAreNot(t *testing.T) {
	id := mkCID(t, "page")

	f := &fakeKubo{t: t, status: 500, body: `{"Message":"not pinned or pinned indirectly","Code":0,"Type":"error"}`}
	c, stop := f.serve()
	if err := c.Unpin(context.Background(), id); err != nil {
		t.Errorf("a block that is not pinned must not be an error, got %v", err)
	}
	if f.paths[0] != "/api/v0/pin/rm" || f.calls[0].Get("recursive") != "false" {
		t.Errorf("request %s %v: must be a non-recursive pin/rm", f.paths[0], f.calls[0])
	}
	stop()

	f = &fakeKubo{t: t, status: 500, body: `{"Message":"is pinned recursively"}`}
	c, stop = f.serve()
	defer stop()
	if err := c.Unpin(context.Background(), id); err == nil {
		t.Error("a block pinned recursively must be reported, not silently ignored")
	}
}

func TestNetworkRootStructure(t *testing.T) {
	root, p1, p2 := mkCID(t, "root"), mkCID(t, "page1"), mkCID(t, "page2")
	f := &fakeKubo{t: t, body: `{"latestEpoch":497775,"network":"mainnet","pageSize":10000,"pages":{` +
		`"459":{"/":"` + p1.String() + `"},"460":{"/":"` + p2.String() + `"}},"totalSizeBytes":1,"type":"paged"}`}
	c, stop := f.serve()
	defer stop()

	got, err := c.NetworkRootStructure(context.Background(), root)
	if err != nil {
		t.Fatal(err)
	}
	q := f.calls[0]
	if q.Get("offline") != "true" || q.Get("output-codec") != "dag-json" {
		t.Errorf("must read offline as dag-json, got %v", q)
	}
	var have, want []string
	for _, g := range got {
		have = append(have, g.String())
	}
	for _, w := range []cid.Cid{root, p1, p2} {
		want = append(want, w.String())
	}
	sort.Strings(have)
	sort.Strings(want)
	if len(have) != 3 || have[0] != want[0] || have[1] != want[1] || have[2] != want[2] {
		t.Errorf("structure = %v, want the root and its two pages %v", have, want)
	}
}

func TestNetworkRootStructure_EmptyRootIsJustTheRoot(t *testing.T) {
	root := mkCID(t, "empty")
	f := &fakeKubo{t: t, body: `{"latestEpoch":0,"network":"sepolia","pageSize":10000,"pages":{},"totalSizeBytes":0,"type":"paged"}`}
	c, stop := f.serve()
	defer stop()
	got, err := c.NetworkRootStructure(context.Background(), root)
	if err != nil || len(got) != 1 || !got[0].Equals(root) {
		t.Fatalf("got %v, %v; want only the root", got, err)
	}
}

func TestNetworkRootStructure_MissingBlock(t *testing.T) {
	f := &fakeKubo{t: t, status: 500, body: `{"Message":"ipld: could not find bafy...: not found"}`}
	c, stop := f.serve()
	defer stop()
	_, err := c.NetworkRootStructure(context.Background(), mkCID(t, "gone"))
	if err == nil || !errors.Is(err, ErrBlockNotLocal) {
		t.Errorf("a block that is not local must be ErrBlockNotLocal, got %v", err)
	}
}
