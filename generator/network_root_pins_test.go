package generator

import (
	"context"
	"errors"
	"sort"
	"testing"

	"github.com/ipfs/go-cid"
	mh "github.com/multiformats/go-multihash"

	"github.com/blobscan/blobscan-ipld/db"
	"github.com/blobscan/blobscan-ipld/ipfs"
)

func mk(t *testing.T, s string) cid.Cid {
	t.Helper()
	c, err := cid.V1Builder{Codec: cid.DagCBOR, MhType: mh.SHA2_256}.Sum([]byte(s))
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// fakeNode is a Kubo that remembers its direct pins and the structure of the roots it holds.
type fakeNode struct {
	events    []string
	pinned    map[string]bool
	structure map[string][]cid.Cid // root -> root + pages
	failPin   map[string]bool
	failUnpin map[string]bool
}

func newNode() *fakeNode {
	return &fakeNode{pinned: map[string]bool{}, structure: map[string][]cid.Cid{}, failPin: map[string]bool{}, failUnpin: map[string]bool{}}
}

func (n *fakeNode) PinDirect(_ context.Context, id cid.Cid, _ string) error {
	if n.failPin[id.String()] {
		return errors.New("pin refused")
	}
	n.events = append(n.events, "pin")
	n.pinned[id.String()] = true
	return nil
}
func (n *fakeNode) Unpin(_ context.Context, id cid.Cid) error {
	if n.failUnpin[id.String()] {
		return errors.New("unpin refused")
	}
	n.events = append(n.events, "unpin")
	delete(n.pinned, id.String())
	return nil
}
func (n *fakeNode) NetworkRootStructure(_ context.Context, root cid.Cid) ([]cid.Cid, error) {
	s, ok := n.structure[root.String()]
	if !ok {
		return nil, ipfs.ErrBlockNotLocal
	}
	return s, nil
}

type fakeStore struct {
	current *db.NetworkRootState
	pending []string
}

func (s *fakeStore) GetNetworkRoot(context.Context, string) (*db.NetworkRootState, error) {
	return s.current, nil
}
func (s *fakeStore) GetNetworkRootPending(context.Context, string) ([]string, error) {
	return append([]string(nil), s.pending...), nil
}
func (s *fakeStore) SetNetworkRootPending(_ context.Context, _ string, c []string) error {
	s.pending = append([]string(nil), c...)
	return nil
}

// rebuild runs one rebuild whose structure is root + pages, as the node would hold it.
func rebuild(t *testing.T, n *fakeNode, s *fakeStore, root cid.Cid, pages ...cid.Cid) error {
	t.Helper()
	set := append([]cid.Cid{root}, pages...)
	n.structure[root.String()] = set
	return replaceNetworkRootPins(context.Background(), n, s, "mainnet", root, set, func(context.Context) error {
		n.events = append(n.events, "save")
		s.current = &db.NetworkRootState{CID: root.String()}
		return nil
	})
}

func pinnedList(n *fakeNode) []string {
	var out []string
	for k := range n.pinned {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func names(cs ...cid.Cid) []string {
	var out []string
	for _, c := range cs {
		out = append(out, c.String())
	}
	sort.Strings(out)
	return out
}

func equal(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func TestReplaceNetworkRootPins_FirstRebuildPinsTheStructure(t *testing.T) {
	n, s := newNode(), &fakeStore{}
	r1, a, b := mk(t, "r1"), mk(t, "a"), mk(t, "b")
	if err := rebuild(t, n, s, r1, a, b); err != nil {
		t.Fatal(err)
	}
	if got, want := pinnedList(n), names(r1, a, b); !equal(got, want) {
		t.Errorf("pinned %v, want %v", got, want)
	}
	if len(s.pending) != 0 {
		t.Errorf("pending = %v, want none after a clean rebuild", s.pending)
	}
}

func TestReplaceNetworkRootPins_SecondRebuildKeepsSharedPagesAndOrdersTheWork(t *testing.T) {
	n, s := newNode(), &fakeStore{}
	r1, r2, a, b, c := mk(t, "r1"), mk(t, "r2"), mk(t, "a"), mk(t, "b"), mk(t, "c")
	if err := rebuild(t, n, s, r1, a, b); err != nil {
		t.Fatal(err)
	}
	n.events = nil

	if err := rebuild(t, n, s, r2, a, c); err != nil {
		t.Fatal(err)
	}
	// Page a is in both versions: it stays pinned. r1 and b were only in the old one.
	if got, want := pinnedList(n), names(r2, a, c); !equal(got, want) {
		t.Errorf("pinned %v, want %v (r1 and b unpinned, a kept)", got, want)
	}
	// Never unprotected: every pin, then the save, then the unpins.
	want := []string{"pin", "pin", "pin", "save", "unpin", "unpin"}
	if !equal(n.events, want) {
		t.Errorf("order %v, want %v", n.events, want)
	}
	if len(s.pending) != 0 {
		t.Errorf("pending = %v", s.pending)
	}
}

func TestReplaceNetworkRootPins_UnpinFailureIsRetriedByTheNextRebuild(t *testing.T) {
	n, s := newNode(), &fakeStore{}
	r1, r2, r3, a, b, c, d := mk(t, "r1"), mk(t, "r2"), mk(t, "r3"), mk(t, "a"), mk(t, "b"), mk(t, "c"), mk(t, "d")
	if err := rebuild(t, n, s, r1, a, b); err != nil {
		t.Fatal(err)
	}

	n.failUnpin[b.String()] = true
	if err := rebuild(t, n, s, r2, a, c); err == nil {
		t.Fatal("a failed unpin must be reported")
	}
	if !n.pinned[b.String()] {
		t.Fatal("b should still be pinned after the failure")
	}
	if !equal(s.pending, []string{r1.String()}) {
		t.Fatalf("pending = %v, want only the root that was not cleaned (r1)", s.pending)
	}

	delete(n.failUnpin, b.String())
	if err := rebuild(t, n, s, r3, a, d); err != nil {
		t.Fatal(err)
	}
	if got, want := pinnedList(n), names(r3, a, d); !equal(got, want) {
		t.Errorf("pinned %v, want %v: the leaked b must be cleaned by the next rebuild", got, want)
	}
	if len(s.pending) != 0 {
		t.Errorf("pending = %v", s.pending)
	}
}

func TestReplaceNetworkRootPins_PinFailureKeepsTheOldPinsAndStillSavesTheCID(t *testing.T) {
	n, s := newNode(), &fakeStore{}
	r1, r2, r3, a, b, c := mk(t, "r1"), mk(t, "r2"), mk(t, "r3"), mk(t, "a"), mk(t, "b"), mk(t, "c")
	if err := rebuild(t, n, s, r1, a, b); err != nil {
		t.Fatal(err)
	}

	n.failPin[c.String()] = true
	if err := rebuild(t, n, s, r2, a, c); err == nil {
		t.Fatal("a failed pin must be reported")
	}
	if s.current == nil || s.current.CID != r2.String() {
		t.Errorf("the CID must be saved even if pinning failed, current = %+v", s.current)
	}
	if !n.pinned[r1.String()] || !n.pinned[b.String()] {
		t.Errorf("the old structure must stay pinned while the new one is not: %v", pinnedList(n))
	}
	// Both are remembered, or the old pins would be lost once the pointer moved on.
	if !equal(s.pending, names(r1, r2)) {
		t.Errorf("pending = %v, want r1 and r2", s.pending)
	}

	delete(n.failPin, c.String())
	if err := rebuild(t, n, s, r3, a, c); err != nil {
		t.Fatal(err)
	}
	if got, want := pinnedList(n), names(r3, a, c); !equal(got, want) {
		t.Errorf("pinned %v, want %v", got, want)
	}
	if len(s.pending) != 0 {
		t.Errorf("pending = %v", s.pending)
	}
}

func TestReplaceNetworkRootPins_ARootThatIsNoLongerLocalIsDropped(t *testing.T) {
	n, s := newNode(), &fakeStore{pending: []string{mk(t, "ghost").String()}}
	r1, a := mk(t, "r1"), mk(t, "a")
	if err := rebuild(t, n, s, r1, a); err != nil {
		t.Fatalf("a root whose blocks are gone cannot hold pins and must not be an error: %v", err)
	}
	if len(s.pending) != 0 {
		t.Errorf("pending = %v, the ghost root must be forgotten", s.pending)
	}
}

func TestReplaceNetworkRootPins_SameRootTwiceChangesNothing(t *testing.T) {
	n, s := newNode(), &fakeStore{}
	r1, a := mk(t, "r1"), mk(t, "a")
	for i := 0; i < 2; i++ {
		if err := rebuild(t, n, s, r1, a); err != nil {
			t.Fatal(err)
		}
	}
	if got, want := pinnedList(n), names(r1, a); !equal(got, want) {
		t.Errorf("pinned %v, want %v", got, want)
	}
}
