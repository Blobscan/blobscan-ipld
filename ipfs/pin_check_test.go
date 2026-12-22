package ipfs

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ipfs/go-cid"
)

// pinNode is a Kubo that answers pin/ls per CID, like the real one for `arg=`:
// the real answers were captured from Kubo 0.42/0.43.
type pinNode struct {
	t      *testing.T
	pinned map[string]bool // cid -> recursively pinned
	broken map[string]bool // cid -> the node fails on it
	calls  atomic.Int64
	mu     sync.Mutex
	args   []string
}

func (n *pinNode) serve() (*Client, func()) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasSuffix(r.URL.Path, "/pin/ls") {
			n.t.Errorf("unexpected call %s", r.URL.Path)
		}
		arg := r.URL.Query().Get("arg")
		if arg == "" {
			// The call this code exists to avoid: listing every pin of the node.
			n.t.Errorf("pin/ls without arg: that lists the whole pin set")
		}
		if r.URL.Query().Get("type") != "recursive" {
			n.t.Errorf("type = %q, want recursive (type=all resolves indirect pins and is slow)", r.URL.Query().Get("type"))
		}
		n.calls.Add(1)
		n.mu.Lock()
		n.args = append(n.args, arg)
		n.mu.Unlock()
		switch {
		case n.broken[arg]:
			w.WriteHeader(500)
			fmt.Fprint(w, `{"Message":"disk on fire","Code":0,"Type":"error"}`)
		case n.pinned[arg]:
			fmt.Fprintf(w, `{"Keys":{%q:{"Type":"recursive"}}}`, arg)
		default:
			w.WriteHeader(500)
			fmt.Fprintf(w, `{"Message":"path '%s' is not pinned","Code":0,"Type":"error"}`, arg)
		}
	}))
	c, err := NewClient(srv.URL, 5*time.Second, false, 1)
	if err != nil {
		n.t.Fatal(err)
	}
	return c, srv.Close
}

func ids(t *testing.T, n int) []cid.Cid {
	var out []cid.Cid
	for i := 0; i < n; i++ {
		out = append(out, mkCID(t, fmt.Sprintf("epoch-%d", i)))
	}
	return out
}

func TestIsPinnedRecursively(t *testing.T) {
	all := ids(t, 3)
	n := &pinNode{t: t, pinned: map[string]bool{all[0].String(): true}, broken: map[string]bool{all[2].String(): true}}
	c, stop := n.serve()
	defer stop()
	ctx := context.Background()

	if ok, err := c.IsPinnedRecursively(ctx, all[0]); err != nil || !ok {
		t.Errorf("pinned: got %v, %v", ok, err)
	}
	if ok, err := c.IsPinnedRecursively(ctx, all[1]); err != nil || ok {
		t.Errorf("not pinned must be false with NO error, got %v, %v", ok, err)
	}
	if ok, err := c.IsPinnedRecursively(ctx, all[2]); err == nil || ok {
		t.Errorf("a node failure must be an error, never 'not pinned': got %v, %v", ok, err)
	}
}

func TestPinnedRecursively_ReturnsExactlyThePinnedOnes(t *testing.T) {
	all := ids(t, 60)
	n := &pinNode{t: t, pinned: map[string]bool{}}
	want := map[string]bool{}
	for i, id := range all {
		if i%3 != 0 { // two thirds pinned
			n.pinned[id.String()] = true
			want[id.String()] = true
		}
	}
	c, stop := n.serve()
	defer stop()

	var last int
	got, err := c.PinnedRecursively(context.Background(), all, 8, func(done, total int) {
		if total != 60 || done < last {
			t.Errorf("progress went %d -> %d of %d", last, done, total)
		}
		last = done
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != len(want) {
		t.Fatalf("pinned = %d, want %d", len(got), len(want))
	}
	for k := range want {
		if _, ok := got[k]; !ok {
			t.Errorf("missing %s", k)
		}
	}
	if n.calls.Load() != 60 || last != 60 {
		t.Errorf("one keyed call per epoch: calls=%d progress=%d", n.calls.Load(), last)
	}
}

// The reason for the rewrite: a failed scan must NOT come back as a smaller set. The
// old code logged a warning and went on with an empty one, so a dry-run printed
// already_pinned=0 whatever was pinned.
func TestPinnedRecursively_AnErrorStopsTheScanWithNoPartialAnswer(t *testing.T) {
	all := ids(t, 500)
	n := &pinNode{t: t, pinned: map[string]bool{}, broken: map[string]bool{all[5].String(): true}}
	for _, id := range all {
		n.pinned[id.String()] = true
	}
	c, stop := n.serve()
	defer stop()

	got, err := c.PinnedRecursively(context.Background(), all, 4, nil)
	if err == nil {
		t.Fatal("a failing lookup must fail the scan")
	}
	if got != nil {
		t.Errorf("no partial set may come back with an error, got %d entries", len(got))
	}
	if !strings.Contains(err.Error(), "disk on fire") {
		t.Errorf("the cause must reach the caller: %v", err)
	}
	if n.calls.Load() >= 500 {
		t.Errorf("the scan must stop early, not ask the node about all %d epochs (%d calls)", len(all), n.calls.Load())
	}
}

func TestPinnedRecursively_CancelledByTheCallerIsAnError(t *testing.T) {
	all := ids(t, 200)
	n := &pinNode{t: t, pinned: map[string]bool{}}
	c, stop := n.serve()
	defer stop()

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // Ctrl-C before the scan starts
	got, err := c.PinnedRecursively(ctx, all, 4, nil)
	if err == nil || got != nil {
		t.Errorf("a cancelled scan must be an error with no set: got %v, %v", got, err)
	}
}

func TestPinnedRecursively_NothingToCheck(t *testing.T) {
	n := &pinNode{t: t}
	c, stop := n.serve()
	defer stop()
	got, err := c.PinnedRecursively(context.Background(), nil, 4, nil)
	if err != nil || len(got) != 0 || n.calls.Load() != 0 {
		t.Errorf("got %v, %v, %d calls", got, err, n.calls.Load())
	}
}
