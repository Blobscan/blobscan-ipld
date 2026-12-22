package ipfs

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	blocks "github.com/ipfs/go-block-format"
	"github.com/ipfs/go-cid"
	"github.com/ipld/go-ipld-prime/codec/dagcbor"
	"github.com/ipld/go-ipld-prime/datamodel"
	"github.com/ipld/go-ipld-prime/fluent/qp"
	cidlink "github.com/ipld/go-ipld-prime/linking/cid"
	"github.com/ipld/go-ipld-prime/node/basicnode"
	"github.com/multiformats/go-multihash"
)

// dagCBORBlock is a small dag-cbor block, optionally linking to another block.
func dagCBORBlock(t *testing.T, label string, link *cid.Cid) blocks.Block {
	t.Helper()
	n, err := qp.BuildMap(basicnode.Prototype.Any, 2, func(ma datamodel.MapAssembler) {
		qp.MapEntry(ma, "label", qp.String(label))
		if link != nil {
			qp.MapEntry(ma, "child", qp.Link(cidlink.Link{Cid: *link}))
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	if err := dagcbor.Encode(n, &buf); err != nil {
		t.Fatal(err)
	}
	h, err := multihash.Sum(buf.Bytes(), multihash.SHA2_256, -1)
	if err != nil {
		t.Fatal(err)
	}
	blk, err := blocks.NewBlockWithCid(buf.Bytes(), cid.NewCidV1(cid.DagCBOR, h))
	if err != nil {
		t.Fatal(err)
	}
	return blk
}

func testCID(t *testing.T, n int) cid.Cid {
	t.Helper()
	h, err := multihash.Sum([]byte(fmt.Sprintf("root-%d", n)), multihash.SHA2_256, -1)
	if err != nil {
		t.Fatal(err)
	}
	return cid.NewCidV1(cid.DagCBOR, h)
}

// refsNode answers refs the way Kubo 0.43 does (captured from a real node): a missing
// child or root is a 200 with {"Ref":"","Err":...}, not an HTTP error.
type refsNode struct {
	t        *testing.T
	missing  map[string]string // cid -> Err text of the stream
	http500  map[string]bool
	cutAfter map[string]bool // 200, some refs, then an error in the X-Stream-Error trailer
}

func (n *refsNode) serve() (*Client, func()) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if !strings.HasSuffix(r.URL.Path, "/refs") || q.Get("offline") != "true" || q.Get("recursive") != "true" {
			n.t.Errorf("unexpected call %s?%s: a DAG check must be refs recursive and offline (it must never fetch)", r.URL.Path, r.URL.RawQuery)
		}
		arg := q.Get("arg")
		switch {
		case n.http500[arg]:
			w.WriteHeader(500)
			fmt.Fprint(w, `{"Message":"disk on fire","Code":0,"Type":"error"}`)
		case n.missing[arg] != "":
			w.Header().Set("Trailer", "X-Stream-Error")
			fmt.Fprintf(w, `{"Ref":"","Err":%q}`+"\n", n.missing[arg])
		case n.cutAfter[arg]:
			w.Header().Set("Trailer", "X-Stream-Error")
			fmt.Fprint(w, `{"Ref":"bafkreia","Err":""}`+"\n")
			w.(http.Flusher).Flush()
			w.Header().Set("X-Stream-Error", "context deadline exceeded")
		default:
			w.Header().Set("Trailer", "X-Stream-Error")
			fmt.Fprint(w, `{"Ref":"bafkreia","Err":""}`+"\n"+`{"Ref":"bafkreib","Err":""}`+"\n")
		}
	}))
	c, err := NewClient(srv.URL, 5*time.Second, false, 1)
	if err != nil {
		n.t.Fatal(err)
	}
	return c, srv.Close
}

func TestIncompleteDAGs_FindsOnlyTheMissing(t *testing.T) {
	ids := []cid.Cid{testCID(t, 1), testCID(t, 2), testCID(t, 3), testCID(t, 4)}
	n := &refsNode{t: t, missing: map[string]string{
		ids[1].String(): "failed to fetch all nodes",                                     // a child is absent
		ids[3].String(): "block was not found locally (offline): ipld: could not find x", // the root is absent
	}}
	c, stop := n.serve()
	defer stop()

	got, err := c.IncompleteDAGs(context.Background(), ids, 3, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0] != ids[1] || got[1] != ids[3] {
		t.Fatalf("incomplete = %v, want [%s %s] in the order given", got, ids[1], ids[3])
	}
}

func TestIncompleteDAGs_AllComplete(t *testing.T) {
	ids := []cid.Cid{testCID(t, 1), testCID(t, 2)}
	c, stop := (&refsNode{t: t}).serve()
	defer stop()
	got, err := c.IncompleteDAGs(context.Background(), ids, 2, nil)
	if err != nil || len(got) != 0 {
		t.Fatalf("got %v, %v; want none incomplete", got, err)
	}
}

// A node that cannot answer is not an incomplete DAG: the check must fail with no
// answer, or a dead Kubo would print "all complete" (or "all incomplete").
func TestIncompleteDAGs_FailureIsNotAnAnswer(t *testing.T) {
	ids := []cid.Cid{testCID(t, 1), testCID(t, 2), testCID(t, 3)}
	for name, node := range map[string]*refsNode{
		"http 500":   {http500: map[string]bool{ids[1].String(): true}},
		"cut stream": {cutAfter: map[string]bool{ids[1].String(): true}},
	} {
		t.Run(name, func(t *testing.T) {
			node.t = t
			c, stop := node.serve()
			defer stop()
			got, err := c.IncompleteDAGs(context.Background(), ids, 1, nil)
			if err == nil {
				t.Fatalf("want an error, got result %v", got)
			}
			if errors.Is(err, ErrBlockMissing) {
				t.Fatalf("a node failure must not be reported as a missing block: %v", err)
			}
			if got != nil {
				t.Fatalf("no partial answer expected, got %v", got)
			}
		})
	}
}

func TestVerifyLocal_MissingBlockIsTyped(t *testing.T) {
	id := testCID(t, 1)
	c, stop := (&refsNode{t: t, missing: map[string]string{id.String(): "failed to fetch all nodes"}}).serve()
	defer stop()
	err := c.VerifyLocal(context.Background(), id)
	if !errors.Is(err, ErrBlockMissing) {
		t.Fatalf("err = %v, want ErrBlockMissing", err)
	}
	// Callers match on this text (cmd/blobscan-ipld pinWithRetry): keep it.
	if !strings.Contains(err.Error(), "block missing locally") {
		t.Fatalf("message lost its wording: %q", err)
	}
}

// Against a real Kubo: the stream and the Err field are what the fake above copies, so this
// is the check that the copy is faithful. Needs a throwaway node (it only stores two small
// blocks, but still: TEST_KUBO_API=http://127.0.0.1:5001).
func TestIncompleteDAGs_RealKubo(t *testing.T) {
	api := os.Getenv("TEST_KUBO_API")
	if api == "" {
		t.Skip("TEST_KUBO_API not set")
	}
	ctx := context.Background()
	c, err := NewClient(api, 30*time.Second, false, 1)
	if err != nil {
		t.Fatal(err)
	}
	child := dagCBORBlock(t, fmt.Sprintf("child-%d", time.Now().UnixNano()), nil)
	childCID := child.Cid()
	parent := dagCBORBlock(t, "parent", &childCID)
	if err := c.PutBlock(ctx, parent); err != nil { // the parent only: its child is missing
		t.Fatal(err)
	}
	absent := testCID(t, int(time.Now().UnixNano()%1_000_000))

	got, err := c.IncompleteDAGs(ctx, []cid.Cid{parent.Cid(), absent}, 2, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 {
		t.Fatalf("with the child and the other root absent, incomplete = %v, want both", got)
	}

	if err := c.PutBlock(ctx, child); err != nil {
		t.Fatal(err)
	}
	got, err = c.IncompleteDAGs(ctx, []cid.Cid{parent.Cid()}, 1, nil)
	if err != nil || len(got) != 0 {
		t.Fatalf("after storing the child: incomplete = %v, err = %v; want complete", got, err)
	}
}
