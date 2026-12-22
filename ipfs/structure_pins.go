package ipfs

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"

	"github.com/ipfs/go-cid"
)

// post sends an empty-bodied POST to a Kubo RPC endpoint and returns the status
// and body, for the small calls below.
func (c *Client) post(ctx context.Context, path string, params url.Values) (int, []byte, error) {
	endpoint := fmt.Sprintf("%s/api/v0/%s?%s", c.base, path, params.Encode())
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, nil)
	if err != nil {
		return 0, nil, fmt.Errorf("ipfs: build %s request: %w", path, err)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return 0, nil, fmt.Errorf("ipfs: %s request: %w", path, err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, body, nil
}

// PinDirect makes sure one block is pinned, without following its links. Unlike
// Pin it never walks a DAG, so it is for the few blocks that must survive garbage
// collection while what they point at must not be protected by them (the
// NetworkRoot structure links every epoch). name labels the pin in
// `ipfs pin ls --names`.
//
// A block that is already pinned recursively is already protected: with
// IPFS_PIN_ON_ADD every block block/put uploads is pinned that way, and Kubo
// refuses to add a direct pin next to it. That is success, not an error.
func (c *Client) PinDirect(ctx context.Context, id cid.Cid, name string) error {
	params := url.Values{"arg": {id.String()}, "recursive": {"false"}}
	if name != "" {
		params.Set("name", name)
	}
	status, body, err := c.post(ctx, "pin/add", params)
	if err != nil {
		return err
	}
	if status == http.StatusOK || strings.Contains(string(body), "already pinned recursively") {
		return nil
	}
	return fmt.Errorf("ipfs: pin/add (direct) %s: HTTP %d: %s", id, status, strings.TrimSpace(string(body)))
}

// Unpin removes whatever pin the block itself has, direct or recursive, and
// nothing else: it never touches what the block links to, which keeps the pins it
// has of its own. A recursive pin is what a block uploaded with IPFS_PIN_ON_ADD
// gets. A block that is not pinned is not an error, so the call can be repeated.
//
// Use it only on blocks whose children are protected by their own pins (the
// NetworkRoot structure: epochs are pinned at their own root).
func (c *Client) Unpin(ctx context.Context, id cid.Cid) error {
	status, body, err := c.post(ctx, "pin/rm", url.Values{"arg": {id.String()}, "recursive": {"false"}})
	if err != nil {
		return err
	}
	if status == http.StatusOK || strings.Contains(string(body), "not pinned") {
		return nil
	}
	if strings.Contains(string(body), "is pinned recursively") {
		status, body, err = c.post(ctx, "pin/rm", url.Values{"arg": {id.String()}, "recursive": {"true"}})
		if err != nil {
			return err
		}
		if status == http.StatusOK || strings.Contains(string(body), "not pinned") {
			return nil
		}
	}
	return fmt.Errorf("ipfs: pin/rm %s: HTTP %d: %s", id, status, strings.TrimSpace(string(body)))
}

// ErrBlockNotLocal is returned by NetworkRootStructure when the root block is not
// in the local repo (never uploaded here, or garbage-collected).
var ErrBlockNotLocal = fmt.Errorf("ipfs: block not found locally")

// NetworkRootStructure returns the root and the pages it links to, which are all
// the blocks of a NetworkRoot except the epochs below the pages. It reads the
// local repo only, so it never waits for the network.
func (c *Client) NetworkRootStructure(ctx context.Context, root cid.Cid) ([]cid.Cid, error) {
	status, body, err := c.post(ctx, "dag/get", url.Values{
		"arg": {root.String()}, "output-codec": {"dag-json"}, "offline": {"true"},
	})
	if err != nil {
		return nil, err
	}
	if status != http.StatusOK {
		msg := strings.TrimSpace(string(body))
		if strings.Contains(msg, "not found") {
			return nil, fmt.Errorf("%w: %s", ErrBlockNotLocal, root)
		}
		return nil, fmt.Errorf("ipfs: dag/get %s: HTTP %d: %s", root, status, msg)
	}

	var node struct {
		Pages map[string]struct {
			Link string `json:"/"`
		} `json:"pages"`
	}
	if err := json.Unmarshal(body, &node); err != nil {
		return nil, fmt.Errorf("ipfs: decode network root %s: %w", root, err)
	}
	out := []cid.Cid{root}
	for key, p := range node.Pages {
		pc, err := cid.Decode(p.Link)
		if err != nil {
			return nil, fmt.Errorf("ipfs: network root %s page %q: %w", root, key, err)
		}
		out = append(out, pc)
	}
	return out, nil
}
