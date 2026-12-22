package ipfs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"sync"

	"github.com/ipfs/go-cid"
)

// IsPinnedRecursively asks the node whether id carries a recursive pin of its own:
// one keyed `pin/ls?arg=<cid>&type=recursive`, which answers in milliseconds and
// never touches the other pins. The answer is false ONLY when Kubo says "not
// pinned"; any other failure (a timeout, a 5xx, an unreadable answer) is an error,
// so a caller cannot take "could not ask" for "not pinned".
//
// It replaces listing the whole pin set (one `pin/ls?type=recursive` with no
// argument). On a node with tens of millions of pins that response is one giant JSON
// object: it outlives any client timeout and it is the kind of work that took Kubo
// into the OOM killer on tango (docs/RISKS.md R20). type=all is not the answer
// either: it resolves indirect pins and takes minutes for a few CIDs.
func (c *Client) IsPinnedRecursively(ctx context.Context, id cid.Cid) (bool, error) {
	status, body, err := c.post(ctx, "pin/ls", url.Values{"arg": {id.String()}, "type": {"recursive"}})
	if err != nil {
		return false, err
	}
	if status == 200 {
		var out struct {
			Keys map[string]struct{ Type string } `json:"Keys"`
		}
		if err := json.Unmarshal(body, &out); err != nil {
			return false, fmt.Errorf("ipfs: pin/ls %s: unreadable answer: %w", id, err)
		}
		return len(out.Keys) > 0, nil
	}
	if strings.Contains(string(body), "not pinned") {
		return false, nil
	}
	return false, fmt.Errorf("ipfs: pin/ls %s: HTTP %d: %s", id, status, strings.TrimSpace(string(body)))
}

// PinnedRecursively checks ids with a bounded pool of IsPinnedRecursively calls and
// returns the canonical string of every one that is pinned. The first error stops
// the whole check and is returned with no partial answer: guessing the rest would
// turn a failed scan into a plausible wrong count. progress, when not nil, is called
// after each id (from one goroutine at a time).
func (c *Client) PinnedRecursively(ctx context.Context, ids []cid.Cid, workers int, progress func(done, total int)) (map[string]struct{}, error) {
	if workers < 1 {
		workers = 1
	}
	parent := ctx
	ctx, cancel := context.WithCancel(parent)
	defer cancel()

	jobs := make(chan cid.Cid)
	var (
		mu       sync.Mutex
		wg       sync.WaitGroup
		pinned   = make(map[string]struct{})
		done     int
		firstErr error
	)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for id := range jobs {
				ok, err := c.IsPinnedRecursively(ctx, id)
				mu.Lock()
				if err != nil {
					if firstErr == nil {
						firstErr = err
						cancel()
					}
				} else if ok {
					pinned[id.String()] = struct{}{}
				}
				done++
				if progress != nil && firstErr == nil {
					progress(done, len(ids))
				}
				mu.Unlock()
			}
		}()
	}
feed:
	for _, id := range ids {
		select {
		case jobs <- id:
		case <-ctx.Done():
			break feed
		}
	}
	close(jobs)
	wg.Wait()

	if firstErr != nil {
		return nil, firstErr
	}
	// The caller gave up (Ctrl-C, deadline): what was gathered is not the answer.
	if err := parent.Err(); err != nil {
		return nil, err
	}
	return pinned, nil
}

// IncompleteDAGs checks, with a bounded pool of VerifyLocal calls, which of ids do not
// have their whole DAG in the local repo, and returns them in the order given. It is
// read-only: `refs -r --offline` never fetches anything. A root that is absent counts as
// incomplete. Any other failure (a timeout, a refused connection, a cut stream) stops
// the whole check and is returned with no partial answer, for the same reason as
// PinnedRecursively: a failed scan must not read as "everything is complete".
func (c *Client) IncompleteDAGs(ctx context.Context, ids []cid.Cid, workers int, progress func(done, total int)) ([]cid.Cid, error) {
	if workers < 1 {
		workers = 1
	}
	parent := ctx
	ctx, cancel := context.WithCancel(parent)
	defer cancel()

	jobs := make(chan cid.Cid)
	var (
		mu         sync.Mutex
		wg         sync.WaitGroup
		incomplete = make(map[string]struct{})
		done       int
		firstErr   error
	)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for id := range jobs {
				err := c.VerifyLocal(ctx, id)
				mu.Lock()
				switch {
				case err == nil:
				case errors.Is(err, ErrBlockMissing):
					incomplete[id.String()] = struct{}{}
				default:
					if firstErr == nil {
						firstErr = err
						cancel()
					}
				}
				done++
				if progress != nil && firstErr == nil {
					progress(done, len(ids))
				}
				mu.Unlock()
			}
		}()
	}
feed:
	for _, id := range ids {
		select {
		case jobs <- id:
		case <-ctx.Done():
			break feed
		}
	}
	close(jobs)
	wg.Wait()

	if firstErr != nil {
		return nil, firstErr
	}
	if err := parent.Err(); err != nil {
		return nil, err
	}
	var out []cid.Cid
	for _, id := range ids {
		if _, bad := incomplete[id.String()]; bad {
			out = append(out, id)
		}
	}
	return out, nil
}
