package sfn

import (
	"context"
	"errors"
	"sync"
)

// child is one branch of a Parallel state or one iteration of a Map state.
type child func(th *thread, i int) (any, error)

// fanOut runs n children on threads of their own, at most limit at once (0:
// no limit), and returns their outputs in order. The first child error stops
// the others and is returned, unless tolerate, when given, accepts it by
// returning nil: the child's error output then takes its place. Otherwise
// tolerate returns the error to fail with. It is called with the fan-out's
// lock held, so it may count without a lock of its own.
func (e *thread) fanOut(n, limit int, run child, tolerate func(ie *IntegrationError) error) ([]any, error) {
	ctx, cancel := context.WithCancel(e.ctx)
	defer cancel()
	results := make([]any, n)
	var (
		mu    sync.Mutex
		first error
		wg    sync.WaitGroup
		slots chan struct{}
	)
	if limit > 0 && limit < n {
		slots = make(chan struct{}, limit)
	}
launch:
	for i := range n {
		if slots != nil {
			select {
			case slots <- struct{}{}:
			case <-ctx.Done():
				break launch
			}
		}
		if ctx.Err() != nil {
			break
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			if slots != nil {
				defer func() { <-slots }()
			}
			out, err := run(e.child(ctx), i)
			mu.Lock()
			defer mu.Unlock()
			var ie *IntegrationError
			switch {
			case err == nil:
				results[i] = out
				return
			case first != nil, errors.Is(err, errCancelled):
				return // stopped because a sibling failed, or the execution ended
			case errors.As(err, &ie) && tolerate != nil:
				if err = tolerate(ie); err == nil {
					results[i] = errorOutput(ie)
					return
				}
			}
			first = err
			cancel()
		}()
	}
	wg.Wait()
	if e.ctx.Err() != nil {
		return nil, errCancelled
	}
	if first != nil {
		return nil, first
	}
	return results, nil
}

// aborted tells whether a child's error means it was stopped from outside:
// by a failing sibling or by the end of the execution.
func aborted(err error) bool { return errors.Is(err, errCancelled) }
