package utunoti

import (
	"context"
	"errors"
	"sync"
	"time"
)

type requestScope uint8

const (
	transportOnly requestScope = iota
	accountRequest
	videoListRequest
)

const accountMinuteScope = "account_minute"

// A gate advances only after a sender actually acquires it, so cancellation and
// time spent idle cannot accumulate permissions for a burst.
type gate struct {
	mu          sync.Mutex
	next        time.Time
	last        time.Time
	blocked     time.Time
	listUntil   time.Time
	listRetry   time.Time
	minuteUntil time.Time
	minuteRetry time.Time
	background  int
	changed     chan struct{}
	forward     *gate
}

func (g *gate) wait(ctx context.Context, interval time.Duration, scope requestScope, background bool) (func(), error) {
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		g.mu.Lock()
		if target := g.forward; target != nil {
			g.mu.Unlock()
			return target.wait(ctx, interval, scope, background)
		}
		now := time.Now()
		until := later(later(g.next, g.last.Add(interval)), g.blocked)
		if throttled := g.limit(scope, now); throttled.err != nil {
			until = later(until, throttled.until)
			if deadline, ok := ctx.Deadline(); ok && !throttled.until.Before(deadline) {
				g.mu.Unlock()
				return nil, throttled.err
			}
		}
		slot := !background || g.background < 2
		if !until.After(now) && slot && ctx.Err() == nil {
			g.last, g.next = now, now.Add(interval)
			if background {
				g.background++
				g.mu.Unlock()
				return g.release, nil
			}
			g.mu.Unlock()
			return func() {}, nil
		}
		if g.changed == nil {
			g.changed = make(chan struct{})
		}
		changed := g.changed
		g.mu.Unlock()

		if !slot && !until.After(now) {
			select {
			case <-ctx.Done():
			case <-changed:
			}
			continue
		}
		timer := time.NewTimer(max(0, time.Until(until)))
		select {
		case <-ctx.Done():
		case <-changed:
		case <-timer.C:
		}
		timer.Stop()
	}
}

func (g *gate) videoLimit() delayNotice {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.limit(videoListRequest, time.Now())
}

func (g *gate) limit(scope requestScope, now time.Time) delayNotice {
	if scope == videoListRequest && g.listUntil.After(later(now, g.minuteUntil)) {
		return delayNotice{&Error{Code: "LIST_RATE_LIMIT", Status: 403, RetryAt: g.listRetry}, g.listUntil}
	}
	if scope != transportOnly && g.minuteUntil.After(now) {
		err := &Error{Code: "LIST_RATE_LIMIT", Status: 403, RetryAt: g.minuteRetry, RateLimitScope: accountMinuteScope}
		return delayNotice{err, g.minuteUntil}
	}
	return delayNotice{}
}

func (g *gate) notify() {
	if g.changed != nil {
		close(g.changed)
		g.changed = nil
	}
}

func (g *gate) release() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.background--
	g.notify()
}

func (g *gate) deferUntil(scope requestScope, when, retry time.Time) {
	g.mu.Lock()
	if target := g.forward; target != nil {
		g.mu.Unlock()
		target.deferUntil(scope, when, retry)
		return
	}
	defer g.mu.Unlock()
	switch scope {
	case transportOnly:
		g.blocked = later(g.blocked, when)
	case accountRequest:
		if when.After(g.minuteUntil) {
			g.minuteUntil, g.minuteRetry = when, retry
		}
	case videoListRequest:
		if when.After(g.listUntil) {
			g.listUntil, g.listRetry = when, retry
		}
	}
	g.notify()
}

func (g *gate) join(earlier *gate) {
	if g == earlier {
		return
	}
	earlier.mu.Lock()
	last, next, blocked := earlier.last, earlier.next, earlier.blocked
	earlier.mu.Unlock()

	g.mu.Lock()
	defer g.mu.Unlock()
	g.last = later(g.last, last)
	g.next = later(g.next, next)
	g.blocked = later(g.blocked, blocked)
}

func (g *gate) forwardTo(target *gate) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.forward = target
	g.notify()
}

type accountState struct {
	gate gate
}

var gates = struct {
	sync.Mutex
	bootstrap map[string]*gate
	accounts  map[[3]string]*accountState
}{bootstrap: make(map[string]*gate), accounts: make(map[[3]string]*accountState)}

func bootstrapGate(key string) *gate {
	gates.Lock()
	defer gates.Unlock()
	g := gates.bootstrap[key]
	if g == nil {
		g = &gate{}
		gates.bootstrap[key] = g
	}
	return g
}

func verifiedAccount(origin string, identity Identity) *accountState {
	gates.Lock()
	defer gates.Unlock()
	key := [3]string{origin, identity.EnvironmentID, identity.AccountID}
	state := gates.accounts[key]
	if state == nil {
		state = &accountState{}
		gates.accounts[key] = state
	}
	return state
}

func later(a, b time.Time) time.Time {
	if b.After(a) {
		return b
	}
	return a
}

func wait(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(max(0, delay))
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return ctx.Err()
	}
}

// A single cancelled waiter does not cancel the operation for other callers.
type flightGroup[K comparable, T any] struct {
	mu    sync.Mutex
	calls map[K]*flight[T]
}

type flight[T any] struct {
	waiters int
	done    chan struct{}
	cancel  context.CancelFunc
	value   T
	err     error
	pending delayNotice
	updated chan struct{}
}

type delayNotice struct {
	err   error
	until time.Time
}

func (g *flightGroup[K, T]) do(ctx, lifetime context.Context, timeout time.Duration, key K, run func(context.Context, func(delayNotice)) (T, error)) (T, error) {
	var zero T
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	g.mu.Lock()
	if g.calls == nil {
		g.calls = make(map[K]*flight[T])
	}
	call := g.calls[key]
	if call == nil {
		work, cancel := context.WithTimeout(lifetime, timeout)
		call = &flight[T]{done: make(chan struct{}), cancel: cancel, updated: make(chan struct{})}
		g.calls[key] = call
		go func() {
			defer cancel()
			call.value, call.err = run(work, func(pending delayNotice) {
				g.mu.Lock()
				call.pending = pending
				close(call.updated)
				call.updated = make(chan struct{})
				g.mu.Unlock()
			})
			g.mu.Lock()
			if g.calls[key] == call {
				delete(g.calls, key)
			}
			close(call.done)
			g.mu.Unlock()
		}()
	}
	call.waiters++
	g.mu.Unlock()

	deadline, hasDeadline := ctx.Deadline()
	for {
		g.mu.Lock()
		pending, updated := call.pending, call.updated
		g.mu.Unlock()
		if ctx.Err() == nil && pending.err != nil && hasDeadline && !pending.until.Before(deadline) {
			g.leave(key, call)
			return zero, pending.err
		}
		select {
		case <-call.done:
			if ctx.Err() == nil {
				return call.value, call.err
			}
		case <-ctx.Done():
		case <-updated:
			continue
		}
		g.leave(key, call)
		if pending.err != nil && errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return zero, pending.err
		}
		return zero, ctx.Err()
	}
}

func (g *flightGroup[K, T]) leave(key K, call *flight[T]) {
	g.mu.Lock()
	defer g.mu.Unlock()
	call.waiters--
	if call.waiters == 0 && g.calls[key] == call {
		delete(g.calls, key)
		call.cancel()
	}
}
