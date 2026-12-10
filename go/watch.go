package utunoti

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
)

const (
	watchIdle  = 45 * time.Second
	queueCount = 1000
	queueBytes = 4 << 20
)

type wireMessage struct {
	Type     string  `json:"type"`
	Cursor   *string `json:"cursor"`
	Event    *Event  `json:"event,omitempty"`
	Sequence string  `json:"sequence,omitempty"`
}

type reconnect struct {
	retry time.Time
}

func (reconnect) Error() string { return "utunoti: notification connection interrupted" }

// Watch consumes hosted notifications in order until ctx is cancelled or an
// unrecoverable error occurs. A handler must finish successfully before its
// event is saved and ACKed. Handlers should honor ctx and be idempotent by EventID.
func (c *Client) Watch(ctx context.Context, handler func(context.Context, Event) error) error {
	return c.WatchWithOptions(ctx, WatchOptions{}, handler)
}

// WatchWithOptions selects which video events reach the callback. It continues
// to save and ACK skipped events and invalidate cached lists on list changes.
func (c *Client) WatchWithOptions(ctx context.Context, options WatchOptions, handler func(context.Context, Event) error) error {
	id := consumerID(options.ConsumerID)
	if handler == nil || !consumerPattern.MatchString(id) || !validEventTypes(options.EventTypes) {
		return sdkError("INVALID_ARGUMENT")
	}
	ctx, done := c.operation(ctx, false)
	defer done()
	auth, err := c.verified(ctx)
	if err != nil {
		return err
	}
	lock, err := c.store.lockStream(auth.identity)
	if err != nil {
		return err
	}
	defer lock.Close()

	tracked, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(auth.lifetime, cancel)
	defer func() { stop(); cancel() }()

	streamID := auth.identity
	if options.ConsumerID != "" || options.EventTypes != nil {
		// Keep the stream-wide lock and isolate the consumer's local cursor.
		streamID.NotificationStreamID = "\x00consumer:" + digest(streamID.NotificationStreamID, id)
	}
	var selection *eventSelection
	if options.EventTypes != nil {
		configured, err := c.registerEventConsumer(tracked, id, options.EventTypes)
		if err != nil {
			return err
		}
		selection = &configured
		state, err := c.store.readStream(tracked, streamID, c.clock())
		if err != nil {
			return err
		}
		if state.Cursor == "" && !state.Rebuilding {
			if err := c.store.saveStream(tracked, streamID, c.clock(), selection.resumeCursor, false, ""); err != nil {
				return err
			}
		}
	}
	var progress rebuildProgress
	for attempt := 0; ; attempt++ {
		if err := context.Cause(auth.lifetime); err != nil {
			return err
		}
		if err := tracked.Err(); err != nil {
			return err
		}
		started := time.Now()
		ws, err := c.connect(tracked, &auth.account.gate)
		if err == nil {
			immediate := false
			immediate, err = c.connected(tracked, streamID, ws, selection, handler, &progress)
			_ = ws.Close()
			if immediate {
				attempt = 0
				continue
			}
		}
		if tracked.Err() != nil {
			if err := context.Cause(auth.lifetime); err != nil {
				return err
			}
			return tracked.Err()
		}
		var interruption reconnect
		var problem *Error
		var retry time.Time
		switch {
		case errors.As(err, &interruption):
			retry = interruption.retry
		case errors.As(err, &problem):
			if problem.Status == 401 {
				return c.reject(auth, problem)
			}
			if !canRetry(problem) && problem.Code != "WS_CONNECTION_LIMIT" &&
				problem.Code != "LIST_RATE_LIMIT" && problem.Status != 429 {
				return problem
			}
			retry = problem.RetryAt
		case errors.Is(err, context.DeadlineExceeded):
		default:
			return err
		}
		if time.Since(started) >= watchIdle {
			attempt = 0
		}
		delay := 500*time.Millisecond + c.backoff(attempt)
		if !retry.IsZero() {
			delay = retry.Sub(c.clock())
		}
		if err := wait(tracked, delay); err != nil {
			if cause := context.Cause(auth.lifetime); cause != nil {
				return cause
			}
			return err
		}
	}
}

func (c *Client) connect(ctx context.Context, gate *gate) (*websocket.Conn, error) {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	if _, err := gate.wait(ctx, c.interval, transportOnly, false); err != nil {
		return nil, err
	}
	target := c.base
	target.Path = "/v1/ws"
	if target.Scheme == "https" {
		target.Scheme = "wss"
	} else {
		target.Scheme = "ws"
	}
	dialer := c.ws
	stop := func() bool { return false }
	dialer.NetDialContext = func(dial context.Context, network, address string) (net.Conn, error) {
		conn, err := c.ws.NetDialContext(dial, network, address)
		if err == nil {
			stop = context.AfterFunc(ctx, func() { _ = conn.Close() })
		}
		return conn, err
	}
	ws, resp, err := dialer.DialContext(ctx, target.String(), c.headers())
	stop()
	if err == nil {
		if ctx.Err() != nil {
			_ = ws.Close()
			return nil, ctx.Err()
		}
		return ws, nil
	}
	if resp == nil {
		return nil, networkError(ctx, err)
	}
	defer resp.Body.Close()
	if isRedirect(resp.StatusCode) {
		return nil, &Error{Code: "REDIRECT_BLOCKED", Status: resp.StatusCode}
	}
	body, _ := io.ReadAll(io.LimitReader(resp.Body, maxBody))
	return nil, c.problem(response{status: resp.StatusCode, headers: resp.Header, body: body})
}

func (c *Client) connected(ctx context.Context, id Identity, ws *websocket.Conn, selection *eventSelection, handler func(context.Context, Event) error, progress *rebuildProgress) (bool, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(ctx, func() { _ = ws.Close() })
	defer stop()
	ws.SetReadLimit(queueBytes)
	ws.SetPingHandler(func(payload string) error {
		if err := ws.SetReadDeadline(time.Now().Add(watchIdle)); err != nil {
			return err
		}
		return ws.WriteControl(websocket.PongMessage, []byte(payload), time.Now().Add(5*time.Second))
	})
	state, err := c.store.readStream(ctx, id, c.clock())
	if err != nil {
		return false, err
	}
	cursor := state.Cursor
	if state.Rebuilding {
		cursor = state.Anchor
	}
	if err := writeFrame(ws, wireMessage{Type: "resume", Cursor: optionalCursor(cursor)}); err != nil {
		return false, err
	}
	startup, end := context.WithTimeout(ctx, 10*time.Second)
	abort := context.AfterFunc(startup, func() { _ = ws.Close() })
	initial, _, err := c.readFrame(startup, ws)
	abort()
	end()
	if err != nil {
		return false, err
	}
	if initial.Type == "resume_unavailable" {
		*progress = rebuildProgress{}
		err := c.store.saveStream(ctx, id, c.clock(), "", true, "")
		return err == nil && cursor != "", err
	}
	if initial.Type != "ready" || initial.Cursor == nil || *initial.Cursor == "" ||
		cursor != "" && *initial.Cursor != cursor {
		return false, protocol(0)
	}
	anchor := *initial.Cursor
	if state.Rebuilding {
		err = c.store.saveStream(ctx, id, c.clock(), "", true, anchor)
	} else {
		err = c.store.saveStream(ctx, id, c.clock(), anchor, false, "")
	}
	if err != nil {
		return false, err
	}

	queued := make(chan queuedEvent, queueCount)
	readResult := make(chan error, 1)
	var bytes atomic.Int64
	go func() {
		err := c.readEvents(ctx, ws, queued, &bytes)
		readResult <- err
		cancel()
	}()
	// Ensure the single reader has exited before the stream lock can be reused.
	defer func() { cancel(); _ = ws.Close(); <-readResult }()
	if state.Rebuilding {
		if err := c.rebuild(ctx, anchor, progress); err != nil {
			return false, c.readFailure(ctx, readResult, err)
		}
		if err := c.store.saveStream(ctx, id, c.clock(), anchor, false, ""); err != nil {
			return false, c.readFailure(ctx, readResult, err)
		}
		*progress = rebuildProgress{}
	}
	for {
		select {
		case <-ctx.Done():
			return false, c.readFailure(ctx, readResult, ctx.Err())
		case entry := <-queued:
			bytes.Add(-int64(entry.size))
			if err := c.consume(ctx, id, ws, entry.wire, selection, handler); err != nil {
				return false, c.readFailure(ctx, readResult, err)
			}
		}
	}
}

type queuedEvent struct {
	wire wireMessage
	size int
}

func (c *Client) readFailure(ctx context.Context, finished chan error, err error) error {
	if ctx.Err() == nil {
		return err
	}
	select {
	case failure := <-finished:
		finished <- failure
		return failure
	default:
		return err
	}
}

func optionalCursor(cursor string) *string {
	if cursor == "" {
		return nil
	}
	return &cursor
}

func writeFrame(ws *websocket.Conn, message wireMessage) error {
	if ws.SetWriteDeadline(time.Now().Add(5*time.Second)) != nil || ws.WriteJSON(message) != nil {
		return reconnect{}
	}
	return nil
}

func (c *Client) readFrame(ctx context.Context, ws *websocket.Conn) (wireMessage, int, error) {
	if ws.SetReadDeadline(time.Now().Add(watchIdle)) != nil {
		return wireMessage{}, 0, reconnect{}
	}
	kind, payload, err := ws.ReadMessage()
	if err != nil {
		if ctx.Err() != nil {
			return wireMessage{}, 0, ctx.Err()
		}
		var closed *websocket.CloseError
		if errors.As(err, &closed) {
			switch closed.Code {
			case websocket.ClosePolicyViolation:
				if closed.Text == "API key is no longer authorized" {
					return wireMessage{}, 0, &Error{Code: "INVALID_API_KEY", Status: 401}
				}
				return wireMessage{}, 0, protocol(0)
			case websocket.CloseProtocolError, websocket.CloseUnsupportedData, websocket.CloseInvalidFramePayloadData:
				return wireMessage{}, 0, protocol(0)
			}
		}
		return wireMessage{}, 0, reconnect{}
	}
	var message wireMessage
	if kind != websocket.TextMessage || !c.cleanJSON(payload) || json.Unmarshal(payload, &message) != nil {
		return wireMessage{}, 0, protocol(0)
	}
	return message, len(payload), nil
}

func (c *Client) readEvents(ctx context.Context, ws *websocket.Conn, queued chan<- queuedEvent, bytes *atomic.Int64) error {
	for {
		wire, size, err := c.readFrame(ctx, ws)
		if err != nil {
			return err
		}
		if wire.Type != "event" || wire.Cursor == nil || *wire.Cursor == "" || wire.Event == nil || !wire.Event.valid() {
			return protocol(0)
		}
		if bytes.Add(int64(size)) > queueBytes {
			return reconnect{}
		}
		select {
		case queued <- queuedEvent{wire, size}:
		default:
			return reconnect{}
		}
	}
}

func (c *Client) consume(ctx context.Context, id Identity, ws *websocket.Conn, frame wireMessage, selection *eventSelection, handler func(context.Context, Event) error) error {
	event := *frame.Event
	state, err := c.store.readStream(ctx, id, c.clock())
	if err != nil {
		return err
	}
	_, duplicate := state.Seen[event.EventID]
	deliver := event.Type != ChannelListChanged
	if selection != nil {
		sequence, err := strconv.ParseUint(frame.Sequence, 10, 64)
		if err != nil || sequence == 0 {
			return protocol(0)
		}
		boundary, enabled := selection.enabledAfter[event.Type]
		deliver = enabled && sequence > boundary
	}
	if !duplicate && deliver {
		if err := handler(ctx, event); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return sdkError("HANDLER_ERROR")
		}
	}
	if err := c.store.completeEvent(ctx, id, c.clock(), *frame.Cursor, event, duplicate); err != nil {
		return err
	}
	return writeFrame(ws, wireMessage{Type: "ack", Cursor: frame.Cursor})
}

type rebuildProgress struct {
	anchor        string
	subscriptions []Subscription
	next          int
}

func retryMinute[T any](ctx context.Context, clock func() time.Time, fetch func() (T, error)) (T, error) {
	for {
		result, err := fetch()
		var limit *Error
		if !errors.As(err, &limit) || limit.RateLimitScope != accountMinuteScope || limit.RetryAt.IsZero() {
			return result, err
		}
		if err := wait(ctx, limit.RetryAt.Sub(clock())); err != nil {
			return result, err
		}
	}
}

func (c *Client) rebuild(ctx context.Context, anchor string, progress *rebuildProgress) error {
	if progress.anchor != anchor {
		*progress = rebuildProgress{anchor: anchor}
		if err := wait(ctx, c.jitter(5*time.Second)); err != nil {
			return err
		}
	}
	if progress.subscriptions == nil {
		subscriptions, err := retryMinute(ctx, c.clock, func() ([]Subscription, error) {
			return c.ListSubscriptions(ctx)
		})
		if err != nil {
			return err
		}
		progress.subscriptions = subscriptions
	}
	for progress.next < len(progress.subscriptions) {
		item := progress.subscriptions[progress.next]
		_, err := retryMinute(ctx, c.clock, func() (VideoList, error) {
			return c.getVideos(ctx, item.ChannelID, true)
		})
		if err != nil {
			var pending *RefreshPending
			if errors.As(err, &pending) {
				return reconnect{retry: pending.RetryAt}
			}
			return err
		}
		progress.next++
	}
	return nil
}
