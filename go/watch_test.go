package utunoti

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func TestWatchReplaysFailedHandlerAndRebuildsExpiredCursor(t *testing.T) {
	t.Run("legacy", func(t *testing.T) {
		watchReplaysFailedHandlerAndRebuildsExpiredCursor(t, nil)
	})
	t.Run("named without selection", func(t *testing.T) {
		watchReplaysFailedHandlerAndRebuildsExpiredCursor(t, &WatchOptions{ConsumerID: "fixture"})
	})
}

func watchReplaysFailedHandlerAndRebuildsExpiredCursor(t *testing.T, options *WatchOptions) {
	watch := func(c *Client, ctx context.Context, handler func(context.Context, Event) error) error {
		if options == nil {
			return c.Watch(ctx, handler)
		}
		return c.WatchWithOptions(ctx, *options, handler)
	}
	now := time.Now().UTC()
	var sessions, snapshots, secondFetches, subscriptionCalls atomic.Int32
	var retryUnix atomic.Int64
	serverErrors := make(chan error, 8)
	acknowledged := make(chan struct{})
	upgrader := websocket.Upgrader{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/me":
			testIdentity(w, r)
		case "/v1/subscriptions":
			subscriptionCalls.Add(1)
			jsonResponse(w, 200, map[string]any{"items": []Subscription{
				{Channel{testChannel, "fixture"}, now}, {Channel{otherChannel, "another"}, now},
			}})
		case "/v1/channels/" + testChannel + "/videos":
			snapshots.Add(1)
			w.Header().Set("UtuNoti-Data-Expires-At", now.Add(time.Hour).Format(time.RFC3339))
			jsonResponse(w, 200, VideoList{testChannel, []Video{}})
		case "/v1/channels/" + otherChannel + "/videos":
			if secondFetches.Add(1) == 1 {
				retry := time.Now().Add(300 * time.Millisecond).UTC()
				retryUnix.Store(retry.UnixNano())
				jsonResponse(w, 403, map[string]any{
					"code": "LIST_RATE_LIMIT", "rate_limit_scope": "account_minute", "retry_at": retry,
				})
				return
			}
			if time.Now().UnixNano() < retryUnix.Load() {
				serverErrors <- errors.New("snapshot retried before retry_at")
			}
			w.Header().Set("UtuNoti-Data-Expires-At", now.Add(time.Hour).Format(time.RFC3339))
			jsonResponse(w, 200, VideoList{otherChannel, []Video{}})
		case "/v1/ws":
			ws, err := upgrader.Upgrade(w, r, nil)
			if err != nil {
				serverErrors <- err
				return
			}
			defer ws.Close()
			session := sessions.Add(1)
			report := func(err error) bool {
				if err != nil {
					serverErrors <- err
					return false
				}
				return true
			}
			read := func(kind, cursor string) error {
				var frame wireMessage
				if err := ws.ReadJSON(&frame); err != nil {
					return err
				}
				actual := ""
				if frame.Cursor != nil {
					actual = *frame.Cursor
				}
				if kind != frame.Type || actual != cursor {
					return fmt.Errorf("session %d got %s %s, want %s %s", session, frame.Type, actual, kind, cursor)
				}
				return nil
			}
			event := Event{EventID: "publish-1", Type: VideoPublished, ChannelID: testChannel, ObservedAt: now,
				VideoID: "example", PublishedAt: &now}
			switch session {
			case 1:
				if !report(read("resume", "")) ||
					!report(ws.WriteJSON(wireMessage{Type: "ready", Cursor: optionalCursor("old-anchor")})) ||
					!report(ws.WriteJSON(wireMessage{Type: "event", Cursor: optionalCursor("failed-event"), Event: &event})) {
					return
				}
				if err := read("ack", "failed-event"); err == nil {
					serverErrors <- errors.New("handler failure was ACKed")
				}
			case 2:
				if report(read("resume", "old-anchor")) {
					report(ws.WriteJSON(wireMessage{Type: "resume_unavailable"}))
				}
			case 3:
				notice := Event{EventID: "notice-1", Type: ChannelListChanged, ChannelID: testChannel,
					ObservedAt: now, ListVersion: "version-2"}
				if !report(read("resume", "")) ||
					!report(ws.WriteJSON(wireMessage{Type: "ready", Cursor: optionalCursor("new-anchor")})) ||
					!report(ws.WriteJSON(wireMessage{Type: "event", Cursor: optionalCursor("success-1"), Event: &event})) ||
					!report(ws.WriteJSON(wireMessage{Type: "event", Cursor: optionalCursor("duplicate-1"), Event: &event})) ||
					!report(ws.WriteJSON(wireMessage{Type: "event", Cursor: optionalCursor("notice-1"), Event: &notice})) ||
					!report(read("ack", "success-1")) ||
					!report(read("ack", "duplicate-1")) ||
					!report(read("ack", "notice-1")) {
					return
				}
				close(acknowledged)
				_, _, _ = ws.ReadMessage()
			default:
				serverErrors <- errors.New("unexpected additional WebSocket handshake")
			}
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	dir := t.TempDir()
	first := testClient(t, srv.URL, "original-key", dir, 100)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := watch(first, ctx, func(context.Context, Event) error { return errors.New("failed work") })
	var issue *Error
	if !errors.As(err, &issue) || issue.Code != "HANDLER_ERROR" {
		t.Fatalf("failed callback result: %v", err)
	}
	second := testClient(t, srv.URL, "rotated-key", dir, 100)
	second.jitter = func(time.Duration) time.Duration { return 0 }
	tracked, stop := context.WithCancel(ctx)
	defer stop()
	result := make(chan error, 1)
	var calls atomic.Int32
	go func() {
		result <- watch(second, tracked, func(_ context.Context, event Event) error {
			if event.EventID != "publish-1" || snapshots.Load() != 1 || secondFetches.Load() != 2 {
				t.Errorf("unexpected callback before refetch: %+v, fetches %d", event, snapshots.Load())
			}
			calls.Add(1)
			return nil
		})
	}()
	select {
	case <-acknowledged:
	case err := <-serverErrors:
		t.Fatal(err)
	case err := <-result:
		t.Fatalf("watch stopped before ACK: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	stop()
	if err := <-result; !errors.Is(err, context.Canceled) || calls.Load() != 1 {
		t.Fatalf("watch result = %v, callbacks = %d", err, calls.Load())
	}
	if subscriptionCalls.Load() != 1 || secondFetches.Load() != 2 || sessions.Load() != 3 {
		t.Fatalf("subscriptions = %d, second snapshots = %d, sessions = %d", subscriptionCalls.Load(), secondFetches.Load(), sessions.Load())
	}
	if _, err := second.GetVideos(ctx, testChannel); err != nil || snapshots.Load() != 2 {
		t.Fatalf("invalidated list query error = %v, fetches = %d", err, snapshots.Load())
	}
}

func TestWatchResumesAndAcksDuringRESTCooldown(t *testing.T) {
	now := time.Now().UTC()
	retry := now.Add(55 * time.Second)
	var sessions atomic.Int32
	serverDone := make(chan error, 3)
	upgrader := websocket.Upgrader{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/me":
			testIdentity(w, r)
		case "/v1/usage":
			jsonResponse(w, 403, map[string]any{
				"code": "LIST_RATE_LIMIT", "rate_limit_scope": "account_minute", "retry_at": retry,
			})
		case "/v1/ws":
			ws, err := upgrader.Upgrade(w, r, nil)
			if err != nil {
				serverDone <- err
				return
			}
			defer ws.Close()
			attempt := sessions.Add(1)
			read := func(kind, cursor string) error {
				var frame wireMessage
				if err := ws.ReadJSON(&frame); err != nil {
					return err
				}
				actual := ""
				if frame.Cursor != nil {
					actual = *frame.Cursor
				}
				if kind != frame.Type || cursor != actual {
					return fmt.Errorf("session %d got %s %q; want %s %q", attempt, frame.Type, actual, kind, cursor)
				}
				return nil
			}
			writeEvent := func(cursor, id string) error {
				return ws.WriteJSON(wireMessage{Type: "event", Cursor: optionalCursor(cursor), Event: &Event{
					EventID: id, Type: VideoPublished, ChannelID: testChannel, ObservedAt: now,
					VideoID: "example", PublishedAt: &now,
				}})
			}
			cursor, origin := "", "start"
			if attempt == 2 {
				cursor, origin = "one", "one"
			}
			err = read("resume", cursor)
			if err == nil {
				err = ws.WriteJSON(wireMessage{Type: "ready", Cursor: optionalCursor(origin)})
			}
			if err == nil {
				err = writeEvent("one", "publish-one")
			}
			if err == nil {
				err = read("ack", "one")
			}
			if err == nil && attempt == 2 {
				err = writeEvent("two", "publish-two")
				if err == nil {
					err = read("ack", "two")
				}
			}
			serverDone <- err
			if attempt == 2 {
				_, _, _ = ws.ReadMessage()
			}
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	client := testClient(t, srv.URL, "first-test-key", t.TempDir(), 100)
	client.jitter = func(time.Duration) time.Duration { return 0 }
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := client.GetAccountQuota(ctx)
	var limited *Error
	if !errors.As(err, &limited) || limited.RateLimitScope != "account_minute" {
		t.Fatalf("quota response = %v", err)
	}
	finished := make(chan error, 1)
	var seen []string
	go func() {
		finished <- client.Watch(ctx, func(_ context.Context, event Event) error {
			seen = append(seen, event.EventID)
			return nil
		})
	}()
	for range 2 {
		select {
		case err := <-serverDone:
			if err != nil {
				cancel()
				t.Fatal(err)
			}
		case err := <-finished:
			t.Fatalf("watch stopped before ACK: %v", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	cancel()
	if err := <-finished; !errors.Is(err, context.Canceled) {
		t.Fatalf("watch result = %v", err)
	}
	if len(seen) != 2 || seen[0] != "publish-one" || seen[1] != "publish-two" || !time.Now().Before(retry) {
		t.Fatalf("callbacks = %v, retry at %v", seen, retry)
	}
}
