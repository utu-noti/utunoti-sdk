package utunoti

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func TestFilteredWatchKeepsCursorAndUsesServerActivationSequence(t *testing.T) {
	now := time.Now().UTC()
	var settings, connections, snapshots atomic.Int32
	completed := make(chan struct{})
	upgrader := websocket.Upgrader{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/me":
			testIdentity(w, r)
		case "/v1/channels/" + testChannel + "/videos":
			snapshots.Add(1)
			w.Header().Set("UtuNoti-Data-Expires-At", now.Add(time.Hour).Format(time.RFC3339))
			jsonResponse(w, 200, VideoList{testChannel, []Video{}})
		case "/v1/events/consumer":
			var request struct {
				ConsumerID string   `json:"consumer_id"`
				EventTypes []string `json:"event_types"`
			}
			call := settings.Add(1)
			expected := []string{VideoPublished}
			boundaries := map[string]string{VideoPublished: "9007199254740992"}
			if call == 2 {
				expected = append(expected, VideoUpdated)
				boundaries[VideoUpdated] = "9007199254740996"
			}
			if r.Method != http.MethodPut || json.NewDecoder(r.Body).Decode(&request) != nil ||
				request.ConsumerID != "fixture" || !reflect.DeepEqual(request.EventTypes, expected) {
				t.Errorf("unexpected consumer selection: %+v", request)
			}
			jsonResponse(w, 200, map[string]any{
				"consumer_id": "fixture", "resume_cursor": "initial", "enabled_after": boundaries,
			})
		case "/v1/ws":
			socket, err := upgrader.Upgrade(w, r, nil)
			if err != nil {
				t.Error(err)
				return
			}
			defer socket.Close()
			_ = socket.SetReadDeadline(time.Now().Add(4 * time.Second))
			send := func(frame wireMessage) bool {
				if err := socket.WriteJSON(frame); err != nil {
					t.Error(err)
					return false
				}
				return true
			}
			expect := func(kind, cursor string) bool {
				var frame wireMessage
				if err := socket.ReadJSON(&frame); err != nil {
					t.Error(err)
					return false
				}
				if frame.Type != kind || frame.Cursor == nil || *frame.Cursor != cursor {
					t.Errorf("want %s %s, got %+v", kind, cursor, frame)
					return false
				}
				return true
			}
			deliver := func(id, kind, seq string) bool {
				event := Event{EventID: id, Type: kind, ChannelID: testChannel,
					ObservedAt: now, VideoID: "fixture-video", PublishedAt: &now, ListVersion: "changed"}
				return send(wireMessage{Type: "event", Cursor: optionalCursor(id), Event: &event, Sequence: seq})
			}
			switch connections.Add(1) {
			case 1:
				if !expect("resume", "initial") ||
					!send(wireMessage{Type: "ready", Cursor: optionalCursor("initial")}) ||
					!deliver("skip-update", VideoUpdated, "9007199254740993") || !expect("ack", "skip-update") ||
					!deliver("list-hint", ChannelListChanged, "9007199254740994") || !expect("ack", "list-hint") ||
					!deliver("published", VideoPublished, "9007199254740995") {
					return
				}
				if _, _, err := socket.ReadMessage(); err == nil {
					t.Error("failed callback was acknowledged")
				}
			case 2:
				if !expect("resume", "list-hint") ||
					!send(wireMessage{Type: "ready", Cursor: optionalCursor("list-hint")}) ||
					!deliver("published", VideoPublished, "9007199254740995") || !expect("ack", "published") ||
					!deliver("activation-boundary", VideoUpdated, "9007199254740996") || !expect("ack", "activation-boundary") ||
					!deliver("updated", VideoUpdated, "9007199254740997") || !expect("ack", "updated") {
					return
				}
				close(completed)
				_, _, _ = socket.ReadMessage()
			default:
				t.Error("unexpected reconnection")
			}
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	cache := t.TempDir()
	client := testClient(t, server.URL, "original-key", cache, 100)
	if _, err := client.GetVideos(ctx, testChannel); err != nil {
		t.Fatal(err)
	}
	err := client.WatchWithOptions(ctx, WatchOptions{ConsumerID: "fixture", EventTypes: []string{VideoPublished}}, func(_ context.Context, event Event) error {
		if event.EventID != "published" {
			t.Errorf("unexpected callback: %s", event.EventID)
		}
		return errors.New("fixture callback failure")
	})
	var issue *Error
	if !errors.As(err, &issue) || issue.Code != "HANDLER_ERROR" {
		t.Fatalf("failed callback result: %v", err)
	}

	restarted := testClient(t, server.URL, "rotated-key", cache, 100)
	nextCtx, stop := context.WithCancel(ctx)
	defer stop()
	result := make(chan error, 1)
	var handled []string
	go func() {
		result <- restarted.WatchWithOptions(nextCtx, WatchOptions{ConsumerID: "fixture", EventTypes: []string{VideoPublished, VideoUpdated}}, func(_ context.Context, event Event) error {
			handled = append(handled, event.EventID)
			return nil
		})
	}()
	select {
	case <-completed:
	case err := <-result:
		t.Fatalf("watch stopped before expected ACK: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	stop()
	if err := <-result; !errors.Is(err, context.Canceled) || !reflect.DeepEqual(handled, []string{"published", "updated"}) {
		t.Fatalf("result = %v, handled = %v", err, handled)
	}
	if _, err := restarted.GetVideos(ctx, testChannel); err != nil || snapshots.Load() != 2 {
		t.Fatalf("expected revalidation after list hint: %v, %d snapshots", err, snapshots.Load())
	}
}

func TestPullEventsAndAckKeepRecoveryScope(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	var mu sync.Mutex
	var confirmed bool
	var acknowledgements int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/me" {
			testIdentity(w, r)
			return
		}
		var input struct {
			ConsumerID string   `json:"consumer_id"`
			EventTypes []string `json:"event_types"`
			Cursor     string   `json:"cursor"`
			Limit      int      `json:"limit"`
		}
		if r.Method != http.MethodPost || json.NewDecoder(r.Body).Decode(&input) != nil {
			t.Error("invalid recovery request")
			http.Error(w, "invalid recovery request", 400)
			return
		}
		mu.Lock()
		defer mu.Unlock()
		switch r.URL.Path {
		case "/v1/events/pull":
			if input.ConsumerID != "fixture" || input.Limit != 1 {
				t.Errorf("unexpected page query: %+v", input)
			}
			id, kind, cursor, more := "first", VideoUpdated, "signed-first", true
			if input.Cursor == "signed-first" || confirmed {
				id, cursor, more = "second", "signed-second", false
			} else if !reflect.DeepEqual(input.EventTypes, []string{VideoUpdated}) {
				t.Errorf("unexpected event types: %v", input.EventTypes)
			}
			jsonResponse(w, 200, EventPage{
				Events:     []Event{{EventID: id, Type: kind, ChannelID: testChannel, ObservedAt: now, VideoID: "fixture-video", PublishedAt: &now}},
				NextCursor: &cursor, HasMore: more, Gap: &EventRecoveryGap{"history_unavailable", now.Add(-7 * 24 * time.Hour)},
			})
		case "/v1/events/ack":
			if input.ConsumerID != "fixture" || r.Header.Get("Authorization") != "Bearer original-key" || input.Cursor != "signed-first" {
				jsonResponse(w, 403, map[string]string{"code": "CURSOR_NOT_AUTHORIZED"})
				return
			}
			confirmed = true
			acknowledgements++
			jsonResponse(w, 200, map[string]bool{"confirmed": true})
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	client := testClient(t, server.URL, "original-key", t.TempDir(), 100)
	options := PullEventsOptions{ConsumerID: "fixture", EventTypes: []string{VideoUpdated}, Limit: 1}
	first, err := client.PullEvents(ctx, options)
	if err != nil || !first.HasMore || first.Gap == nil || first.Gap.Reason != "history_unavailable" || first.Events[0].EventID != "first" {
		t.Fatalf("first page = %+v, %v", first, err)
	}
	next, err := client.PullEvents(ctx, PullEventsOptions{ConsumerID: "fixture", Cursor: *first.NextCursor, Limit: 1})
	if err != nil || next.HasMore || next.Events[0].EventID != "second" || next.NextCursor == nil {
		t.Fatalf("second page = %+v, %v", next, err)
	}
	restarted := testClient(t, server.URL, "original-key", t.TempDir(), 100)
	repeated, err := restarted.PullEvents(ctx, options)
	if err != nil || repeated.Events[0].EventID != "first" {
		t.Fatalf("unconfirmed page after restart = %+v, %v", repeated, err)
	}
	other := testClient(t, server.URL, "other-test-key", t.TempDir(), 100)
	for _, scope := range []struct {
		client *Client
		name   string
	}{{other, "fixture"}, {client, "other"}} {
		var issue *Error
		if err := scope.client.AckEvents(ctx, scope.name, *first.NextCursor); !errors.As(err, &issue) || issue.Status != 403 {
			t.Fatalf("ack outside scope: %v", err)
		}
	}
	for range 2 {
		if err := restarted.AckEvents(ctx, "fixture", *first.NextCursor); err != nil {
			t.Fatal(err)
		}
	}
	after, err := restarted.PullEvents(ctx, options)
	mu.Lock()
	requests := acknowledgements
	mu.Unlock()
	if err != nil || after.Events[0].EventID != "second" || requests != 2 {
		t.Fatalf("confirmed page = %+v, %v, ack requests = %d", after, err, requests)
	}
}

// TestRecoveryFixtureCLI is invoked by the real Core acceptance harness.
func TestRecoveryFixtureCLI(t *testing.T) {
	action := os.Getenv("UTUNOTI_EVENT_ACTION")
	if action == "" {
		t.Skip("requires the local Core recovery harness")
	}
	client, err := New(Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	id := os.Getenv("UTUNOTI_EVENT_CONSUMER")
	cursor := os.Getenv("UTUNOTI_EVENT_CURSOR")
	var output any
	switch action {
	case "pull":
		options := PullEventsOptions{ConsumerID: id, Cursor: cursor}
		if limit := os.Getenv("UTUNOTI_EVENT_LIMIT"); limit != "" {
			options.Limit, err = strconv.Atoi(limit)
			if err != nil {
				t.Fatal(err)
			}
		}
		if types, exists := os.LookupEnv("UTUNOTI_EVENT_TYPES"); exists {
			options.EventTypes = []string{}
			if types != "" {
				options.EventTypes = strings.Split(types, ",")
			}
		}
		var page EventPage
		page, err = client.PullEvents(ctx, options)
		ids := make([]string, 0, len(page.Events))
		for _, event := range page.Events {
			ids = append(ids, event.EventID)
		}
		output = map[string]any{"event_ids": ids, "next_cursor": page.NextCursor, "has_more": page.HasMore, "gap": page.Gap}
	case "ack":
		err = client.AckEvents(ctx, id, cursor)
		output = map[string]bool{"confirmed": true}
	default:
		t.Fatalf("unknown fixture action %q", action)
	}
	if err != nil {
		var issue *Error
		if !errors.As(err, &issue) {
			t.Fatal(err)
		}
		output = map[string]any{"error": issue.Code, "status": issue.Status}
	}
	data, err := json.Marshal(output)
	if err != nil {
		t.Fatal(err)
	}
	fmt.Printf("RECOVERY_FIXTURE %s\n", data)
}
