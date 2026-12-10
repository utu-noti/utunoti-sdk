package utunoti

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const testChannel = "UC0000000000000000000001"
const otherChannel = "UC0000000000000000000002"

func jsonResponse(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func testIdentity(w http.ResponseWriter, r *http.Request) {
	account := "test-account"
	if r.Header.Get("Authorization") == "Bearer other-test-key" {
		account = "other-account"
	}
	jsonResponse(w, 200, Identity{r.Host, account, "test-stream"})
}

func testClient(t *testing.T, base, key, directory string, rate float64) *Client {
	t.Helper()
	client, err := New(Options{BaseURL: base, APIKey: key, CacheDir: directory, RequestsPerSecond: rate})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return client
}

func TestPacingAcrossVerifiedClientsAndQueueCancellation(t *testing.T) {
	var mu sync.Mutex
	var wire []time.Time
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		wire = append(wire, time.Now())
		mu.Unlock()
		switch r.URL.Path {
		case "/v1/me":
			testIdentity(w, r)
		case "/v1/usage":
			now := time.Now().UTC()
			jsonResponse(w, 200, AccountQuota{"public_test", now, now.Add(time.Hour), now, 60, 1, 59})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	first := testClient(t, srv.URL, "first-test-key", t.TempDir(), 0)
	second := testClient(t, srv.URL, "second-test-key", t.TempDir(), 0)
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	if _, err := first.Me(ctx); err != nil {
		t.Fatal(err)
	}
	short, stop := context.WithTimeout(ctx, 30*time.Millisecond)
	if _, err := first.GetAccountQuota(short); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("short deadline: %v", err)
	}
	stop()
	if _, err := second.Me(ctx); err != nil {
		t.Fatal(err)
	}
	// Ignore the interval between distinct keys' initial requests. Before /me,
	// the SDK cannot determine whether those credentials identify one account.
	var wg sync.WaitGroup
	for i := range 8 {
		client := first
		if i%2 == 0 {
			client = second
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			if quota, err := client.GetAccountQuota(ctx); err != nil || quota.Remaining != 59 {
				t.Errorf("quota: %+v %v", quota, err)
			}
		}()
	}
	wg.Wait()
	mu.Lock()
	defer mu.Unlock()
	if len(wire) != 10 {
		t.Fatalf("wire request count = %d, want 10", len(wire))
	}
	for i := 2; i < len(wire); i++ {
		if elapsed := wire[i].Sub(wire[i-1]); elapsed < 225*time.Millisecond {
			t.Errorf("request %d arrived after %v", i, elapsed)
		}
	}
}

func TestCatalogPagingUsesFreshRequestsAndPreservesErrors(t *testing.T) {
	const cursor = "page+/="
	missingCursor := strings.Repeat("a", 12*1024)
	item := Video{"00000000001", "Catalog fixture", time.Now().UTC(), "https://www.youtube.com/watch?v=00000000001"}
	var requests atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		token := r.URL.Query().Get("cursor")
		switch r.URL.Path {
		case "/v1/me":
			testIdentity(w, r)
		case "/v1/channels/" + testChannel + "/videos/page":
			if r.Header.Get("If-None-Match") != "" {
				t.Error("catalog request must not use the local list validator")
			}
			n := requests.Add(1)
			if n == 1 {
				w.Header().Set("Retry-After", "12")
				jsonResponse(w, 202, map[string]string{"code": "LIST_REFRESH_PENDING"})
			} else if token == missingCursor {
				jsonResponse(w, 200, VideoPage{testChannel, []Video{}, nil, "changes-start", "ready"})
			} else if token == "stale" {
				jsonResponse(w, 409, map[string]string{"code": "LIST_REVISION_CHANGED"})
			} else {
				var next *string
				if token == "" {
					value := cursor
					next = &value
				} else if token != cursor {
					t.Errorf("unexpected cursor %q", token)
				}
				jsonResponse(w, 200, VideoPage{testChannel, []Video{item}, next, "changes-start", "ready"})
			}
		case "/v1/channels/" + testChannel + "/video-changes":
			if token == "expired" {
				jsonResponse(w, 410, map[string]string{"code": "CATALOG_CURSOR_EXPIRED"})
			} else {
				if token != "changes-start" {
					t.Errorf("unexpected change cursor %q", token)
				}
				jsonResponse(w, 200, VideoChanges{testChannel,
					[]VideoChange{{"9007199254740993", item.VideoID, VideoUpsert, "changed", &item}},
					"changes-next", false, true})
			}
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	client := testClient(t, srv.URL, "catalog-test-key", t.TempDir(), 100)
	ctx := context.Background()
	var pending *RefreshPending
	if _, err := client.GetVideoPage(ctx, testChannel, ""); !errors.As(err, &pending) || time.Until(pending.RetryAt) < 10*time.Second {
		t.Fatalf("pending result: %v", err)
	}
	first, err := client.GetVideoPage(ctx, testChannel, "")
	if err != nil || first.NextCursor == nil || *first.NextCursor != cursor {
		t.Fatalf("first page: %+v %v", first, err)
	}
	last, err := client.GetVideoPage(ctx, testChannel, *first.NextCursor)
	if err != nil || last.NextCursor != nil {
		t.Fatalf("last page: %+v %v", last, err)
	}
	empty, err := client.GetVideoPage(ctx, testChannel, missingCursor)
	if err != nil || len(empty.Items) != 0 || empty.NextCursor != nil || empty.ChangeCursor != first.ChangeCursor {
		t.Fatalf("missing catalog position: %+v %v", empty, err)
	}
	changes, err := client.GetVideoChanges(ctx, testChannel, first.ChangeCursor)
	if err != nil || !changes.RefreshRequired || len(changes.Items) != 1 || changes.Items[0].Sequence != "9007199254740993" {
		t.Fatalf("changes: %+v %v", changes, err)
	}
	var problem *Error
	if _, err := client.GetVideoPage(ctx, testChannel, "stale"); !errors.As(err, &problem) || problem.Status != 409 || problem.Code != "LIST_REVISION_CHANGED" {
		t.Fatalf("stale cursor: %v", err)
	}
	if _, err := client.GetVideoChanges(ctx, testChannel, "expired"); !errors.As(err, &problem) || problem.Status != 410 || problem.Code != "CATALOG_CURSOR_EXPIRED" {
		t.Fatalf("expired cursor: %v", err)
	}
	if requests.Load() != 5 {
		t.Fatalf("page request count %d", requests.Load())
	}
}

func TestVideosCacheDedupRevalidationAndAccountScope(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	var seconds atomic.Int64
	clock := func() time.Time { return now.Add(time.Duration(seconds.Load()) * time.Second) }
	var count atomic.Int32
	validators := make(chan string, 10)
	started, resume := make(chan struct{}), make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/me" {
			testIdentity(w, r)
			return
		}
		validators <- r.Header.Get("If-None-Match")
		if count.Add(1) == 1 {
			close(started)
			<-resume
		}
		w.Header().Set("Date", clock().Format(http.TimeFormat))
		w.Header().Set("Cache-Control", "max-age=60")
		w.Header().Set("ETag", "\"stable\"")
		if r.Header.Get("If-None-Match") == "\"stable\"" {
			w.WriteHeader(http.StatusNotModified)
			return
		}
		w.Header().Set("UtuNoti-Data-Expires-At", clock().Add(120*time.Second).Format(time.RFC3339))
		jsonResponse(w, 200, VideoList{testChannel, []Video{{"example", "Example", now, "https://example.test"}}})
	}))
	defer srv.Close()
	dir := t.TempDir()
	first := testClient(t, srv.URL, "first-test-key", dir, 100)
	first.clock = clock
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	if _, err := first.Me(ctx); err != nil {
		t.Fatal(err)
	}
	short, cancelFirst := context.WithCancel(ctx)
	firstResult := make(chan error, 1)
	go func() { _, err := first.GetVideos(short, testChannel); firstResult <- err }()
	<-started
	waiter := make(chan error, 1)
	go func() {
		list, err := first.GetVideos(ctx, testChannel)
		if err == nil && len(list.Items) != 1 {
			err = fmt.Errorf("wanted one video, got %d", len(list.Items))
		}
		waiter <- err
	}()
	deadline := time.Now().Add(time.Second)
	for {
		first.videos.mu.Lock()
		joined := false
		for _, f := range first.videos.calls {
			joined = f.waiters == 2
		}
		first.videos.mu.Unlock()
		if joined {
			break
		}
		if time.Now().After(deadline) {
			close(resume)
			t.Fatal("another waiter did not join the shared request")
		}
		time.Sleep(time.Millisecond)
	}
	cancelFirst()
	close(resume)
	if err := <-firstResult; !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled waiter: %v", err)
	}
	if err := <-waiter; err != nil {
		t.Fatal(err)
	}
	assertList := func(client *Client, wantRequests int32) {
		t.Helper()
		list, err := client.GetVideos(ctx, testChannel)
		if err != nil || len(list.Items) != 1 || count.Load() != wantRequests {
			t.Fatalf("list=%+v err=%v list requests=%d want=%d", list, err, count.Load(), wantRequests)
		}
	}
	assertList(first, 1)
	second := testClient(t, srv.URL, "rotated-test-key", dir, 100)
	second.clock = clock
	assertList(second, 1)
	seconds.Store(61)
	assertList(second, 2)
	assertList(second, 2)
	seconds.Store(120)
	assertList(second, 3)
	third := testClient(t, srv.URL, "other-test-key", dir, 100)
	third.clock = clock
	assertList(third, 4)

	for i, expected := range []string{"", "\"stable\"", "", ""} {
		if got := <-validators; got != expected {
			t.Fatalf("request %d validator = %q, want %q", i, got, expected)
		}
	}
}

func TestRefreshPendingAndAccountRetryAt(t *testing.T) {
	var videoCalls atomic.Int32
	retry := time.Now().UTC().Add(30 * time.Second).Truncate(time.Second)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/me":
			testIdentity(w, r)
		case "/v1/channels/" + testChannel + "/videos":
			videoCalls.Add(1)
			w.Header().Set("Retry-After", "1")
			jsonResponse(w, 202, map[string]any{"code": "LIST_REFRESH_PENDING", "retry_at": retry})
		case "/v1/channels/" + otherChannel + "/videos":
			videoCalls.Add(1)
			jsonResponse(w, 403, map[string]any{"code": "LIST_RATE_LIMIT", "retry_at": retry})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	client := testClient(t, srv.URL, "first-test-key", t.TempDir(), 100)
	second := testClient(t, srv.URL, "rotated-test-key", t.TempDir(), 100)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, err := client.GetVideos(ctx, testChannel)
	var pending *RefreshPending
	if !errors.As(err, &pending) || !pending.RetryAt.Equal(retry) {
		t.Fatalf("pending result: %v", err)
	}
	for _, client := range []*Client{client, second} {
		_, err := client.GetVideos(ctx, otherChannel)
		var rejected *Error
		if !errors.As(err, &rejected) || rejected.Code != "LIST_RATE_LIMIT" || !rejected.RetryAt.Equal(retry) {
			t.Fatalf("rate limit: %v", err)
		}
	}
	if got := videoCalls.Load(); got != 2 {
		t.Fatalf("list requests = %d, want 2", got)
	}
}

func TestRedirectAndMutationAreNeverReplayed(t *testing.T) {
	var redirects, mutations atomic.Int32
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		redirects.Add(1)
		w.WriteHeader(200)
	}))
	defer target.Close()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/me":
			testIdentity(w, r)
		case "/v1/usage", "/v1/ws":
			http.Redirect(w, r, target.URL, http.StatusTemporaryRedirect)
		case "/v1/subscriptions":
			mutations.Add(1)
			jsonResponse(w, 503, map[string]string{"code": "SERVICE_UNAVAILABLE"})
		}
	}))
	defer srv.Close()
	client := testClient(t, srv.URL, "first-test-key", t.TempDir(), 100)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, httpErr := client.GetAccountQuota(ctx)
	wsErr := client.Watch(ctx, func(context.Context, Event) error { return nil })
	for _, err := range []error{httpErr, wsErr} {
		var issue *Error
		if !errors.As(err, &issue) || issue.Code != "REDIRECT_BLOCKED" || issue.Status != 307 {
			t.Errorf("redirect = %v", err)
		}
	}
	_, err := client.Follow(ctx, testChannel)
	var issue *Error
	if !errors.As(err, &issue) || issue.Status != 503 || mutations.Load() != 1 || redirects.Load() != 0 {
		t.Fatalf("mutation error %v, mutation requests %d, redirected requests %d", err, mutations.Load(), redirects.Load())
	}
}

func TestSubscriptionETagRevalidatesAndIsolatesCredentials(t *testing.T) {
	now := time.Now().UTC()
	var calls atomic.Int32
	validators := make(chan string, 8)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/me":
			testIdentity(w, r)
		case "/v1/subscriptions":
			count := calls.Add(1)
			if count == 8 {
				jsonResponse(w, 401, map[string]any{"code": "INVALID_API_KEY"})
				return
			}
			tag, title := "\"followed-v1\"", "Initial channel"
			if count >= 4 {
				tag, title = "\"followed-v2\"", "Changed elsewhere"
			}
			if count >= 6 {
				tag = ""
			}
			sent := r.Header.Get("If-None-Match")
			validators <- sent
			if tag != "" {
				w.Header().Set("ETag", tag)
			}
			if count == 1 || tag != "" && sent == tag {
				w.WriteHeader(304)
				return
			}
			jsonResponse(w, 200, map[string]any{"items": []Subscription{{Channel{testChannel, title}, now}}})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	dir := t.TempDir()
	first := testClient(t, srv.URL, "first-test-key", dir, 100)
	rotated := testClient(t, srv.URL, "rotated-test-key", dir, 100)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for index, client := range []*Client{first, first, first, rotated, first, first} {
		items, err := client.ListSubscriptions(ctx)
		title := "Initial channel"
		if index >= 2 {
			title = "Changed elsewhere"
		}
		if err != nil || len(items) != 1 || items[0].Title != title {
			t.Fatalf("list %d = %v, %v", index, items, err)
		}
		items[0].Title = "caller mutation"
	}
	var revoked *Error
	if _, err := first.ListSubscriptions(ctx); !errors.As(err, &revoked) || revoked.Status != 401 {
		t.Fatalf("revoked credential returned %v", err)
	}
	for _, want := range []string{"", "", "\"followed-v1\"", "\"followed-v1\"", "", "\"followed-v2\"", ""} {
		select {
		case received := <-validators:
			if received != want {
				t.Fatalf("If-None-Match = %q, want %q", received, want)
			}
		default:
			t.Fatalf("missing If-None-Match %q", want)
		}
	}
}

func TestAccountCooldownAcrossKeysIsSeparateFromVideoQuota(t *testing.T) {
	retry := time.Now().UTC().Add(55 * time.Second)
	var minutes atomic.Bool
	var writes atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/me":
			testIdentity(w, r)
		case "/v1/channels/" + testChannel + "/videos":
			jsonResponse(w, 403, map[string]any{"code": "LIST_RATE_LIMIT", "retry_at": retry})
		case "/v1/subscriptions":
			if r.Method == http.MethodPost {
				writes.Add(1)
			}
			if minutes.Load() && r.Header.Get("Authorization") != "Bearer other-test-key" {
				jsonResponse(w, 403, map[string]any{
					"code": "LIST_RATE_LIMIT", "retry_at": retry, "rate_limit_scope": "account_minute",
				})
			} else {
				jsonResponse(w, 200, map[string]any{"items": []Subscription{}})
			}
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	dir := t.TempDir()
	first := testClient(t, srv.URL, "first-test-key", dir, 100)
	rotated := testClient(t, srv.URL, "rotated-test-key", dir, 100)
	other := testClient(t, srv.URL, "other-test-key", dir, 100)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var hourly *Error
	if _, err := first.GetVideos(ctx, testChannel); !errors.As(err, &hourly) || hourly.RateLimitScope != "" {
		t.Fatalf("video quota returned %v", err)
	}
	if items, err := rotated.ListSubscriptions(ctx); err != nil || len(items) != 0 {
		t.Fatalf("list during video quota cooldown = %v, %v", items, err)
	}
	minutes.Store(true)
	var server, local *Error
	if _, err := first.ListSubscriptions(ctx); !errors.As(err, &server) || server.RateLimitScope != "account_minute" {
		t.Fatalf("server cooldown returned %v", err)
	}
	first.Close()
	rotated.Close()
	fresh := testClient(t, srv.URL, "fresh-test-key", dir, 100)
	if _, err := fresh.Follow(ctx, testChannel); !errors.As(err, &local) ||
		local.RateLimitScope != "account_minute" || !local.RetryAt.Equal(retry) {
		t.Fatalf("local cooldown returned %v", err)
	}
	if writes.Load() != 0 {
		t.Fatal("local cooldown sent a POST")
	}
	if items, err := other.ListSubscriptions(ctx); err != nil || len(items) != 0 {
		t.Fatalf("other account list = %v, %v", items, err)
	}
}
