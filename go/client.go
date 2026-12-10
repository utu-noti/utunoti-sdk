package utunoti

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"math"
	"math/rand"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

const (
	defaultTimeout = 30 * time.Second
	maxBody        = 4 << 20
)

// Options override environment settings. Zero values use the documented defaults.
type Options struct {
	APIKey            string
	BaseURL           string
	RegistrationURL   string
	CacheDir          string
	RequestsPerSecond float64
	Timeout           time.Duration
	ConnectTimeout    time.Duration
	CacheEntries      int
}

type Client struct {
	base         url.URL
	apiKey       string
	signup       string
	http         *http.Client
	ws           websocket.Dialer
	interval     time.Duration
	timeout      time.Duration
	store        store
	clock        func() time.Time
	jitter       func(time.Duration) time.Duration
	lifetime     context.Context
	cancel       context.CancelFunc
	initial      *gate
	authMu       sync.Mutex
	gate         *gate
	auth         *authorization
	verification flightGroup[struct{}, *authorization]
	videos       flightGroup[videoKey, VideoList]
}

type authorization struct {
	identity      Identity
	account       *accountState
	lifetime      context.Context
	cancel        context.CancelCauseFunc
	subscriptions *subscriptionSnapshot // guarded by Client.authMu
}

type subscriptionSnapshot struct {
	etag  string
	items []Subscription
}

type videoKey struct {
	auth    *authorization
	channel string
}

func New(options Options) (*Client, error) {
	key := configured(options.APIKey, "UTUNOTI_API_KEY")
	if strings.ContainsFunc(key, func(r rune) bool { return r < '!' || r > '~' }) {
		return nil, sdkError("INVALID_CONFIG")
	}
	base, valid := endpoint(configured(options.BaseURL, "UTUNOTI_BASE_URL"), true)
	if !valid {
		return nil, sdkError("INVALID_CONFIG")
	}
	signup := configured(options.RegistrationURL, "UTUNOTI_REGISTRATION_URL")
	if signup != "" {
		if _, valid := endpoint(signup, false); !valid || containsKey(key, signup) {
			return nil, sdkError("INVALID_CONFIG")
		}
	} else if base.Host != "" {
		path := base
		path.Path = "/login"
		signup = path.String()
	}
	if containsKey(key, base.String()) || containsKey(key, signup) {
		return nil, sdkError("INVALID_CONFIG")
	}

	rate := options.RequestsPerSecond
	if rate == 0 {
		rate = 4
		if value := os.Getenv("UTUNOTI_REQUESTS_PER_SECOND"); value != "" {
			var err error
			rate, err = strconv.ParseFloat(value, 64)
			if err != nil {
				return nil, sdkError("INVALID_CONFIG")
			}
		}
	}
	spacing := math.Ceil(float64(time.Second) / rate)
	if rate <= 0 || math.IsNaN(rate) || math.IsInf(rate, 0) || spacing >= float64(math.MaxInt64) ||
		options.Timeout < 0 || options.ConnectTimeout < 0 || options.CacheEntries < 0 {
		return nil, sdkError("INVALID_CONFIG")
	}
	timeout := options.Timeout
	if timeout == 0 {
		timeout = defaultTimeout
	}
	connect := options.ConnectTimeout
	if connect == 0 {
		connect = 5 * time.Second
	}
	directory := configured(options.CacheDir, "UTUNOTI_CACHE_DIR")
	if directory == "" {
		root, err := os.UserCacheDir()
		if err != nil {
			return nil, sdkError("STORAGE_ERROR")
		}
		directory = filepath.Join(root, "utunoti", "go")
	}
	directory, err := filepath.Abs(directory)
	if err != nil {
		return nil, sdkError("STORAGE_ERROR")
	}
	capacity := options.CacheEntries
	if capacity == 0 {
		capacity = 256
	}

	dialer := &net.Dialer{Timeout: connect}
	// Fresh HTTP/1.1 connections prevent implicit net/http replay after a
	// stale pooled connection; each wire request goes through the gate.
	transport := &http.Transport{
		DialContext:            dialer.DialContext,
		TLSHandshakeTimeout:    connect,
		TLSNextProto:           map[string]func(string, *tls.Conn) http.RoundTripper{},
		DisableKeepAlives:      true,
		MaxResponseHeaderBytes: 64 << 10,
	}
	lifetime, cancel := context.WithCancel(context.Background())
	initial := bootstrapGate(digest(base.String(), key))
	return &Client{
		base: base, apiKey: key, signup: signup, interval: time.Duration(spacing),
		timeout: timeout, store: store{dir: directory, capacity: capacity}, clock: time.Now,
		jitter:   func(cap time.Duration) time.Duration { return time.Duration(rand.Int63n(int64(cap) + 1)) },
		http:     &http.Client{Transport: transport, CheckRedirect: noRedirect},
		ws:       websocket.Dialer{NetDialContext: dialer.DialContext, HandshakeTimeout: connect},
		lifetime: lifetime, cancel: cancel, initial: initial, gate: initial,
	}, nil
}

func configured(value, name string) string {
	if value == "" {
		return os.Getenv(name)
	}
	return value
}

func endpoint(raw string, originOnly bool) (url.URL, bool) {
	if raw == "" {
		return url.URL{}, true
	}
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" || u.User != nil || u.Fragment != "" ||
		strings.Contains(raw, "#") {
		return url.URL{}, false
	}
	if originOnly && (u.Path != "" && u.Path != "/" || u.RawPath != "" || u.RawQuery != "" || u.ForceQuery) {
		return url.URL{}, false
	}
	if u.Scheme != "https" {
		ip := net.ParseIP(u.Hostname())
		if u.Scheme != "http" || (!strings.EqualFold(u.Hostname(), "localhost") && (ip == nil || !ip.IsLoopback())) {
			return url.URL{}, false
		}
	}
	if originOnly {
		u.Path = ""
	}
	return *u, true
}

func noRedirect(_ *http.Request, _ []*http.Request) error { return http.ErrUseLastResponse }

func containsKey(key, value string) bool {
	return key != "" && (value == key || len(key) >= 8 && strings.Contains(value, key))
}

// Close cancels this client's operations and closes its HTTP transport.
func (c *Client) Close() error {
	c.cancel()
	c.http.CloseIdleConnections()
	return nil
}

func (c *Client) operation(ctx context.Context, timeout bool) (context.Context, func()) {
	cancelOnClose, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(c.lifetime, cancel)
	if c.lifetime.Err() != nil {
		cancel()
	}
	if !timeout {
		return cancelOnClose, func() { stop(); cancel() }
	}
	deadline, end := context.WithTimeout(cancelOnClose, c.timeout)
	return deadline, func() { end(); stop(); cancel() }
}

func (c *Client) verified(ctx context.Context) (*authorization, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	c.authMu.Lock()
	auth := c.auth
	c.authMu.Unlock()
	if auth != nil {
		return auth, nil
	}
	return c.verification.do(ctx, c.lifetime, c.timeout, struct{}{}, func(work context.Context, _ func(delayNotice)) (*authorization, error) {
		return c.verify(work)
	})
}

func (c *Client) verify(ctx context.Context) (*authorization, error) {
	c.authMu.Lock()
	auth, gate := c.auth, c.gate
	c.authMu.Unlock()
	if auth != nil {
		return auth, nil
	}
	if c.apiKey == "" && c.base.Host == "" {
		return nil, &Error{Code: "API_KEY_REQUIRED", Status: 401, RegistrationURL: c.signup}
	}
	resp, err := c.request(ctx, gate, transportOnly, false, http.MethodGet, "/v1/me", nil, "")
	if err != nil {
		if c.apiKey == "" && ctx.Err() == nil {
			return nil, &Error{Code: "API_KEY_REQUIRED", Status: 401, RegistrationURL: c.signup}
		}
		return nil, err
	}
	if c.apiKey == "" && resp.status != 401 {
		return nil, &Error{Code: "API_KEY_REQUIRED", Status: 401, RegistrationURL: c.signup}
	}
	if resp.status != 200 {
		return nil, c.problem(resp)
	}
	var identity Identity
	if err := c.decode(resp, &identity); err != nil {
		return nil, err
	}
	if identity.EnvironmentID == "" || identity.AccountID == "" || identity.NotificationStreamID == "" {
		return nil, protocol(resp.status)
	}
	if err := c.store.update(ctx, identity, c.clock(), func(_ *diskState) bool { return false }); err != nil {
		return nil, err
	}
	account := verifiedAccount(c.base.String(), identity)
	account.gate.join(gate)
	c.initial.forwardTo(&account.gate)
	c.authMu.Lock()
	defer c.authMu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	lifetime, cancel := context.WithCancelCause(c.lifetime)
	auth = &authorization{identity: identity, account: account, lifetime: lifetime, cancel: cancel}
	c.auth, c.gate = auth, &account.gate
	return auth, nil
}

func (c *Client) reject(auth *authorization, err *Error) *Error {
	if err.Status == 401 {
		c.authMu.Lock()
		if c.auth == auth {
			c.auth = nil
			auth.cancel(err)
		}
		c.authMu.Unlock()
	}
	return err
}

// Me verifies the API credential when needed and returns its account identity.
func (c *Client) Me(ctx context.Context) (Identity, error) {
	ctx, done := c.operation(ctx, true)
	defer done()
	auth, err := c.verified(ctx)
	if err != nil {
		return Identity{}, err
	}
	return auth.identity, context.Cause(auth.lifetime)
}

func (c *Client) authenticatedOperation(ctx context.Context) (context.Context, *authorization, func(), error) {
	ctx, done := c.operation(ctx, true)
	auth, err := c.verified(ctx)
	if err != nil {
		done()
		return nil, nil, nil, err
	}
	if err := context.Cause(auth.lifetime); err != nil {
		done()
		return nil, nil, nil, err
	}
	tracked, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(auth.lifetime, cancel)
	return tracked, auth, func() { stop(); cancel(); done() }, nil
}

func (c *Client) call(ctx context.Context, method, path string, input, output any, expected ...int) (response, error) {
	tracked, auth, done, err := c.authenticatedOperation(ctx)
	if err != nil {
		return response{}, err
	}
	defer done()
	resp, err := c.request(tracked, &auth.account.gate, accountRequest, false, method, path, input, "")
	if authError := context.Cause(auth.lifetime); authError != nil {
		return response{}, authError
	}
	if err != nil {
		return resp, err
	}
	for _, status := range expected {
		if resp.status == status {
			if output == nil {
				return resp, nil
			}
			return resp, c.decode(resp, output)
		}
	}
	return resp, c.reject(auth, c.problem(resp))
}

// GetAccountQuota fetches the current account's video-list quota snapshot.
func (c *Client) GetAccountQuota(ctx context.Context) (AccountQuota, error) {
	var quota AccountQuota
	resp, err := c.call(ctx, http.MethodGet, "/v1/usage", nil, &quota, 200)
	if err != nil {
		return AccountQuota{}, err
	}
	var raw map[string]json.RawMessage
	_ = json.Unmarshal(resp.body, &raw)
	validCount := func(name string) bool {
		value := bytes.TrimSpace(raw[name])
		return len(value) > 0 && value[0] >= '0' && value[0] <= '9'
	}
	if quota.Phase == "" || !utc(quota.ObservedAt) || !utc(quota.WindowStart) || !utc(quota.ResetAt) ||
		!validCount("limit") || !validCount("used") || !validCount("remaining") {
		return AccountQuota{}, protocol(resp.status)
	}
	return quota, nil
}

// ResolveChannel accepts a channel ID, handle or YouTube channel URL.
func (c *Client) ResolveChannel(ctx context.Context, input string) (Channel, error) {
	input = strings.TrimSpace(input)
	if input == "" || containsKey(c.apiKey, input) {
		return Channel{}, sdkError("INVALID_ARGUMENT")
	}
	var channel Channel
	resp, err := c.call(ctx, http.MethodPost, "/v1/channels/resolve", map[string]string{"input": input}, &channel, 200)
	if err == nil && !channel.normalize() {
		err = protocol(resp.status)
	}
	return channel, err
}

func (c *Client) validChannel(channel string) bool {
	return channelPattern.MatchString(channel) && !containsKey(c.apiKey, channel)
}

// ListSubscriptions returns the account's currently followed channels.
func (c *Client) ListSubscriptions(ctx context.Context) ([]Subscription, error) {
	tracked, auth, done, err := c.authenticatedOperation(ctx)
	if err != nil {
		return nil, err
	}
	defer done()
	c.authMu.Lock()
	candidate := auth.subscriptions
	c.authMu.Unlock()
	query := func(etag string) (response, error) {
		resp, err := c.request(tracked, &auth.account.gate, accountRequest, false, http.MethodGet, "/v1/subscriptions", nil, etag)
		if authError := context.Cause(auth.lifetime); authError != nil {
			return response{}, authError
		}
		return resp, err
	}
	var etag string
	if candidate != nil {
		etag = candidate.etag
	}
	resp, err := query(etag)
	if err == nil && resp.status == 304 && candidate == nil {
		resp, err = query("")
	}
	if err != nil {
		return nil, err
	}
	if resp.status == 304 {
		tag := resp.headers.Get("ETag")
		if candidate == nil || tag != "" && strings.TrimPrefix(tag, "W/") != strings.TrimPrefix(etag, "W/") {
			return nil, protocol(304)
		}
		items := slices.Clone(candidate.items)
		c.authMu.Lock()
		defer c.authMu.Unlock()
		if err := context.Cause(auth.lifetime); err != nil {
			return nil, err
		}
		return items, nil
	}
	if resp.status != 200 {
		return nil, c.reject(auth, c.problem(resp))
	}
	var list struct {
		Items []Subscription `json:"items"`
	}
	if err := c.decode(resp, &list); err != nil {
		return nil, err
	}
	if list.Items == nil {
		return nil, protocol(resp.status)
	}
	for i := range list.Items {
		item := &list.Items[i]
		if !item.normalize() || !utc(item.SubscribedAt) {
			return nil, protocol(resp.status)
		}
	}
	etag = resp.headers.Get("ETag")
	var next *subscriptionSnapshot
	if entityTag.MatchString(etag) && !containsKey(c.apiKey, etag) {
		next = &subscriptionSnapshot{etag: etag, items: slices.Clone(list.Items)}
	}
	c.authMu.Lock()
	defer c.authMu.Unlock()
	if err := context.Cause(auth.lifetime); err != nil {
		return nil, err
	}
	if auth.subscriptions == candidate {
		auth.subscriptions = next
	}
	return list.Items, nil
}

// Follow adds a channel to the account's subscriptions.
func (c *Client) Follow(ctx context.Context, channel string) (Subscription, error) {
	if !c.validChannel(channel) {
		return Subscription{}, sdkError("INVALID_ARGUMENT")
	}
	var item Subscription
	resp, err := c.call(ctx, http.MethodPost, "/v1/subscriptions", map[string]string{"channel_id": channel}, &item, 200, 201)
	if err == nil && (item.ChannelID != channel || !item.normalize() || !utc(item.SubscribedAt)) {
		err = protocol(resp.status)
	}
	return item, err
}

// Unfollow removes a channel from the account's subscriptions.
func (c *Client) Unfollow(ctx context.Context, channel string) error {
	if !c.validChannel(channel) {
		return sdkError("INVALID_ARGUMENT")
	}
	_, err := c.call(ctx, http.MethodDelete, "/v1/subscriptions/"+channel, nil, nil, 204)
	return err
}
