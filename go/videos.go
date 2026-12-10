package utunoti

import (
	"context"
	"errors"
	"net/http"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
)

// GetVideos returns a recent video list or a *RefreshPending error if the
// upstream list cannot be filled within the request's wait budget.
func (c *Client) GetVideos(ctx context.Context, channel string) (VideoList, error) {
	if !c.validChannel(channel) {
		return VideoList{}, sdkError("INVALID_ARGUMENT")
	}
	return c.getVideos(ctx, channel, false)
}

func (c *Client) getVideos(ctx context.Context, channel string, background bool) (VideoList, error) {
	ctx, done := c.operation(ctx, true)
	defer done()
	auth, err := c.verified(ctx)
	if err != nil {
		return VideoList{}, err
	}
	result, err := c.videos.do(ctx, auth.lifetime, c.timeout, videoKey{auth, channel},
		func(work context.Context, pending func(delayNotice)) (VideoList, error) {
			return c.refresh(work, auth, channel, background, pending)
		})
	if authError := context.Cause(auth.lifetime); authError != nil {
		return VideoList{}, authError
	}
	// Concurrent waiters own independent result slices.
	result.Items = slices.Clone(result.Items)
	return result, err
}

func (c *Client) refresh(ctx context.Context, auth *authorization, channel string, background bool, pending func(delayNotice)) (VideoList, error) {
	id, gate := auth.identity, &auth.account.gate
	state, err := c.store.videos(ctx, id, channel, c.clock())
	if err != nil {
		return VideoList{}, err
	}
	if state.entry.Soft.After(c.clock()) && !background {
		if !state.entry.List.valid(channel) {
			return VideoList{}, sdkError("STORAGE_ERROR")
		}
		err := c.store.touchVideo(ctx, id, channel, c.clock(), state.entry)
		return state.entry.List, err
	}
	var waiting *RefreshPending
	unconditional := false
	for attempt := 0; attempt < 3; attempt++ {
		etag := ""
		if !unconditional && state.entry.Hard.After(c.clock()) {
			etag = state.entry.ETag
		}
		if throttled := gate.videoLimit(); throttled.err != nil {
			pending(throttled)
		}
		resp, problem := c.request(ctx, gate, videoListRequest, background, http.MethodGet, "/v1/channels/"+channel+"/videos", nil, etag)
		if problem == nil {
			switch resp.status {
			case 200:
				pending(delayNotice{})
				return c.acceptVideos(ctx, id, channel, state, resp)
			case 304:
				pending(delayNotice{})
				if etag == "" {
					return VideoList{}, protocol(304)
				}
				if refreshed, ok, err := c.accept304(ctx, id, channel, state, resp); ok || err != nil {
					return refreshed, err
				}
				current, err := c.store.videos(ctx, id, channel, c.clock())
				if err != nil {
					return VideoList{}, err
				}
				if current.entry.Hard.After(c.clock()) && current.entry.Soft.After(c.clock()) {
					return current.entry.List, nil
				}
				if attempt == 2 {
					return VideoList{}, protocol(304)
				}
				state, unconditional = current, true
				continue
			case 202:
				status := c.problem(resp)
				if status.Code != "LIST_REFRESH_PENDING" {
					return VideoList{}, protocol(202)
				}
				if status.RetryAt.IsZero() {
					status.RetryAt = c.clock().Add(c.backoff(attempt)).UTC()
				}
				waiting = &RefreshPending{RetryAt: status.RetryAt}
				pending(delayNotice{waiting, time.Now().Add(waiting.RetryAt.Sub(c.clock()))})
				problem = waiting
			default:
				status := c.reject(auth, c.problem(resp))
				if status.Status == 403 && status.Code == "LIST_RATE_LIMIT" && status.RateLimitScope == "" {
					if status.RetryAt.IsZero() {
						status.RetryAt = c.clock().Add(c.backoff(0)).UTC()
					}
					gate.deferUntil(videoListRequest, time.Now().Add(status.RetryAt.Sub(c.clock())), status.RetryAt)
				}
				problem = status
			}
		}
		if errors.Is(problem, context.DeadlineExceeded) && waiting != nil {
			return VideoList{}, waiting
		}
		var rest *Error
		var stillPending *RefreshPending
		if attempt == 2 || (!errors.As(problem, &stillPending) && !canRetry(problem)) {
			return VideoList{}, problem
		}
		retry := c.clock().Add(c.backoff(attempt))
		if stillPending != nil {
			retry = stillPending.RetryAt
		} else if errors.As(problem, &rest) && !rest.RetryAt.IsZero() {
			retry = rest.RetryAt
		}
		delay := retry.Sub(c.clock())
		if deadline, known := ctx.Deadline(); known && !time.Now().Add(delay).Before(deadline) {
			return VideoList{}, problem
		}
		if err := wait(ctx, delay); err != nil {
			if errors.Is(err, context.DeadlineExceeded) && stillPending != nil {
				return VideoList{}, stillPending
			}
			return VideoList{}, err
		}
		state, err = c.store.videos(ctx, id, channel, c.clock())
		if err != nil {
			return VideoList{}, err
		}
	}
	return VideoList{}, protocol(0)
}

func (c *Client) acceptVideos(ctx context.Context, id Identity, channel string, prior snapshot, resp response) (VideoList, error) {
	var list VideoList
	if err := c.decode(resp, &list); err != nil {
		return VideoList{}, err
	}
	if !list.valid(channel) {
		return VideoList{}, protocol(200)
	}
	now := c.clock()
	hard, _ := time.Parse(time.RFC3339Nano, resp.headers.Get("UtuNoti-Data-Expires-At"))
	if utc(hard) && !hard.After(now) {
		return VideoList{}, protocol(200)
	}
	var replacement *cacheEntry
	if utc(hard) {
		soft, discard := cachePolicy(resp, hard)
		if !discard {
			etag := resp.headers.Get("ETag")
			if !entityTag.MatchString(etag) || containsKey(c.apiKey, etag) {
				etag = ""
			}
			replacement = &cacheEntry{List: list, ETag: etag, Soft: soft, Hard: hard}
		}
	}
	if _, err := c.store.saveVideo(ctx, id, channel, c.clock, prior, replacement, true); err != nil {
		return VideoList{}, err
	}
	if utc(hard) && !hard.After(c.clock()) {
		return VideoList{}, protocol(200)
	}
	return list, nil
}

var entityTag = regexp.MustCompile(`^(W/)?"[\x21\x23-\x7e]*"$`)

func (c *Client) accept304(ctx context.Context, id Identity, channel string, prior snapshot, resp response) (VideoList, bool, error) {
	entry := prior.entry
	if tag := resp.headers.Get("ETag"); tag != "" && strings.TrimPrefix(tag, "W/") != strings.TrimPrefix(entry.ETag, "W/") {
		return VideoList{}, false, protocol(304)
	}
	hard := entry.Hard
	if header := resp.headers.Get("UtuNoti-Data-Expires-At"); header != "" {
		hard, _ = time.Parse(time.RFC3339Nano, header)
	}
	now := c.clock()
	if !utc(hard) || !hard.After(now) || !entry.Hard.After(now) || !entry.List.valid(channel) {
		return VideoList{}, false, nil
	}
	soft, discard := cachePolicy(resp, hard)
	entry.Soft, entry.Hard = soft, hard
	replacement := &entry
	if discard {
		replacement = nil
	}
	ok, err := c.store.saveVideo(ctx, id, channel, c.clock, prior, replacement, false)
	return entry.List, ok && hard.After(c.clock()), err
}

func cachePolicy(resp response, hard time.Time) (time.Time, bool) {
	control := make(map[string]string)
	for _, part := range strings.Split(resp.headers.Get("Cache-Control"), ",") {
		key, value, _ := strings.Cut(strings.TrimSpace(part), "=")
		control[strings.ToLower(key)] = strings.Trim(strings.TrimSpace(value), "\"")
	}
	maxAge := 60 * time.Second
	if field, ok := control["max-age"]; ok {
		seconds, _ := strconv.ParseUint(field, 10, 32)
		maxAge = time.Duration(seconds) * time.Second
	}
	if _, noCache := control["no-cache"]; noCache {
		maxAge = 0
	}
	age, _ := strconv.ParseUint(resp.headers.Get("Age"), 10, 32)
	corrected := time.Duration(age)*time.Second + max(0, resp.received.Sub(resp.sent))
	if date, err := http.ParseTime(resp.headers.Get("Date")); err == nil {
		corrected = max(corrected, resp.received.Sub(date))
	}
	soft := resp.received.Add(max(0, maxAge-corrected))
	if hard.Before(soft) {
		soft = hard
	}
	_, discard := control["no-store"]
	return soft, discard
}
