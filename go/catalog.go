package utunoti

import (
	"context"
	"net/http"
	"net/url"
	"strconv"
)

const maxCatalogCursorLength = 12 * 1024

// VideoPage is one page of the channel catalog. ChangeCursor starts change
// synchronization after the caller has processed the catalog pages.
type VideoPage struct {
	ChannelID     string  `json:"channel_id"`
	Items         []Video `json:"items"`
	NextCursor    *string `json:"next_cursor"`
	ChangeCursor  string  `json:"change_cursor"`
	HistoryStatus string  `json:"history_status"`
}

type VideoChangeOperation string

const (
	VideoUpsert VideoChangeOperation = "upsert"
	VideoRemove VideoChangeOperation = "remove"
)

type VideoChange struct {
	Sequence  string               `json:"sequence"`
	VideoID   string               `json:"video_id"`
	Operation VideoChangeOperation `json:"operation"`
	Reason    string               `json:"reason"`
	Item      *Video               `json:"item"`
}

type VideoChanges struct {
	ChannelID       string        `json:"channel_id"`
	Items           []VideoChange `json:"items"`
	NextCursor      string        `json:"next_cursor"`
	HasMore         bool          `json:"has_more"`
	RefreshRequired bool          `json:"refresh_required"`
}

// GetVideoPage reads up to 50 available videos directly from the service.
// Pass an empty cursor to start a new listing. A *RefreshPending error gives
// the earliest suggested time for retrying an in-progress refresh.
func (c *Client) GetVideoPage(ctx context.Context, channel, cursor string) (VideoPage, error) {
	path, err := c.catalogPath(channel, "/videos/page", cursor)
	if err != nil {
		return VideoPage{}, err
	}
	resp, err := c.call(ctx, http.MethodGet, path, nil, nil, 200, 202)
	if err != nil {
		return VideoPage{}, err
	}
	if resp.status == 202 {
		pending := c.problem(resp)
		if pending.Code != "LIST_REFRESH_PENDING" {
			return VideoPage{}, protocol(202)
		}
		if pending.RetryAt.IsZero() {
			pending.RetryAt = c.clock().Add(c.backoff(0)).UTC()
		}
		return VideoPage{}, &RefreshPending{RetryAt: pending.RetryAt}
	}
	var page VideoPage
	if err := c.decode(resp, &page); err != nil {
		return VideoPage{}, err
	}
	if len(page.Items) > 50 || !(VideoList{ChannelID: page.ChannelID, Items: page.Items}).valid(channel) ||
		page.NextCursor != nil && *page.NextCursor == "" || page.ChangeCursor == "" || page.HistoryStatus == "" {
		return VideoPage{}, protocol(resp.status)
	}
	return page, nil
}

// GetVideoChanges reads catalog changes after a cursor returned by the service.
func (c *Client) GetVideoChanges(ctx context.Context, channel, cursor string) (VideoChanges, error) {
	if cursor == "" {
		return VideoChanges{}, sdkError("INVALID_ARGUMENT")
	}
	path, err := c.catalogPath(channel, "/video-changes", cursor)
	if err != nil {
		return VideoChanges{}, err
	}
	var body struct {
		ChannelID       string        `json:"channel_id"`
		Items           []VideoChange `json:"items"`
		NextCursor      string        `json:"next_cursor"`
		HasMore         *bool         `json:"has_more"`
		RefreshRequired *bool         `json:"refresh_required"`
	}
	resp, err := c.call(ctx, http.MethodGet, path, nil, &body, 200)
	if err != nil {
		return VideoChanges{}, err
	}
	if body.ChannelID != channel || body.Items == nil || len(body.Items) > 50 ||
		body.NextCursor == "" || body.HasMore == nil || body.RefreshRequired == nil {
		return VideoChanges{}, protocol(resp.status)
	}
	for _, change := range body.Items {
		seq, err := strconv.ParseUint(change.Sequence, 10, 64)
		if err != nil || seq == 0 || strconv.FormatUint(seq, 10) != change.Sequence ||
			change.VideoID == "" || change.Reason == "" {
			return VideoChanges{}, protocol(resp.status)
		}
		switch change.Operation {
		case VideoUpsert:
			if change.Item == nil || change.Item.VideoID != change.VideoID ||
				change.Item.URL == "" || !utc(change.Item.PublishedAt) {
				return VideoChanges{}, protocol(resp.status)
			}
		case VideoRemove:
			if change.Item != nil {
				return VideoChanges{}, protocol(resp.status)
			}
		default:
			return VideoChanges{}, protocol(resp.status)
		}
	}
	return VideoChanges{
		ChannelID: body.ChannelID, Items: body.Items, NextCursor: body.NextCursor,
		HasMore: *body.HasMore, RefreshRequired: *body.RefreshRequired,
	}, nil
}

func (c *Client) catalogPath(channel, operation, cursor string) (string, error) {
	if !c.validChannel(channel) || len(cursor) > maxCatalogCursorLength || cursor != "" && containsKey(c.apiKey, cursor) {
		return "", sdkError("INVALID_ARGUMENT")
	}
	path := "/v1/channels/" + channel + operation
	if cursor != "" {
		path += "?" + url.Values{"cursor": {cursor}}.Encode()
	}
	return path, nil
}
