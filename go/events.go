package utunoti

import (
	"context"
	"net/http"
	"regexp"
	"strconv"
	"time"
)

const defaultConsumerID = "default"
const maxEventPage = 100

// WatchOptions selects the video event types delivered to a consumer's callback.
// Omit EventTypes to watch both video types without changing recovery settings.
// An empty slice pauses video callbacks.
// A zero WatchOptions uses the original Watch behavior and local cursor.
type WatchOptions struct {
	ConsumerID string
	EventTypes []string
}

// PullEventsOptions controls a page of explicitly recoverable notifications.
// A nil EventTypes requests VideoPublished on the first page and preserves
// the previous page's event types when continuing with a cursor. A first
// pull registers the requested types. Later pulls query only enabled types.
// Use a zero Limit for the server default and an empty Cursor to start from
// the last confirmed position.
type PullEventsOptions struct {
	ConsumerID string
	EventTypes []string
	Cursor     string
	Limit      int
}

// EventRecoveryGap describes history that the service can no longer replay.
type EventRecoveryGap struct {
	Reason         string    `json:"reason"`
	AvailableSince time.Time `json:"available_since"`
}

// EventPage contains notifications in service order. NextCursor can be used
// for the next read, or to acknowledge this page after processing it.
type EventPage struct {
	Events     []Event           `json:"events"`
	NextCursor *string           `json:"next_cursor"`
	HasMore    bool              `json:"has_more"`
	Gap        *EventRecoveryGap `json:"gap"`
}

type eventSelection struct {
	resumeCursor string
	enabledAfter map[string]uint64
}

var consumerPattern = regexp.MustCompile("^[A-Za-z0-9._-]{1,64}$")

func consumerID(id string) string {
	if id == "" {
		return defaultConsumerID
	}
	return id
}

func validEventTypes(types []string) bool {
	seen := make(map[string]bool, len(types))
	for _, eventType := range types {
		if (eventType != VideoPublished && eventType != VideoUpdated) || seen[eventType] {
			return false
		}
		seen[eventType] = true
	}
	return true
}

func (c *Client) registerEventConsumer(ctx context.Context, id string, types []string) (eventSelection, error) {
	var result struct {
		ConsumerID   string            `json:"consumer_id"`
		EnabledAfter map[string]string `json:"enabled_after"`
		ResumeCursor string            `json:"resume_cursor"`
	}
	input := struct {
		ConsumerID string   `json:"consumer_id"`
		EventTypes []string `json:"event_types"`
	}{id, types}
	resp, err := c.call(ctx, http.MethodPut, "/v1/events/consumer", input, &result, 200)
	if err != nil {
		return eventSelection{}, err
	}
	if result.ConsumerID != id || result.ResumeCursor == "" || result.EnabledAfter == nil ||
		len(result.EnabledAfter) != len(types) {
		return eventSelection{}, protocol(resp.status)
	}
	selection := eventSelection{result.ResumeCursor, make(map[string]uint64, len(types))}
	for _, kind := range types {
		value, err := strconv.ParseUint(result.EnabledAfter[kind], 10, 64)
		if err != nil {
			return eventSelection{}, protocol(resp.status)
		}
		selection.enabledAfter[kind] = value
	}
	return selection, nil
}

// ConfigureEventTypes explicitly replaces a consumer's enabled video event
// types. Existing types keep their activation position. A nil or empty slice
// disables both types. Call before starting WatchWithOptions to set up recovery.
func (c *Client) ConfigureEventTypes(ctx context.Context, consumer string, eventTypes []string) error {
	id := consumerID(consumer)
	if !consumerPattern.MatchString(id) || !validEventTypes(eventTypes) {
		return sdkError("INVALID_ARGUMENT")
	}
	if eventTypes == nil {
		eventTypes = []string{}
	}
	_, err := c.registerEventConsumer(ctx, id, eventTypes)
	return err
}

// PullEvents reads up to seven days of available notifications through the
// service. Repeat without a cursor to retry from the last confirmed position.
func (c *Client) PullEvents(ctx context.Context, options PullEventsOptions) (EventPage, error) {
	id := consumerID(options.ConsumerID)
	if !consumerPattern.MatchString(id) || !validEventTypes(options.EventTypes) ||
		options.Limit < 0 || options.Limit > maxEventPage {
		return EventPage{}, sdkError("INVALID_ARGUMENT")
	}
	input := struct {
		ConsumerID string    `json:"consumer_id"`
		EventTypes *[]string `json:"event_types,omitempty"`
		Cursor     string    `json:"cursor,omitempty"`
		Limit      int       `json:"limit,omitempty"`
	}{ConsumerID: id, Cursor: options.Cursor, Limit: options.Limit}
	if options.EventTypes != nil {
		input.EventTypes = &options.EventTypes
	}
	var page EventPage
	resp, err := c.call(ctx, http.MethodPost, "/v1/events/pull", input, &page, 200)
	if err != nil {
		return EventPage{}, err
	}
	if page.Events == nil || len(page.Events) > maxEventPage ||
		options.Limit > 0 && len(page.Events) > options.Limit ||
		page.NextCursor == nil && (page.HasMore || len(page.Events) > 0) ||
		page.NextCursor != nil && *page.NextCursor == "" ||
		page.Gap != nil && (page.Gap.Reason == "" || !utc(page.Gap.AvailableSince)) {
		return EventPage{}, protocol(resp.status)
	}
	for _, event := range page.Events {
		if !event.valid() || event.Type == ChannelListChanged {
			return EventPage{}, protocol(resp.status)
		}
	}
	return page, nil
}

// AckEvents confirms the complete page ending at cursor. Process contiguous
// pages in order and use the same consumer ID as PullEvents. A failed request
// can be retried with the same cursor.
func (c *Client) AckEvents(ctx context.Context, consumer, cursor string) error {
	id := consumerID(consumer)
	if !consumerPattern.MatchString(id) || cursor == "" {
		return sdkError("INVALID_ARGUMENT")
	}
	input := struct {
		ConsumerID string `json:"consumer_id"`
		Cursor     string `json:"cursor"`
	}{id, cursor}
	var result struct {
		Confirmed bool `json:"confirmed"`
	}
	resp, err := c.call(ctx, http.MethodPost, "/v1/events/ack", input, &result, 200)
	if err == nil && !result.Confirmed {
		return protocol(resp.status)
	}
	return err
}
