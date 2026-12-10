// Package utunoti provides a client for the utu-noti REST API and hosted notifications.
package utunoti

import (
	"fmt"
	"regexp"
	"time"
)

type Identity struct {
	EnvironmentID        string `json:"environment_id"`
	AccountID            string `json:"account_id"`
	NotificationStreamID string `json:"notification_stream_id"`
}

type Channel struct {
	ChannelID string `json:"channel_id"`
	Title     string `json:"title"`
}

type Subscription struct {
	Channel
	SubscribedAt time.Time `json:"subscribed_at"`
}

type AccountQuota struct {
	Phase       string    `json:"phase"`
	WindowStart time.Time `json:"window_start"`
	ResetAt     time.Time `json:"reset_at"`
	ObservedAt  time.Time `json:"observed_at"`
	Limit       uint64    `json:"limit"`
	Used        uint64    `json:"used"`
	Remaining   uint64    `json:"remaining"`
}

type Video struct {
	VideoID     string    `json:"video_id"`
	Title       string    `json:"title"`
	PublishedAt time.Time `json:"published_at"`
	URL         string    `json:"url"`
}

type VideoList struct {
	ChannelID string  `json:"channel_id"`
	Items     []Video `json:"items"`
}

type Event struct {
	EventID     string     `json:"event_id"`
	Type        string     `json:"type"`
	ChannelID   string     `json:"channel_id"`
	ObservedAt  time.Time  `json:"observed_at"`
	VideoID     string     `json:"video_id,omitempty"`
	PublishedAt *time.Time `json:"published_at,omitempty"`
	ListVersion string     `json:"list_version,omitempty"`
}

const (
	VideoPublished     = "video.published"
	VideoUpdated       = "video.updated"
	ChannelListChanged = "channel.list_changed"
)

// RefreshPending is returned when the service still needs to refresh a video list.
// RetryAt is the earliest suggested time for another query.
type RefreshPending struct {
	RetryAt time.Time
}

func (p *RefreshPending) Error() string {
	return "utunoti: LIST_REFRESH_PENDING"
}

// Error reports a credential-safe failure with its stable service or SDK code.
type Error struct {
	Code            string
	Status          int
	RetryAt         time.Time
	RateLimitScope  string
	RegistrationURL string
}

func (e *Error) Error() string {
	if e.Status != 0 {
		return fmt.Sprintf("utunoti: %s (HTTP %d)", e.Code, e.Status)
	}
	return "utunoti: " + e.Code
}

func sdkError(code string) *Error { return &Error{Code: code} }
func protocol(status int) *Error  { return &Error{Code: "PROTOCOL_ERROR", Status: status} }

var channelPattern = regexp.MustCompile("^UC[A-Za-z0-9_-]{22}$")

func utc(t time.Time) bool {
	_, offset := t.Zone()
	return !t.IsZero() && offset == 0
}

func (c *Channel) normalize() bool {
	if c.Title == "" {
		c.Title = c.ChannelID
	}
	return channelPattern.MatchString(c.ChannelID)
}

func (v VideoList) valid(channel string) bool {
	if v.ChannelID != channel || v.Items == nil {
		return false
	}
	for _, item := range v.Items {
		if item.VideoID == "" || item.URL == "" || !utc(item.PublishedAt) {
			return false
		}
	}
	return true
}

func (e Event) valid() bool {
	if e.EventID == "" || !channelPattern.MatchString(e.ChannelID) || !utc(e.ObservedAt) {
		return false
	}
	switch e.Type {
	case VideoPublished, VideoUpdated:
		return e.VideoID != "" && e.PublishedAt != nil && utc(*e.PublishedAt)
	case ChannelListChanged:
		return e.ListVersion != ""
	default:
		return false
	}
}
