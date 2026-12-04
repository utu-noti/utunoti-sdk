package utunoti

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"time"

	"github.com/gofrs/flock"
)

type store struct {
	dir      string
	capacity int
}

type diskState struct {
	Videos        map[string]cacheEntry `json:"videos"`
	Invalidations map[string]uint64     `json:"invalidations"`
	Streams       map[string]stream     `json:"streams"`
	Sequence      uint64                `json:"sequence"`
}

type cacheEntry struct {
	List     VideoList `json:"list"`
	ETag     string    `json:"etag"`
	Soft     time.Time `json:"soft"`
	Hard     time.Time `json:"hard"`
	Accessed time.Time `json:"accessed"`
	Version  uint64    `json:"version"`
}

type stream struct {
	Cursor     string               `json:"cursor"`
	Rebuilding bool                 `json:"rebuilding"`
	Anchor     string               `json:"anchor"`
	Seen       map[string]time.Time `json:"seen"`
}

func digest(parts ...string) string {
	raw, _ := json.Marshal(parts)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func (s store) update(ctx context.Context, id Identity, now time.Time, change func(*diskState) bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if os.MkdirAll(s.dir, 0700) != nil {
		return sdkError("STORAGE_ERROR")
	}
	path := filepath.Join(s.dir, "account-"+digest(id.EnvironmentID, id.AccountID)+".json")
	lock := flock.New(path+".lock", flock.SetPermissions(0600))
	defer lock.Close()
	if locked, err := lock.TryLockContext(ctx, 10*time.Millisecond); err != nil || !locked {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return sdkError("STORAGE_ERROR")
	}

	state := diskState{}
	if raw, err := os.ReadFile(path); err == nil {
		if json.Unmarshal(raw, &state) != nil {
			return sdkError("STORAGE_ERROR")
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return sdkError("STORAGE_ERROR")
	}
	if state.Videos == nil {
		state.Videos = make(map[string]cacheEntry)
	}
	if state.Invalidations == nil {
		state.Invalidations = make(map[string]uint64)
	}
	if state.Streams == nil {
		state.Streams = make(map[string]stream)
	}

	changed := false
	for key, entry := range state.Videos {
		if !entry.Hard.After(now) {
			delete(state.Videos, key)
			changed = true
		}
	}
	changed = change(&state) || changed
	if !changed {
		return ctx.Err()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := s.write(path, state); err != nil {
		return sdkError("STORAGE_ERROR")
	}
	return nil
}

func (s store) write(path string, state diskState) error {
	file, err := os.CreateTemp(s.dir, ".state-*")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	err = json.NewEncoder(file).Encode(state)
	if err == nil {
		err = file.Sync()
	}
	closeErr := file.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	return os.Rename(file.Name(), path)
}

type snapshot struct {
	entry cacheEntry
	hint  uint64
}

func (s store) videos(ctx context.Context, id Identity, channel string, now time.Time) (snapshot, error) {
	var result snapshot
	err := s.update(ctx, id, now, func(state *diskState) bool {
		result = snapshot{state.Videos[channel], state.Invalidations[channel]}
		return false
	})
	return result, err
}

func (s store) saveVideo(ctx context.Context, id Identity, channel string, clock func() time.Time, prior snapshot, entry *cacheEntry, allowMissing bool) (bool, error) {
	applied := false
	err := s.update(ctx, id, clock(), func(state *diskState) bool {
		now := clock()
		current := state.Videos[channel]
		currentUsable := current.Hard.After(now)
		if currentUsable && current.Version != prior.entry.Version || !currentUsable && !allowMissing {
			return false
		}
		applied = true
		if entry == nil {
			delete(state.Videos, channel)
			return current.Version != 0
		}
		if state.Invalidations[channel] != prior.hint {
			entry.Soft = time.Time{}
		}
		state.Sequence++
		entry.Version = state.Sequence
		entry.Accessed = now
		state.Videos[channel] = *entry
		if len(state.Videos) > s.capacity {
			oldest := ""
			var used time.Time
			for key, value := range state.Videos {
				if key != channel && (oldest == "" || value.Accessed.Before(used)) {
					oldest, used = key, value.Accessed
				}
			}
			delete(state.Videos, oldest)
		}
		return true
	})
	return applied, err
}

func (s store) touchVideo(ctx context.Context, id Identity, channel string, now time.Time, entry cacheEntry) error {
	if now.Sub(entry.Accessed) < time.Minute {
		return nil
	}
	return s.update(ctx, id, now, func(state *diskState) bool {
		current := state.Videos[channel]
		if current.Version != entry.Version {
			return false
		}
		current.Accessed = now
		state.Videos[channel] = current
		return true
	})
}

func (s store) lockStream(id Identity) (*flock.Flock, error) {
	path := filepath.Join(s.dir, "stream-"+digest(id.EnvironmentID, id.AccountID, id.NotificationStreamID)+".lock")
	lock := flock.New(path, flock.SetPermissions(0600))
	ok, err := lock.TryLock()
	if err != nil || !ok {
		_ = lock.Close()
		if err != nil {
			return nil, sdkError("STORAGE_ERROR")
		}
		return nil, sdkError("STREAM_BUSY")
	}
	return lock, nil
}

func (s store) readStream(ctx context.Context, id Identity, now time.Time) (stream, error) {
	var result stream
	err := s.update(ctx, id, now, func(state *diskState) bool {
		result = state.Streams[id.NotificationStreamID]
		return false
	})
	return result, err
}

func (s store) saveStream(ctx context.Context, id Identity, now time.Time, cursor string, rebuild bool, anchor string) error {
	return s.update(ctx, id, now, func(state *diskState) bool {
		old := state.Streams[id.NotificationStreamID]
		old.Cursor, old.Rebuilding, old.Anchor = cursor, rebuild, anchor
		state.Streams[id.NotificationStreamID] = old
		return true
	})
}

func (s store) completeEvent(ctx context.Context, id Identity, now time.Time, cursor string, event Event, duplicate bool) error {
	return s.update(ctx, id, now, func(state *diskState) bool {
		current := state.Streams[id.NotificationStreamID]
		if current.Seen == nil {
			current.Seen = make(map[string]time.Time)
		}
		// History is bounded by the service's data-retention window.
		for eventID, completed := range current.Seen {
			if now.Sub(completed) > 31*24*time.Hour {
				delete(current.Seen, eventID)
			}
		}
		current.Seen[event.EventID] = now
		current.Cursor = cursor
		state.Streams[id.NotificationStreamID] = current
		if !duplicate && event.Type == ChannelListChanged {
			state.Sequence++
			state.Invalidations[event.ChannelID] = state.Sequence
			if entry, ok := state.Videos[event.ChannelID]; ok {
				entry.Soft = time.Time{}
				state.Videos[event.ChannelID] = entry
			}
		}
		return true
	})
}
