// The smoke example reads a local fixture credential from the environment.
package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"sync"
	"time"

	utunoti "github.com/utu-noti/utunoti-sdk/go"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run() (outcome error) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	client, err := utunoti.New(utunoti.Options{})
	if err != nil {
		return err
	}
	defer client.Close()
	if os.Getenv("UTUNOTI_SMOKE_SUBSCRIPTION_CONTRACT") == "1" {
		return checkSubscriptionContract(ctx, client)
	}
	id, err := client.Me(ctx)
	if err != nil {
		var problem *utunoti.Error
		if errors.As(err, &problem) && problem.RegistrationURL != "" {
			fmt.Fprintln(os.Stderr, problem.RegistrationURL)
		}
		return err
	}
	fmt.Printf("account=%s environment=%s\n", id.AccountID, id.EnvironmentID)
	initial, err := client.GetAccountQuota(ctx)
	if err != nil {
		return err
	}
	input := os.Getenv("UTUNOTI_SMOKE_CHANNEL")
	if input == "" {
		input = "UC0000000000000000000001"
	}
	channel, err := client.ResolveChannel(ctx, input)
	if err != nil {
		return err
	}
	subs, err := client.ListSubscriptions(ctx)
	if err != nil {
		return err
	}
	alreadyFollowing := slices.ContainsFunc(subs, func(item utunoti.Subscription) bool {
		return item.ChannelID == channel.ChannelID
	})
	if _, err := client.Follow(ctx, channel.ChannelID); err != nil {
		return err
	}
	if !alreadyFollowing {
		defer func() {
			cleanup, stop := context.WithTimeout(context.Background(), 10*time.Second)
			defer stop()
			outcome = errors.Join(outcome, client.Unfollow(cleanup, channel.ChannelID))
		}()
	}
	if err := parallelReads(ctx, client, channel.ChannelID); err != nil {
		return err
	}
	videos, err := getVideos(ctx, client, channel.ChannelID)
	if err != nil {
		return err
	}
	if os.Getenv("UTUNOTI_SMOKE_NOTIFY") == "1" {
		if err := notifications(ctx, client); err != nil {
			return err
		}
	}
	quota, err := client.GetAccountQuota(ctx)
	if err != nil {
		return err
	}
	fmt.Printf("channel=%s videos=%d phase=%s used_before=%d used_after=%d remaining=%d\n",
		videos.ChannelID, len(videos.Items), quota.Phase, initial.Used, quota.Used, quota.Remaining)
	return nil
}

func checkSubscriptionContract(ctx context.Context, client *utunoti.Client) error {
	for i := 0; i < 3; i++ {
		items, err := client.ListSubscriptions(ctx)
		if err != nil {
			return err
		}
		if i < 2 && len(items) != 0 {
			return errors.New("smoke: expected no followed channels")
		}
		if i == 2 && (len(items) != 1 || items[0].ChannelID != os.Getenv("UTUNOTI_SMOKE_CHANNEL")) {
			return errors.New("smoke: missing externally followed channel")
		}
	}
	var retry time.Time
	for i := 0; i < 2; i++ {
		_, err := client.ListSubscriptions(ctx)
		var problem *utunoti.Error
		if !errors.As(err, &problem) || problem.Status != 403 || problem.Code != "LIST_RATE_LIMIT" ||
			!problem.RetryAt.After(time.Now()) || (!retry.IsZero() && !problem.RetryAt.Equal(retry)) {
			return fmt.Errorf("smoke: expected the account-minute retry time, got %v", err)
		}
		retry = problem.RetryAt
	}
	return nil
}

func parallelReads(ctx context.Context, client *utunoti.Client, channel string) error {
	var group sync.WaitGroup
	reads := 8
	if os.Getenv("UTUNOTI_SMOKE_REAL_CORE") == "1" {
		reads = 2
	}
	results := make(chan error, reads)
	for i := 0; i < cap(results); i++ {
		group.Add(1)
		go func(i int) {
			defer group.Done()
			if i%2 == 0 {
				_, err := client.GetAccountQuota(ctx)
				results <- err
				return
			}
			items, err := client.ListSubscriptions(ctx)
			if err == nil && !slices.ContainsFunc(items, func(item utunoti.Subscription) bool { return item.ChannelID == channel }) {
				err = errors.New("smoke: followed channel is absent")
			}
			results <- err
		}(i)
	}
	group.Wait()
	close(results)
	var failures error
	for err := range results {
		failures = errors.Join(failures, err)
	}
	return failures
}

func getVideos(ctx context.Context, client *utunoti.Client, channel string) (utunoti.VideoList, error) {
	for {
		list, err := client.GetVideos(ctx, channel)
		var pending *utunoti.RefreshPending
		if !errors.As(err, &pending) {
			return list, err
		}
		timer := time.NewTimer(max(time.Until(pending.RetryAt), time.Second))
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return utunoti.VideoList{}, ctx.Err()
		}
	}
}

func notifications(ctx context.Context, client *utunoti.Client) error {
	ctx, stop := context.WithTimeout(ctx, 25*time.Second)
	defer stop()
	events := make(chan string, 4)
	watcher := make(chan error, 1)
	go func() {
		watcher <- client.Watch(ctx, func(ctx context.Context, event utunoti.Event) error {
			select {
			case events <- event.EventID:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})
	}()
	for _, expected := range []string{"smoke-publish", "smoke-update"} {
		select {
		case event := <-events:
			if event != expected {
				return errors.New("smoke: unexpected notification sequence")
			}
			fmt.Printf("event=%s\n", event)
		case err := <-watcher:
			return err
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	timer := time.NewTimer(350 * time.Millisecond)
	defer timer.Stop()
	select {
	case <-events:
		return errors.New("smoke: unexpected additional notification")
	case err := <-watcher:
		return err
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		stop()
	}
	if err := <-watcher; !errors.Is(err, context.Canceled) {
		return err
	}
	return nil
}
