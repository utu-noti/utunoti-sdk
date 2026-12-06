package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"os/signal"

	utunoti "github.com/utu-noti/utunoti-sdk/go"
)

const consumer = "video-worker"

func main() {
	if len(os.Args) != 2 || (os.Args[1] != "watch" && os.Args[1] != "pull") {
		log.Fatal("usage: go run ./examples/events watch|pull")
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if err := run(ctx, os.Args[1]); err != nil && !errors.Is(err, context.Canceled) {
		log.Fatal(err)
	}
}

func run(ctx context.Context, mode string) error {
	client, err := utunoti.New(utunoti.Options{})
	if err != nil {
		return err
	}
	defer client.Close()
	if mode == "watch" {
		return client.WatchWithOptions(ctx, utunoti.WatchOptions{
			ConsumerID: consumer,
			EventTypes: []string{utunoti.VideoPublished},
		}, func(_ context.Context, event utunoti.Event) error {
			return process(event)
		})
	}
	options := utunoti.PullEventsOptions{ConsumerID: consumer, Limit: 25}
	for {
		page, err := client.PullEvents(ctx, options)
		if err != nil {
			return err
		}
		if page.Gap != nil {
			log.Printf("Earlier event history is unavailable. Recovery starts at %s.", page.Gap.AvailableSince)
		}
		for _, event := range page.Events {
			if err := process(event); err != nil {
				return err
			}
		}
		if page.NextCursor != nil {
			if err := client.AckEvents(ctx, consumer, *page.NextCursor); err != nil {
				return err
			}
			options.Cursor = *page.NextCursor
		}
		if !page.HasMore {
			return nil
		}
	}
}

// Replace this with application work that is safe to repeat by EventID.
func process(event utunoti.Event) error {
	_, err := fmt.Printf("%s %s\n", event.Type, event.EventID)
	return err
}
