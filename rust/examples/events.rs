use std::io::{self, Write};

use utunoti_sdk::{Client, Event, EventKind, PullEventsOptions, WatchOptions};

const CONSUMER: &str = "video-worker";

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mode = std::env::args().nth(1).unwrap_or_default();
    if !matches!(mode.as_str(), "watch" | "pull") {
        return Err("usage: cargo run --example events -- watch|pull".into());
    }
    let client = Client::builder().build()?;
    if mode == "watch" {
        client
            .watch_with_options(
                WatchOptions {
                    consumer_id: Some(CONSUMER.into()),
                    event_types: Some(vec![EventKind::VideoPublished]),
                },
                |event| async move { process(&event) },
            )
            .await?;
        return Ok(());
    }

    let mut options = PullEventsOptions {
        consumer_id: Some(CONSUMER.into()),
        limit: Some(25),
        ..Default::default()
    };
    loop {
        let page = client.pull_events(options.clone()).await?;
        if let Some(gap) = page.gap {
            eprintln!(
                "Earlier event history is unavailable. Recovery starts at {}.",
                gap.available_since
            );
        }
        for event in &page.events {
            process(event)?;
        }
        if let Some(cursor) = page.next_cursor {
            client.ack_events(Some(CONSUMER), &cursor).await?;
            options.cursor = Some(cursor);
        }
        if !page.has_more {
            break;
        }
    }
    Ok(())
}

// Replace this with application work that is safe to repeat by event_id.
fn process(event: &Event) -> io::Result<()> {
    writeln!(io::stdout().lock(), "{:?} {}", event.kind, event.event_id)
}
