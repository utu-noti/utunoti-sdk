use std::error::Error;
use std::time::Duration;

use futures_util::future::try_join_all;
use tokio::time::{sleep, timeout};
use utunoti_sdk::{Client, Event, Videos};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let channel = std::env::var("UTUNOTI_SMOKE_CHANNEL")?;
    let client = Client::from_env()?;
    if std::env::var("UTUNOTI_SMOKE_SUBSCRIPTION_CONTRACT").as_deref() == Ok("1") {
        return check_subscription_contract(&client, &channel).await;
    }
    let identity = client.me().await?;
    assert!(!identity.notification_stream_id.is_empty());
    let baseline = client.get_account_quota().await?;
    assert_eq!(client.resolve_channel(&channel).await?.channel_id, channel);

    let already_followed = client
        .list_subscriptions()
        .await?
        .iter()
        .any(|item| item.channel_id == channel);
    assert_eq!(client.subscribe(&channel).await?.channel_id, channel);
    let result = check_subscription(&client, &channel, baseline.used).await;
    if !already_followed {
        client.unsubscribe(&channel).await?;
        assert!(
            client
                .list_subscriptions()
                .await?
                .iter()
                .all(|item| item.channel_id != channel)
        );
    }
    result?;
    println!("PASS Rust SDK identity, quota, resolve, follow, pacing and videos");
    Ok(())
}

async fn check_subscription_contract(client: &Client, channel: &str) -> Result<(), Box<dyn Error>> {
    assert!(client.list_subscriptions().await?.is_empty());
    assert!(client.list_subscriptions().await?.is_empty());
    let subscriptions = client.list_subscriptions().await?;
    assert_eq!(subscriptions.len(), 1);
    assert_eq!(subscriptions[0].channel_id, channel);
    let mut retry_at = None;
    for _ in 0..2 {
        let error = client.list_subscriptions().await.unwrap_err();
        assert_eq!(error.status, Some(403));
        assert_eq!(error.code, "LIST_RATE_LIMIT");
        let retry = error.retry_at.expect("missing retry time");
        assert!(retry > chrono::Utc::now());
        assert!(retry_at.is_none_or(|previous| retry == previous));
        retry_at = Some(retry);
    }
    Ok(())
}

async fn check_subscription(
    client: &Client,
    channel: &str,
    used: u64,
) -> Result<(), Box<dyn Error>> {
    let reads = if std::env::var("UTUNOTI_SMOKE_REAL_CORE").as_deref() == Ok("1") {
        1
    } else {
        6
    };
    let subscriptions = try_join_all((0..reads).map(|_| client.list_subscriptions())).await?;
    assert!(
        subscriptions
            .iter()
            .all(|items| items.iter().any(|item| item.channel_id == channel))
    );
    let videos = timeout(Duration::from_secs(20), async {
        loop {
            match client.get_videos(channel).await? {
                Videos::Ready(videos) => return Ok::<_, utunoti_sdk::Error>(videos),
                Videos::Pending(pending) => {
                    sleep(
                        (pending.retry_at - chrono::Utc::now())
                            .to_std()
                            .unwrap_or_default(),
                    )
                    .await;
                }
            }
        }
    })
    .await??;
    assert_eq!(videos.channel_id, channel);
    assert!(!videos.items.is_empty());
    assert_eq!(client.get_videos(channel).await?, Videos::Ready(videos));
    assert_eq!(client.get_account_quota().await?.used, used + 1);

    if std::env::var("UTUNOTI_SMOKE_NOTIFY").as_deref() == Ok("1") {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let watch = client.watch(|event: Event| {
            let tx = tx.clone();
            async move { tx.send(event.event_id) }
        });
        let check = async {
            let first = rx.recv().await;
            let second = rx.recv().await;
            assert_eq!(first.as_deref(), Some("smoke-publish"));
            assert_eq!(second.as_deref(), Some("smoke-update"));
            // Let the callback return and the SDK save the cursor and send its ACK.
            sleep(Duration::from_millis(120)).await;
            assert!(rx.try_recv().is_err());
        };
        timeout(Duration::from_secs(20), async {
            tokio::select! {
                result = watch => result,
                () = check => Ok(())
            }
        })
        .await??;
        println!("PASS Rust SDK WebSocket reconnect and duplicate suppression");
    }
    Ok(())
}
