# utu-noti PHP SDK

Requires PHP 8.2 or later, Composer, and the cURL, PDO, and PDO SQLite extensions. [Download the PHP SDK 0.1.0](https://github.com/utu-noti/utunoti-sdk/releases/download/v0.1.0/utunoti-php-0.1.0.zip) from GitHub Releases.

## Install

Extract the archive, open the `utunoti-php-0.1.0` directory, and run `composer install`. Load `vendor/autoload.php` from that directory in your application. When installing from source, run the same command in `php/`.

If Composer already manages your application, extract the SDK to `packages/utunoti-php-0.1.0` in your application and merge these settings into its `composer.json`.

```json
{
  "repositories": [
    {
      "type": "path",
      "url": "packages/utunoti-php-0.1.0",
      "options": {
        "versions": {"utunoti/sdk": "0.1.0"},
        "symlink": false
      }
    }
  ]
}
```

Run `composer require utunoti/sdk:0.1.0` to install it. Your application can load `UtuNoti\Client` through its existing Composer autoloader.

## Get started

Create an SDK key on your utu-noti account page. Store the key in your application's private configuration and specify the service URL and a writable local cache directory.

```php
use UtuNoti\Client;

$client = new Client($baseUrl, $apiKey, $localCacheDirectory);
$quota = $client->getAccountQuota();
echo $quota['remaining'], PHP_EOL;
$channel = $client->resolveChannel('@example');
$videos = $client->getVideos($channel['channel_id']);
if (($videos['code'] ?? null) === 'LIST_REFRESH_PENDING') {
    echo $videos['retry_at'], PHP_EOL;
}
```

- `me()` verifies the service environment and account. Use `subscribe()`, `listSubscriptions()`, and `unsubscribe()` to manage subscriptions. A quota query returns the current limit, usage, remaining requests, and UTC timestamps without consuming video list quota.
- The SDK defaults to 4 requests per second. Use the `requestsPerSecond` constructor argument to change it. Time spent waiting to send counts toward the deadline. PHP processes that share a cache directory use the same request pacing after identity verification for a given service environment and account. The service enforces the total quota across hosts.
- The SDK serves valid video lists from local SQLite and sends the ETag when revalidation is needed. After a `202`, it retries according to `retry_at` or `Retry-After`, up to three attempts. Retryable network failures and temporary `503` responses are also subject to the query deadline.
- Use `watch($handler, $shouldStop)` in a long-running CLI worker. After the handler returns successfully, the SDK saves the event ID and cursor and sends an ACK. It uses the saved cursor after disconnection and resynchronizes followed channel lists if that cursor expires. Keep handlers short. Queue longer work in the application so the worker can continue handling heartbeats.
- `ApiError` provides `errorCode`, HTTP `status`, and, where applicable, `retryAt` and the registration URL. Keep the key out of application output. Connections use HTTPS or WSS, and local loopback tests may use HTTP.

`examples/smoke.php` uses `UTUNOTI_BASE_URL`, `UTUNOTI_API_KEY`, `UTUNOTI_SMOKE_CHANNEL`, and `UTUNOTI_CACHE_DIR`. See the [shared SDK smoke tests](../README.md#test-the-sdk).
