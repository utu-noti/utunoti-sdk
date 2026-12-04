<?php

declare(strict_types=1);

require dirname(__DIR__) . '/vendor/autoload.php';

use UtuNoti\ApiError;
use UtuNoti\Client;

function verify(bool $condition, string $message): void
{
    if (!$condition) {
        throw new RuntimeException($message);
    }
}

try {
    $channel = getenv('UTUNOTI_SMOKE_CHANNEL') ?: '';
    $client = new Client(
        getenv('UTUNOTI_BASE_URL') ?: '',
        getenv('UTUNOTI_API_KEY') ?: '',
        getenv('UTUNOTI_CACHE_DIR') ?: sys_get_temp_dir() . '/utunoti-php',
        (float)(getenv('UTUNOTI_REQUESTS_PER_SECOND') ?: 4),
    );
    $identity = $client->me();
    $before = $client->getAccountQuota();
    verify($client->resolveChannel($channel)['channel_id'] === $channel, 'resolve');
    verify($client->subscribe($channel)['channel_id'] === $channel, 'subscribe');
    for ($i = 0; $i < 6; $i++) {
        verify($client->listSubscriptions()[0]['channel_id'] === $channel, 'subscriptions');
    }
    $videos = $client->getVideos($channel);
    verify(!isset($videos['code']) && $videos['channel_id'] === $channel, 'videos');
    verify($client->getVideos($channel) === $videos, 'cached list');
    $after = $client->getAccountQuota();
    verify($after['used'] === $before['used'] + 1, 'only one successful cloud list uses quota');
    if (getenv('UTUNOTI_SMOKE_NOTIFY') === '1') {
        $ids = [];
        $deadline = hrtime(true) + 20_000_000_000;
        $client->watch(
            static function (array $event) use (&$ids): void {
                $ids[] = $event['event_id'];
            },
            static function () use (&$ids, $deadline): bool {
                return count($ids) >= 2 || hrtime(true) >= $deadline;
            },
        );
        verify($ids === ['smoke-publish', 'smoke-update'], 'notification delivery and replay deduplication');
    }
    $client->unsubscribe($channel);
    verify($client->listSubscriptions() === [], 'unsubscribe');
    echo json_encode(['sdk' => 'php', 'account' => $identity['account_id'], 'used' => $after['used']], JSON_THROW_ON_ERROR) . PHP_EOL;
} catch (ApiError $error) {
    fwrite(STDERR, $error->errorCode . PHP_EOL);
    exit(1);
}
