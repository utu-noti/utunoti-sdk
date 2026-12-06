<?php

declare(strict_types=1);

require dirname(__DIR__) . '/vendor/autoload.php';

use UtuNoti\ApiError;
use UtuNoti\Client;

function recoveryClient(): Client
{
    return new Client(
        getenv('UTUNOTI_BASE_URL') ?: '',
        getenv('UTUNOTI_API_KEY') ?: '',
        getenv('UTUNOTI_CACHE_DIR') ?: '',
        (float)(getenv('UTUNOTI_REQUESTS_PER_SECOND') ?: 100),
    );
}

function optionalEnv(string $key): ?string
{
    $value = getenv($key);
    return $value === false ? null : $value;
}

function watchFixture(): void
{
    $client = recoveryClient();
    $consumer = 'watch-test';
    $channel = 'UC0000000000000000000001';
    $client->getVideos($channel);
    $first = [];
    try {
        $client->watch(static function (array $event) use (&$first): void {
            $first[] = $event['event_id'];
            throw new RuntimeException('Retry this event');
        }, eventTypes: [Client::VIDEO_PUBLISHED], consumerId: $consumer);
        throw new LogicException('Watch returned after handler error');
    } catch (RuntimeException $failure) {
        if ($failure->getMessage() !== 'EVENT_HANDLER_FAILED' || $first !== ['retry']) {
            throw $failure;
        }
    }
    $second = [];
    try {
        recoveryClient()->watch(static function (array $event) use (&$second): void {
            $second[] = $event['event_id'];
        }, eventTypes: [Client::VIDEO_PUBLISHED, Client::VIDEO_UPDATED], consumerId: $consumer);
        throw new LogicException('Watch returned before fixture end');
    } catch (ApiError $end) {
        if ($end->errorCode !== 'PROTOCOL_ERROR' || $second !== ['retry', 'new-update']) {
            throw $end;
        }
    }
    $client->getVideos($channel);
    if (getenv('UTUNOTI_NAMED_WATCH') === '1') {
        foreach (['default', null] as $name) {
            $unfiltered = [];
            try {
                recoveryClient()->watch(static function (array $event) use (&$unfiltered): void {
                    $unfiltered[] = $event['event_id'];
                }, consumerId: $name);
                throw new LogicException('Watch returned before fixture end');
            } catch (ApiError $end) {
                if ($end->errorCode !== 'PROTOCOL_ERROR' || $unfiltered !== ['named-publish', 'named-update']) {
                    throw $end;
                }
            }
        }
    }
}

try {
    $consumer = optionalEnv('UTUNOTI_EVENT_CONSUMER') ?? 'default';
    $cursor = optionalEnv('UTUNOTI_EVENT_CURSOR');
    $typeNames = optionalEnv('UTUNOTI_EVENT_TYPES');
    $types = $typeNames === null ? null : ($typeNames === '' ? [] : explode(',', $typeNames));
    switch ($argv[1] ?? '') {
        case 'watch-fixture':
            watchFixture();
            break;
        case 'pull':
            $limit = optionalEnv('UTUNOTI_EVENT_LIMIT');
            $page = recoveryClient()->pullEvents(
                $types,
                $cursor,
                $limit === null ? null : (int)$limit,
                $consumer,
            );
            echo json_encode([
                'event_ids' => array_column($page['events'], 'event_id'),
                'next_cursor' => $page['next_cursor'],
                'has_more' => $page['has_more'],
                'gap' => $page['gap'],
            ], JSON_THROW_ON_ERROR), PHP_EOL;
            break;
        case 'configure':
            recoveryClient()->configureEventTypes($types ?? [], $consumer);
            echo '{"configured":true}', PHP_EOL;
            break;
        case 'ack':
            recoveryClient()->ackEvents($cursor ?? '', $consumer);
            echo '{"confirmed":true}', PHP_EOL;
            break;
        default:
            throw new InvalidArgumentException('Expected pull, configure, ack or watch-fixture');
    }
} catch (ApiError $failure) {
    fwrite(STDERR, $failure->errorCode . PHP_EOL);
    exit(1);
}
