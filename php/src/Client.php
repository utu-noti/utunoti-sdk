<?php

declare(strict_types=1);

namespace UtuNoti;

use WebSocket\Client as Socket;
use WebSocket\Configuration;
use WebSocket\Exception\ClientException;
use WebSocket\Exception\ConnectionClosedException;
use WebSocket\Exception\ConnectionFailureException;
use WebSocket\Exception\ConnectionTimeoutException;
use WebSocket\Exception\HandshakeException;
use WebSocket\Message\Close;
use WebSocket\Message\Text;
use WebSocket\Middleware\PingResponder;

final class Client
{
    private const MAX_BODY = 1048576;
    private const MAX_CATALOG_CURSOR_LENGTH = 12 * 1024;
    public const VIDEO_PUBLISHED = 'video.published';
    public const VIDEO_UPDATED = 'video.updated';
    private Store $store;
    private ?array $identity = null;
    private ?array $subscriptionSnapshot = null;
    /** @var array<string, ApiError> */
    private static array $minuteCooldowns = [];
    private string $account;
    private float $nextSend = 0;
    private readonly float $interval;
    private readonly string $base;

    public function __construct(
        string $baseUrl,
        private readonly string $apiKey,
        string $cacheDirectory,
        float $requestsPerSecond = 4,
        private readonly float $timeout = 30,
    ) {
        $parts = parse_url($baseUrl);
        $host = $parts['host'] ?? '';
        $scheme = $parts['scheme'] ?? '';
        $local = in_array(strtolower(trim($host, '[]')), ['127.0.0.1', 'localhost', '::1'], true);
        if ($host === '' || ($scheme !== 'https' && !($scheme === 'http' && $local))
            || array_diff(array_keys($parts), ['scheme', 'host', 'port', 'path'])
            || !in_array($parts['path'] ?? '', ['', '/'], true)
            || preg_match('/[\x00-\x20\x7f\\\\]/', $baseUrl)
            || preg_match('/[^\x21-\x7e]/', $apiKey)
            || !is_finite($requestsPerSecond) || $requestsPerSecond <= 0
            || !is_finite($timeout) || $timeout <= 0
        ) {
            throw new ApiError('INVALID_CONFIG');
        }
        $this->interval = 1 / $requestsPerSecond;
        if (!is_finite($this->interval)) {
            throw new ApiError('INVALID_CONFIG');
        }
        $this->base = rtrim($baseUrl, '/');
        $this->store = new Store($cacheDirectory);
        $this->account = hash('sha256', $this->base . "\0" . $apiKey);
    }

    public function me(): array
    {
        return $this->identify(self::monotonic() + $this->timeout);
    }

    private function identify(float $deadline): array
    {
        if ($this->identity === null) {
            $identity = $this->call('GET', '/v1/me', deadline: $deadline);
            foreach (['environment_id', 'account_id', 'notification_stream_id'] as $key) {
                self::required($identity, $key);
            }
            $this->account = hash('sha256', json_encode([$identity['environment_id'], $identity['account_id']], JSON_THROW_ON_ERROR));
            $this->identity = $identity;
        }
        return $this->identity;
    }

    public function getAccountQuota(): array
    {
        $quota = $this->call('GET', '/v1/usage');
        self::required($quota, 'phase');
        foreach (['window_start', 'reset_at', 'observed_at'] as $key) {
            if (self::utc($quota[$key] ?? null) === null) {
                throw new ApiError('PROTOCOL_ERROR', 200);
            }
        }
        foreach (['limit', 'used', 'remaining'] as $key) {
            $value = $quota[$key] ?? null;
            if (!is_int($value) || $value < 0) {
                throw new ApiError('PROTOCOL_ERROR', 200);
            }
        }
        return $quota;
    }

    public function resolveChannel(string $input): array
    {
        if (trim($input) === '' || ($this->apiKey !== '' && str_contains($input, $this->apiKey))) {
            throw new ApiError('INVALID_ARGUMENT');
        }
        return $this->channel($this->call('POST', '/v1/channels/resolve', ['input' => trim($input)]));
    }

    public function listSubscriptions(): array
    {
        $deadline = self::monotonic() + $this->timeout;
        $this->identify($deadline);
        $snapshot = $this->subscriptionSnapshot;
        $etag = $snapshot['etag'] ?? null;
        [$status, $headers, $raw] = $this->request('GET', '/v1/subscriptions', $deadline, null, $etag);
        if ($status === 304) {
            $returned = $headers['etag'] ?? $etag;
            if ($snapshot !== null && self::weakTag($returned) === self::weakTag($etag)) {
                return $snapshot['items'];
            }
            [$status, $headers, $raw] = $this->request('GET', '/v1/subscriptions', $deadline, null);
        }
        if ($status !== 200) {
            throw $status === 304 ? new ApiError('PROTOCOL_ERROR', 304) : $this->problem($status, $headers, $raw);
        }
        $items = array_map(fn (array $item) => $this->channel($item), self::items(self::decode($raw)));
        $etag = $headers['etag'] ?? null;
        $this->subscriptionSnapshot = self::validTag($etag) && ($this->apiKey === '' || !str_contains($etag, $this->apiKey))
            ? ['etag' => $etag, 'items' => $items] : null;
        return $items;
    }

    public function subscribe(string $channelId): array
    {
        self::validateChannel($channelId);
        return $this->channel($this->call('POST', '/v1/subscriptions', ['channel_id' => $channelId], [200, 201]));
    }

    public function unsubscribe(string $channelId): void
    {
        self::validateChannel($channelId);
        $this->call('DELETE', '/v1/subscriptions/' . $channelId, null, [204]);
    }

    /** Return the current list or a LIST_REFRESH_PENDING result with retry_at. */
    public function getVideos(string $channelId): array
    {
        self::validateChannel($channelId);
        $deadline = self::monotonic() + $this->timeout;
        $this->identify($deadline);
        // PHP calls are synchronous. The lock also coalesces simultaneous requests
        // from separate client instances using the same local cache directory.
        $lock = $this->store->lock($this->account . '-' . $channelId, 'videos');
        try {
            self::acquire($lock, $deadline);
            return $this->refresh($channelId, $deadline);
        } finally {
            fclose($lock);
        }
    }

    /**
     * Read up to 50 available videos directly from the service.
     * @return array{channel_id: string, items: list<array>, next_cursor: ?string, change_cursor: string, history_status: string}|array{code: 'LIST_REFRESH_PENDING', retry_at: string}
     */
    public function getVideoPage(string $channelId, ?string $cursor = null): array
    {
        self::validateChannel($channelId);
        $path = "/v1/channels/$channelId/videos/page" . ($cursor === null ? '' : $this->catalogQuery($cursor));
        $deadline = self::monotonic() + $this->timeout;
        $this->identify($deadline);
        [$status, $headers, $raw] = $this->request('GET', $path, $deadline, null);
        if ($status === 202) {
            $pending = self::decode($raw);
            if (($pending['code'] ?? null) !== 'LIST_REFRESH_PENDING') {
                throw new ApiError('PROTOCOL_ERROR', 202);
            }
            $retry = self::retryAt($headers, $pending) ?? microtime(true) + self::backoff(0);
            return ['code' => 'LIST_REFRESH_PENDING', 'retry_at' => gmdate('Y-m-d\TH:i:s\Z', (int)ceil($retry))];
        }
        if ($status !== 200) {
            throw $this->problem($status, $headers, $raw);
        }
        $page = $this->videoList(self::decode($raw), $channelId);
        if (count($page['items']) > 50 || !array_key_exists('next_cursor', $page)
            || ($page['next_cursor'] !== null && (!is_string($page['next_cursor']) || $page['next_cursor'] === ''))) {
            throw new ApiError('PROTOCOL_ERROR', 200);
        }
        self::required($page, 'change_cursor');
        self::required($page, 'history_status');
        return $page;
    }

    /**
     * Read catalog changes after a cursor returned by the service.
     * @return array{channel_id: string, items: list<array{sequence: string, video_id: string, operation: 'upsert'|'remove', reason: string, item: ?array}>, next_cursor: string, has_more: bool, refresh_required: bool}
     */
    public function getVideoChanges(string $channelId, string $cursor): array
    {
        self::validateChannel($channelId);
        $path = "/v1/channels/$channelId/video-changes" . $this->catalogQuery($cursor);
        $page = $this->call('GET', $path);
        $items = self::items($page);
        if (($page['channel_id'] ?? null) !== $channelId || count($items) > 50
            || !is_bool($page['has_more'] ?? null) || !is_bool($page['refresh_required'] ?? null)) {
            throw new ApiError('PROTOCOL_ERROR', 200);
        }
        self::required($page, 'next_cursor');
        foreach ($items as $change) {
            $id = self::required($change, 'video_id');
            self::required($change, 'reason');
            $operation = self::required($change, 'operation');
            if (self::sequence($change['sequence'] ?? null) === '0'
                || !array_key_exists('item', $change) || !in_array($operation, ['upsert', 'remove'], true)) {
                throw new ApiError('PROTOCOL_ERROR', 200);
            }
            $item = $change['item'];
            if ($operation === 'remove') {
                if ($item !== null) {
                    throw new ApiError('PROTOCOL_ERROR', 200);
                }
            } elseif (!is_array($item) || ($item['video_id'] ?? null) !== $id) {
                throw new ApiError('PROTOCOL_ERROR', 200);
            } else {
                self::validateVideo($item);
            }
        }
        return $page;
    }

    private function catalogQuery(string $cursor): string
    {
        if (strlen($cursor) > self::MAX_CATALOG_CURSOR_LENGTH) {
            throw new ApiError('INVALID_ARGUMENT');
        }
        $this->validateEventCursor($cursor);
        return '?cursor=' . rawurlencode($cursor);
    }

    private function refresh(string $channelId, float $deadline): array
    {
        $path = "/v1/channels/$channelId/videos";
        $cache = $this->store->lookup($this->account, $channelId, microtime(true));
        if ($cache !== null && $cache['soft'] > microtime(true)) {
            return $this->videoList(self::decode($cache['body']), $channelId);
        }
        for ($attempt = 0; $attempt < 3; $attempt++) {
            while (($delay = ($retryAt = $this->store->retryAt($this->account)) - microtime(true)) > 0) {
                if (!self::delay($delay, $deadline)) {
                    throw new ApiError('LIST_RATE_LIMIT', 403, $retryAt);
                }
            }
            $revision = $this->store->revision($this->account, $channelId);
            $etag = $cache !== null && $cache['hard'] > microtime(true) ? $cache['etag'] : null;
            try {
                [$status, $headers, $raw] = $this->request('GET', $path, $deadline, null, $etag);
            } catch (ApiError $error) {
                if ($error->errorCode !== 'NETWORK_ERROR' || $attempt === 2
                    || !self::delay(self::backoff($attempt), $deadline)) {
                    throw $error;
                }
                continue;
            }
            if ($status === 200) {
                $list = $this->videoList(self::decode($raw), $channelId);
                $hard = self::utc($headers['utunoti-data-expires-at'] ?? null);
                if ($hard !== null && $hard <= microtime(true)) {
                    $this->store->forget($this->account, $channelId);
                    throw new ApiError('PROTOCOL_ERROR', 200);
                }
                $this->saveList($channelId, $headers, $raw, null, null, $revision);
                return $list;
            }
            if ($status === 304) {
                $hard = isset($headers['utunoti-data-expires-at'])
                    ? self::utc($headers['utunoti-data-expires-at'])
                    : (float)($cache['hard'] ?? 0);
                if ($etag === null || $hard === null || min($hard, (float)$cache['hard']) <= microtime(true)) {
                    $cache = null;
                    continue;
                }
                $returned = $headers['etag'] ?? $etag;
                if (self::weakTag($returned) !== self::weakTag($etag)) {
                    throw new ApiError('PROTOCOL_ERROR', 304);
                }
                $list = $this->videoList(self::decode($cache['body']), $channelId);
                $this->saveList($channelId, $headers, $cache['body'], $hard, $etag, $revision);
                return $list;
            }
            if ($status === 202) {
                $pending = self::decode($raw);
                if (($pending['code'] ?? null) !== 'LIST_REFRESH_PENDING') {
                    throw new ApiError('PROTOCOL_ERROR', 202);
                }
                $retryAt = self::retryAt($headers, $pending) ?? microtime(true) + self::backoff($attempt);
                $pending = ['code' => 'LIST_REFRESH_PENDING', 'retry_at' => gmdate('Y-m-d\TH:i:s\Z', (int)ceil($retryAt))];
                if ($attempt === 2 || !self::delay($retryAt - microtime(true), $deadline)) {
                    return $pending;
                }
                continue;
            }
            $error = $this->problem($status, $headers, $raw);
            if ($error->errorCode === 'LIST_RATE_LIMIT' && $error->rateLimitScope !== 'account_minute') {
                $this->store->deferLists($this->account, $error->retryAt ?? microtime(true) + 1);
            }
            if ($status !== 503 || $attempt === 2
                || !self::delay(($error->retryAt ?? microtime(true) + self::backoff($attempt)) - microtime(true), $deadline)) {
                throw $error;
            }
        }
        throw new ApiError('PROTOCOL_ERROR');
    }

    /** Save the event types for a consumer, including consumers that only pull events. */
    public function configureEventTypes(array $eventTypes, string $consumerId = 'default'): void
    {
        $settings = $this->eventConsumer($consumerId, $eventTypes);
        $this->selectEvents($settings);
    }

    /**
     * Read up to 100 events without confirming them. A new query defaults to
     * published videos. An omitted selection continues the types in a page cursor.
     * An existing consumer's selection remains unchanged.
     *
     * @return array{events: list<array>, next_cursor: ?string, has_more: bool, gap: ?array}
     */
    public function pullEvents(
        ?array $eventTypes = null,
        ?string $cursor = null,
        ?int $limit = null,
        string $consumerId = 'default',
    ): array {
        $body = $this->eventConsumer($consumerId, $eventTypes);
        if ($cursor !== null) {
            $this->validateEventCursor($cursor);
            $body['cursor'] = $cursor;
        }
        if ($limit !== null) {
            if ($limit < 1 || $limit > 100) {
                throw new ApiError('INVALID_ARGUMENT');
            }
            $body['limit'] = $limit;
        }
        $page = $this->call('POST', '/v1/events/pull', $body);
        $events = $page['events'] ?? null;
        $next = $page['next_cursor'] ?? null;
        $gap = $page['gap'] ?? null;
        if (!is_array($events) || !array_is_list($events) || count($events) > ($limit ?? 100)
            || !is_bool($page['has_more'] ?? null)
            || !array_key_exists('next_cursor', $page)
            || ($next !== null && (!is_string($next) || $next === ''))
            || (($page['has_more'] || $events !== []) && $next === null)
            || !array_key_exists('gap', $page)
            || ($gap !== null && (!is_array($gap) || ($gap['reason'] ?? null) !== 'history_unavailable'
                || self::utc($gap['available_since'] ?? null) === null))
        ) {
            throw new ApiError('PROTOCOL_ERROR', 200);
        }
        foreach ($events as $event) {
            if (!is_array($event) || !in_array($event['type'] ?? null, [self::VIDEO_PUBLISHED, self::VIDEO_UPDATED], true)) {
                throw new ApiError('PROTOCOL_ERROR', 200);
            }
            self::required($event, 'event_id');
            self::validateChannel(self::required($event, 'channel_id'), 'PROTOCOL_ERROR');
        }
        return $page;
    }

    /** Confirm a page after completing it and all preceding pages. The same cursor can be retried. */
    public function ackEvents(string $cursor, string $consumerId = 'default'): void
    {
        $body = $this->eventConsumer($consumerId, null);
        $this->validateEventCursor($cursor);
        $body['cursor'] = $cursor;
        $result = $this->call('POST', '/v1/events/ack', $body);
        if (($result['confirmed'] ?? null) !== true) {
            throw new ApiError('PROTOCOL_ERROR', 200);
        }
    }

    private function eventConsumer(string $consumerId, ?array $eventTypes): array
    {
        if (!preg_match('/^[A-Za-z0-9._-]{1,64}$/D', $consumerId)
            || $this->eventArgumentContainsKey($consumerId)) {
            throw new ApiError('INVALID_ARGUMENT');
        }
        $body = ['consumer_id' => $consumerId];
        if ($eventTypes !== null) {
            if (!array_is_list($eventTypes)) {
                throw new ApiError('INVALID_ARGUMENT');
            }
            foreach ($eventTypes as $type) {
                if (!in_array($type, [self::VIDEO_PUBLISHED, self::VIDEO_UPDATED], true)) {
                    throw new ApiError('INVALID_ARGUMENT');
                }
            }
            $body['event_types'] = array_values(array_unique($eventTypes));
        }
        return $body;
    }

    /** @return array{array<string,string>, string} */
    private function selectEvents(array $settings): array
    {
        $response = $this->call('PUT', '/v1/events/consumer', $settings);
        $enabledAfter = $response['enabled_after'] ?? null;
        if (($response['consumer_id'] ?? null) !== $settings['consumer_id'] || !is_array($enabledAfter)
            || array_diff(array_keys($enabledAfter), $settings['event_types'])
            || array_diff($settings['event_types'], array_keys($enabledAfter))
        ) {
            throw new ApiError('PROTOCOL_ERROR', 200);
        }
        foreach ($enabledAfter as $sequence) {
            self::sequence($sequence);
        }
        return [$enabledAfter, self::required($response, 'resume_cursor')];
    }

    private function validateEventCursor(string $cursor): void
    {
        if ($cursor === '' || strlen($cursor) > self::MAX_BODY || $this->eventArgumentContainsKey($cursor)) {
            throw new ApiError('INVALID_ARGUMENT');
        }
    }

    private function eventArgumentContainsKey(string $value): bool
    {
        return $this->apiKey !== '' && ($value === $this->apiKey
            || (strlen($this->apiKey) >= 8 && str_contains($value, $this->apiKey)));
    }

    private static function sequence(mixed $value): string
    {
        if (!is_string($value) || !preg_match('/^(?:0|[1-9][0-9]{0,18})$/D', $value)) {
            throw new ApiError('PROTOCOL_ERROR');
        }
        return $value;
    }

    /** Run a blocking notification worker. Complete callbacks promptly to let it service heartbeat frames. */
    public function watch(
        callable $handler,
        ?callable $stop = null,
        ?array $eventTypes = null,
        ?string $consumerId = null,
    ): void {
        $legacy = $eventTypes === null && $consumerId === null;
        $consumerId ??= 'default';
        $settings = $legacy ? null : $this->eventConsumer($consumerId, $eventTypes);
        $identity = $this->me();
        $streamScope = hash('sha256', $this->account . "\0" . $identity['notification_stream_id']);
        $scope = $legacy ? $streamScope : hash('sha256', $streamScope . "\0" . $consumerId);
        $lock = $this->store->lock($streamScope, 'watch');
        if (!flock($lock, LOCK_EX | LOCK_NB)) {
            fclose($lock);
            throw new ApiError('STREAM_ALREADY_ACTIVE');
        }
        $attempt = 0;
        try {
            $enabledAfter = null;
            $registrationCursor = null;
            if ($eventTypes !== null && (!$stop || !$stop())) {
                [$enabledAfter, $registrationCursor] = $this->selectEvents($settings);
            }
            $rebuildAnchor = null;
            $rebuildPending = null;
            while (!$stop || !$stop()) {
                $config = new Configuration();
                $config->setTimeout(5);
                $config->setMaxReceivedFrameSize(self::MAX_BODY);
                $config->setMaxReceivedMessageSize(self::MAX_BODY);
                $socket = new Socket(preg_replace('/^http/', 'ws', $this->base) . '/v1/ws', $config);
                $socket->addHeader('Authorization', 'Bearer ' . $this->apiKey);
                $socket->addMiddleware(new PingResponder());
                $retryAt = null;
                try {
                    $this->pace(self::monotonic() + $this->timeout);
                    $socket->connect();
                    $stream = $this->store->stream($scope);
                    $resumeCursor = $stream['cursor'] ?? ($stream['rebuilding'] ? null : $registrationCursor);
                    self::frame($socket, ['type' => 'resume', 'cursor' => $resumeCursor]);
                    $ready = self::receive($socket, $stop);
                    if ($ready === null) {
                        return;
                    }
                    if (($ready['type'] ?? null) === 'resume_unavailable') {
                        $rebuildAnchor = $rebuildPending = null;
                        $this->store->invalidate($this->account);
                        $this->store->setStream($scope, null, true);
                        continue;
                    }
                    if (($ready['type'] ?? null) !== 'ready') {
                        throw new ApiError('PROTOCOL_ERROR');
                    }
                    $cursor = self::required($ready, 'cursor');
                    $rebuilding = (bool)$stream['rebuilding'];
                    $this->store->setStream($scope, $cursor, $rebuilding);
                    $buffer = new \SplQueue();
                    if ($rebuilding) {
                        if ($rebuildAnchor !== $cursor) {
                            $rebuildAnchor = $cursor;
                            $rebuildPending = null;
                        }
                        if (!$this->rebuildWhileConnected($socket, $rebuildPending, $buffer, $stop)) {
                            return;
                        }
                        $this->store->setStream($scope, $cursor, false);
                        $rebuildAnchor = $rebuildPending = null;
                    }
                    while (!$stop || !$stop()) {
                        $frame = $buffer->isEmpty() ? self::receive($socket, $stop) : $buffer->dequeue();
                        if ($frame === null) {
                            return;
                        }
                        $this->event($socket, $scope, $frame, $handler, $enabledAfter);
                        $attempt = 0;
                    }
                } catch (HandshakeException $failure) {
                    $response = $failure->getResponse();
                    if ($response !== null) {
                        $headers = array_map(static fn (array $values): string => implode(', ', $values), array_change_key_case($response->getHeaders()));
                        $error = $this->problem($response->getStatusCode(), $headers, (string)$response->getBody());
                        // The WebSocket handshake library may expose only the
                        // headers of rejected upgrades. The core adds Retry-After
                        // to transient 403 responses and omits it for permission failures.
                        if (!in_array($error->status, [429, 503], true)
                            && !($error->status === 403 && $error->retryAt !== null)) {
                            throw $error;
                        }
                        $retryAt = $error->retryAt;
                    }
                } catch (ClientException | ConnectionFailureException | ConnectionClosedException) {
                    // The saved cursor is the next connection's resume point.
                } finally {
                    $socket->disconnect();
                }
                self::pause(max(self::backoff($attempt++), ($retryAt ?? 0) - microtime(true)), $stop);
            }
        } finally {
            fclose($lock);
        }
    }

    private function rebuildWhileConnected(
        Socket $socket,
        ?array &$pending,
        \SplQueue $buffer,
        ?callable $stop,
    ): bool {
        $bufferBytes = 0;
        $lastFrame = self::monotonic();
        while (!$stop || !$stop()) {
            try {
                if (($cooldown = $this->activeMinuteCooldown()) !== null) {
                    throw $cooldown;
                }
                $this->rebuild($pending);
                return true;
            } catch (ApiError $failure) {
                if (!in_array($failure->errorCode, ['LIST_RATE_LIMIT', 'LIST_REFRESH_PENDING'], true)) {
                    throw $failure;
                }
                $retryAt = max(microtime(true) + 0.05, $failure->retryAt ?? microtime(true) + 1);
            }
            while (microtime(true) < $retryAt && (!$stop || !$stop())) {
                $message = self::receiveMessage($socket, $lastFrame);
                if ($message !== null) {
                    $content = $message->getContent();
                    $bufferBytes += strlen($content);
                    if ($bufferBytes > 4 * self::MAX_BODY || $buffer->count() >= 1000) {
                        throw new ConnectionClosedException();
                    }
                    $buffer->enqueue(self::decode($content));
                }
            }
        }
        return false;
    }

    private function rebuild(?array &$pending): void
    {
        $pending ??= array_column($this->listSubscriptions(), 'channel_id');
        foreach ($pending as $index => $channelId) {
            try {
                $result = $this->getVideos($channelId);
                if (($result['code'] ?? null) === 'LIST_REFRESH_PENDING') {
                    throw new ApiError('LIST_REFRESH_PENDING', 202, self::utc($result['retry_at']));
                }
            } catch (ApiError $failure) {
                if ($failure->errorCode !== 'CHANNEL_NOT_FOUND') {
                    throw $failure;
                }
            }
            unset($pending[$index]);
        }
    }

    private function event(
        Socket $socket,
        string $scope,
        array $frame,
        callable $handler,
        ?array $enabledAfter,
    ): void {
        $event = $frame['event'] ?? null;
        if (($frame['type'] ?? null) !== 'event' || !is_array($event)) {
            throw new ApiError('PROTOCOL_ERROR');
        }
        $cursor = self::required($frame, 'cursor');
        $id = self::required($event, 'event_id');
        $channel = self::required($event, 'channel_id');
        self::validateChannel($channel, 'PROTOCOL_ERROR');
        $kind = $event['type'] ?? null;
        if (!in_array($kind, [self::VIDEO_PUBLISHED, self::VIDEO_UPDATED, 'channel.list_changed'], true)) {
            throw new ApiError('PROTOCOL_ERROR');
        }
        $hint = $kind === 'channel.list_changed';
        $selected = !$hint;
        if ($selected && $enabledAfter !== null) {
            $sequence = self::sequence($frame['sequence'] ?? null);
            $boundary = $enabledAfter[$kind] ?? null;
            $selected = $boundary !== null && (strlen($sequence) > strlen($boundary)
                || (strlen($sequence) === strlen($boundary) && strcmp($sequence, $boundary) > 0));
        }
        if ($selected && !$this->store->seen($scope, $id)) {
            try {
                $handler($event);
            } catch (\Throwable $failure) {
                throw new \RuntimeException('EVENT_HANDLER_FAILED', 0, $failure);
            }
        }
        $this->store->complete($scope, $id, $cursor, $this->account, $hint ? $channel : null);
        self::frame($socket, ['type' => 'ack', 'cursor' => $cursor]);
    }

    private static function frame(Socket $socket, array $frame): void
    {
        $socket->text(json_encode($frame, JSON_THROW_ON_ERROR));
    }

    private static function receive(Socket $socket, ?callable $stop): ?array
    {
        $lastFrame = self::monotonic();
        while (!$stop || !$stop()) {
            if (($message = self::receiveMessage($socket, $lastFrame)) !== null) {
                return self::decode($message->getContent());
            }
        }
        return null;
    }

    private static function receiveMessage(Socket $socket, float &$lastFrame): ?Text
    {
        try {
            $message = $socket->receive();
        } catch (ConnectionTimeoutException) {
            if (self::monotonic() - $lastFrame > 40) {
                throw new ConnectionClosedException();
            }
            return null;
        }
        if ($message instanceof Close) {
            throw new ConnectionClosedException();
        }
        $lastFrame = self::monotonic();
        return $message instanceof Text ? $message : null;
    }

    private function call(
        string $method,
        string $path,
        ?array $body = null,
        array $expected = [200],
        ?float $deadline = null,
    ): array {
        if ($path !== '/v1/me') {
            $deadline ??= self::monotonic() + $this->timeout;
            $this->identify($deadline);
        }
        [$status, $headers, $raw] = $this->request($method, $path, $deadline ?? self::monotonic() + $this->timeout, $body);
        if (!in_array($status, $expected, true)) {
            throw $this->problem($status, $headers, $raw);
        }
        return $status === 204 ? [] : self::decode($raw);
    }

    private function request(string $method, string $path, float $deadline, ?array $body, ?string $etag = null): array
    {
        if ($path !== '/v1/me') {
            $cooldown = $this->activeMinuteCooldown();
            if ($cooldown !== null && !self::delay($cooldown->retryAt - microtime(true), $deadline)) {
                throw $cooldown;
            }
        }
        $this->pace($deadline);
        $remaining = (int)floor(($deadline - self::monotonic()) * 1000);
        if ($remaining <= 0) {
            throw new ApiError('TIMEOUT');
        }
        $headers = ['Accept: application/json'];
        if ($this->apiKey !== '') {
            $headers[] = 'Authorization: Bearer ' . $this->apiKey;
        }
        if (self::validTag($etag)) {
            $headers[] = 'If-None-Match: ' . $etag;
        }
        $responseHeaders = [];
        $raw = '';
        $tooLarge = false;
        $curl = curl_init($this->base . $path);
        $options = [
            CURLOPT_CUSTOMREQUEST => $method,
            CURLOPT_FOLLOWLOCATION => false,
            CURLOPT_PROXY => '',
            CURLOPT_TIMEOUT_MS => $remaining,
            CURLOPT_CONNECTTIMEOUT_MS => min(5000, $remaining),
            CURLOPT_NOSIGNAL => true,
            CURLOPT_ENCODING => '',
            CURLOPT_HEADERFUNCTION => static function ($curl, string $line) use (&$responseHeaders): int {
                if (str_starts_with($line, 'HTTP/')) {
                    $responseHeaders = [];
                } elseif (str_contains($line, ':')) {
                    [$key, $value] = explode(':', $line, 2);
                    $responseHeaders[strtolower(trim($key))] = trim($value);
                }
                return strlen($line);
            },
            CURLOPT_WRITEFUNCTION => static function ($curl, string $chunk) use (&$raw, &$tooLarge): int {
                if (strlen($raw) + strlen($chunk) > self::MAX_BODY) {
                    $tooLarge = true;
                    return 0;
                }
                $raw .= $chunk;
                return strlen($chunk);
            },
        ];
        if ($body !== null) {
            $headers[] = 'Content-Type: application/json';
            $options[CURLOPT_POSTFIELDS] = json_encode($body, JSON_THROW_ON_ERROR);
        }
        $options[CURLOPT_HTTPHEADER] = $headers;
        curl_setopt_array($curl, $options);
        try {
            $ok = curl_exec($curl);
            $status = curl_getinfo($curl, CURLINFO_RESPONSE_CODE);
            if ($tooLarge) {
                throw new ApiError('PROTOCOL_ERROR', $status);
            }
            if ($ok === false) {
                throw new ApiError(curl_errno($curl) === CURLE_OPERATION_TIMEDOUT ? 'TIMEOUT' : 'NETWORK_ERROR');
            }
            if ($status >= 300 && $status < 400 && $status !== 304) {
                throw new ApiError('REDIRECT_BLOCKED', $status);
            }
            return [$status, $responseHeaders, $raw];
        } finally {
            curl_close($curl);
        }
    }

    private function activeMinuteCooldown(): ?ApiError
    {
        $cooldown = self::$minuteCooldowns[$this->account] ?? null;
        return $cooldown !== null && $cooldown->retryAt > microtime(true) ? $cooldown : null;
    }

    private static function validTag(?string $etag): bool
    {
        return $etag !== null && preg_match('/^(?:W\/)?"[\x21\x23-\x7e]*"$/D', $etag) === 1;
    }

    private static function weakTag(string $etag): string
    {
        return str_starts_with($etag, 'W/') ? substr($etag, 2) : $etag;
    }

    private function pace(float $deadline): void
    {
        $lock = $this->store->lock($this->account, 'pace');
        try {
            self::acquire($lock, $deadline);
            $state = explode(' ', trim(stream_get_contents($lock, 128)));
            [$last, $gap] = count($state) === 2 ? array_map('floatval', $state) : [0, 0];
            $now = self::monotonic();
            // Monotonic timestamps from an earlier boot cannot govern a new boot.
            $shared = $last <= $now ? $last + $gap : 0;
            if (!self::delay(max($this->nextSend, $shared) - $now, $deadline)) {
                throw new ApiError('TIMEOUT');
            }
            $sent = self::monotonic();
            $this->nextSend = $sent + $this->interval;
            $state = "$sent {$this->interval}";
            rewind($lock);
            if (!ftruncate($lock, 0) || fwrite($lock, $state) !== strlen($state) || !fflush($lock)) {
                throw new ApiError('STORAGE_ERROR');
            }
        } finally {
            fclose($lock);
        }
    }

    private static function acquire($lock, float $deadline): void
    {
        while (!flock($lock, LOCK_EX | LOCK_NB)) {
            if (!self::delay(0.01, $deadline)) {
                throw new ApiError('TIMEOUT');
            }
        }
    }

    private function saveList(
        string $channelId,
        array $headers,
        string $raw,
        ?float $hard,
        ?string $etag,
        int $revision,
    ): void {
        $now = microtime(true);
        $hard = self::utc($headers['utunoti-data-expires-at'] ?? null) ?? $hard;
        $control = $headers['cache-control'] ?? '';
        if ($hard === null || $hard <= $now || preg_match('/(?:^|,)\s*no-store\b/i', $control)) {
            $this->store->forget($this->account, $channelId);
            return;
        }
        preg_match('/(?:^|,)\s*max-age=(\d+)/i', $control, $match);
        $age = max((int)($headers['age'] ?? 0), $now - (strtotime($headers['date'] ?? '') ?: $now));
        $maxAge = (int)($match[1] ?? 0);
        $soft = min($hard, $now + max(0, $maxAge - $age));
        $this->store->save($this->account, $channelId, $headers['etag'] ?? $etag, $soft, $hard, $raw, $revision);
    }

    private function problem(int $status, array $headers, string $raw): ApiError
    {
        $body = json_decode($raw, true);
        $body = is_array($body) ? $body : [];
        $code = $body['code'] ?? null;
        $code = is_string($code) && preg_match('/^[A-Z][A-Z0-9_]{0,63}$/D', $code) ? $code : 'HTTP_ERROR';
        $registration = null;
        if ($status === 401) {
            $this->identity = null;
            $this->subscriptionSnapshot = null;
            if ($this->apiKey === '') {
                $code = 'API_KEY_REQUIRED';
                $registration = $this->base . '/login';
            } elseif ($code === 'HTTP_ERROR') {
                $code = 'INVALID_API_KEY';
            }
        }
        $scope = $status === 403 && $code === 'LIST_RATE_LIMIT'
            && ($body['rate_limit_scope'] ?? null) === 'account_minute' ? 'account_minute' : null;
        $retryAt = ($scope === null ? null : self::utc($body['retry_at'] ?? null)) ?? self::retryAt($headers, $body);
        $error = new ApiError($code, $status, $retryAt, $registration, $scope);
        if ($scope !== null && $retryAt !== null && $this->identity !== null) {
            $now = microtime(true);
            self::$minuteCooldowns = array_filter(self::$minuteCooldowns, static fn (ApiError $entry) => $entry->retryAt > $now);
            if ($retryAt > (self::$minuteCooldowns[$this->account]->retryAt ?? $now)) {
                self::$minuteCooldowns[$this->account] = $error;
            }
        }
        return $error;
    }

    private static function retryAt(array $headers, array $body): ?float
    {
        $retry = self::utc($body['retry_at'] ?? null);
        $value = $headers['retry-after'] ?? '';
        $header = preg_match('/^\d+$/D', $value) ? microtime(true) + (int)$value : (strtotime($value) ?: null);
        return $header !== null ? max($header, $retry ?? 0) : $retry;
    }

    private static function utc(mixed $value): ?float
    {
        if (!is_string($value) || !preg_match('/^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d+)?(?:Z|\+00:00)$/D', $value)) {
            return null;
        }
        try {
            return (float)(new \DateTimeImmutable($value))->format('U.u');
        } catch (\Exception) {
            return null;
        }
    }

    private static function decode(string $raw): array
    {
        try {
            $body = json_decode($raw, true, 32, JSON_THROW_ON_ERROR);
        } catch (\JsonException) {
            throw new ApiError('PROTOCOL_ERROR');
        }
        if (!is_array($body) || ($body !== [] && array_is_list($body))) {
            throw new ApiError('PROTOCOL_ERROR');
        }
        return $body;
    }

    private static function required(array $body, string $field): string
    {
        if (!is_string($body[$field] ?? null) || $body[$field] === '') {
            throw new ApiError('PROTOCOL_ERROR');
        }
        return $body[$field];
    }

    private static function items(array $body): array
    {
        if (!isset($body['items']) || !is_array($body['items']) || !array_is_list($body['items'])) {
            throw new ApiError('PROTOCOL_ERROR');
        }
        foreach ($body['items'] as $item) {
            if (!is_array($item)) {
                throw new ApiError('PROTOCOL_ERROR');
            }
        }
        return $body['items'];
    }

    private static function validateChannel(string $id, string $code = 'INVALID_ARGUMENT'): void
    {
        if (!preg_match('/^UC[A-Za-z0-9_-]{22}$/D', $id)) {
            throw new ApiError($code);
        }
    }

    private function channel(array $item): array
    {
        self::validateChannel(self::required($item, 'channel_id'), 'PROTOCOL_ERROR');
        self::required($item, 'title');
        return $item;
    }

    private function videoList(array $body, string $channelId): array
    {
        if (($body['channel_id'] ?? null) !== $channelId) {
            throw new ApiError('PROTOCOL_ERROR');
        }
        foreach (self::items($body) as $video) {
            self::validateVideo($video);
        }
        return $body;
    }

    private static function validateVideo(array $video): void
    {
        self::required($video, 'video_id');
        self::required($video, 'title');
        self::required($video, 'url');
        if (self::utc($video['published_at'] ?? null) === null) {
            throw new ApiError('PROTOCOL_ERROR');
        }
    }

    private static function monotonic(): float
    {
        return hrtime(true) / 1e9;
    }

    private static function backoff(int $attempt): float
    {
        return min(15, 0.25 * 2 ** min($attempt, 6)) * random_int(600, 1000) / 1000;
    }

    private static function delay(float $seconds, float $deadline): bool
    {
        if (self::monotonic() + max(0, $seconds) >= $deadline) {
            return false;
        }
        if ($seconds > 0) {
            $whole = (int)$seconds;
            $nanos = (int)(($seconds - $whole) * 1e9);
            while (is_array($unslept = time_nanosleep($whole, $nanos))) {
                $whole = $unslept['seconds'];
                $nanos = $unslept['nanoseconds'];
            }
        }
        return true;
    }

    private static function pause(float $seconds, ?callable $stop): void
    {
        $deadline = self::monotonic() + $seconds;
        while ((!$stop || !$stop()) && ($remaining = $deadline - self::monotonic()) > 0) {
            usleep((int)(min(0.2, $remaining) * 1e6));
        }
    }
}
