<?php

declare(strict_types=1);

require dirname(__DIR__) . '/vendor/autoload.php';

use UtuNoti\Client;

$client = new Client(
    getenv('UTUNOTI_BASE_URL') ?: '',
    getenv('UTUNOTI_API_KEY') ?: '',
    getenv('UTUNOTI_CACHE_DIR') ?: sys_get_temp_dir() . '/utunoti-php',
);
$consumer = 'video-worker';
$types = [Client::VIDEO_PUBLISHED, Client::VIDEO_UPDATED];
$handle = static function (array $event): void {
    // Replace this with durable processing, deduplicated by event_id.
    echo $event['event_id'], PHP_EOL;
};

switch ($argv[1] ?? 'pull') {
    case 'watch':
        $client->watch($handle, eventTypes: $types, consumerId: $consumer);
        break;
    case 'pull':
        $cursor = null;
        do {
            $page = $client->pullEvents($types, $cursor, 50, $consumer);
            if ($page['gap'] !== null) {
                fwrite(STDERR, 'History available since ' . $page['gap']['available_since'] . PHP_EOL);
            }
            foreach ($page['events'] as $event) {
                $handle($event);
            }
            $cursor = $page['next_cursor'];
            if ($cursor !== null) {
                $client->ackEvents($cursor, $consumer);
            }
        } while ($page['has_more']);
        break;
    default:
        throw new InvalidArgumentException('Expected pull or watch');
}
