<?php

declare(strict_types=1);

require dirname(__DIR__) . '/vendor/autoload.php';

use UtuNoti\Store;

if (!isset($argv[1]) || !is_dir($argv[1])) {
    throw new RuntimeException('Pass a dedicated temporary directory.');
}

$first = new Store($argv[1]);
$other = new Store($argv[1]);
$now = microtime(true);
$revision = $first->revision('account', 'channel');
$other->invalidate('account', 'channel');
$first->save('account', 'channel', 'W/"before-hint"', $now + 60, $now + 600, '{}', $revision);
$entry = $first->lookup('account', 'channel', $now);
if ((float)$entry['soft'] !== 0.0) {
    throw new RuntimeException('A response received after a hint must preserve revalidation.');
}
if ($entry['etag'] !== 'W/"before-hint"') {
    throw new RuntimeException('Retain the previous validator for a conditional request.');
}

$first->save('account', 'channel', 'W/"current"', $now + 60, $now + 600, '{}', $first->revision('account', 'channel'));
if ((float)$other->lookup('account', 'channel', $now)['soft'] <= $now) {
    throw new RuntimeException('A subsequent revalidation should restore freshness.');
}
$first->deferLists('account', $now + 40);
$other->deferLists('account', $now + 1);
if ($other->retryAt('account') < $now + 39 || $other->retryAt('another-account') !== 0.0) {
    throw new RuntimeException('Share one cooldown per account and never shorten it.');
}
if ($first->lookup('account', 'channel', $now + 601) !== null) {
    throw new RuntimeException('Do not serve a cache entry after its hard expiration.');
}

echo "PASS PHP cache invalidation, hard expiry, and shared cooldown\n";
