<?php

declare(strict_types=1);

use Componenta\RateLimiter\{BucketKey, RateLimitBatch, RateLimitCharge};
use Componenta\RateLimiter\Exception\UnsupportedPolicyException;
use Componenta\RateLimiter\Policy\FixedWindowPolicy;
use Componenta\RateLimiter\Redis\{RedisAtomicBackend, RedisBackend};
use Componenta\Redis\RedisKeyspace;
use Componenta\Redis\RedisHashSlot;
use Componenta\Redis\Transport\RedisSocketExecutor;

test('real three-primary cluster routes across slots and shares same-slot atomic quota', function (): void {
    $configured = getenv('REDIS_CLUSTER_NODES');
    if ($configured === false || $configured === '') {
        test()->markTestSkipped('Set REDIS_CLUSTER_NODES to three advertised primary endpoints.');
    }
    $nodes = explode(',', $configured);
    $executor = new RedisSocketExecutor($nodes[0], cluster: true, clusterNodes: $nodes);
    $other = new RedisSocketExecutor($nodes[count($nodes)-1], cluster: true, clusterNodes: $nodes);
    $prefix = 'cluster:' . bin2hex(random_bytes(8));
    $space = new RedisKeyspace($prefix);
    $first = new RedisBackend($executor,$space);
    $second = new RedisAtomicBackend($other,$space);
    $policy = new FixedWindowPolicy(3,60000);
    // The test workflow creates three primaries with these slot ranges.
    $keys = [];
    for ($i=0; $i<1000 && count($keys)<3; ++$i) {
        $key = BucketKey::from('cluster', (string) $i);
        $slot = RedisHashSlot::of($space->key($key->digest));
        $range = $slot<=5460 ? 0 : ($slot<=10922 ? 1 : 2);
        $keys[$range] = $key;
    }
    expect(count($keys))->toBe(3);
    try {
        foreach ($keys as $key) {
            expect($first->consume($key,$policy,2)->accepted)->toBeTrue();
            expect($second->inspect($key,$policy)->remaining)->toBe(1);
        }
        // A non-cluster executor connected to the wrong real primary
        // receives a server-side MOVED rejection. It must not debit quota
        // or misclassify the rejection as an uncertain mutation.
        $standalone = new RedisBackend(new RedisSocketExecutor($nodes[0]), $space);
        expect(fn () => $standalone->consume($keys[1], $policy, 1))
            ->toThrow(\Componenta\RateLimiter\Exception\BackendFailureException::class, 'Redis Cluster redirect requires cluster mode.');
        expect($second->inspect($keys[1], $policy)->remaining)->toBe(1);
        expect(fn () => $second->consumeMany(new RateLimitBatch(
            new RateLimitCharge($keys[0],$policy),
            new RateLimitCharge($keys[1],$policy),
        )))->toThrow(UnsupportedPolicyException::class);
        expect($first->inspect($keys[0],$policy)->remaining)->toBe(1);
        expect($first->inspect($keys[1],$policy)->remaining)->toBe(1);
    } finally {
        foreach ($keys as $key) {
            $first->reset($key,$policy);
        }
    }

    $tagged = new RedisKeyspace($prefix,'atomic');
    $batchBackend = new RedisAtomicBackend($executor,$tagged);
    $single = new RedisBackend($other,$tagged);
    $a=RateLimitCharge::from('cluster','a',new FixedWindowPolicy(2,60000));
    $b=RateLimitCharge::from('cluster','b',new FixedWindowPolicy(1,60000));
    try {
        expect($batchBackend->consumeMany(new RateLimitBatch($a,$b))->accepted)->toBeTrue();
        expect($single->inspect($a->key,$a->policy)->remaining)->toBe(1);
        expect($batchBackend->consumeMany(new RateLimitBatch($a,$b))->accepted)->toBeFalse();
        expect($single->inspect($a->key,$a->policy)->remaining)->toBe(1);
        expect($single->inspect($b->key,$b->policy)->remaining)->toBe(0);
    } finally {
        $single->reset($a->key,$a->policy);
        $single->reset($b->key,$b->policy);
    }
});


test('distinct hash materials with the same slot can commit and deny a real atomic Cluster batch', function (): void {
    $configured = getenv('REDIS_CLUSTER_NODES');
    if ($configured === false || $configured === '') {
        test()->markTestSkipped('Requires a real Redis Cluster.');
    }
    $nodes = explode(',', $configured);
    $space = new RedisKeyspace('collision:' . bin2hex(random_bytes(12)));
    $seen = [];
    $pair = [];
    $slot = null;
    // A collision is guaranteed by the finite 16384-slot domain. There
    // are no hash tags in these keys. Skip the migration-test slot so
    // this fixture does not depend on the resharding test's order.
    $migration = RedisHashSlot::of('{migration-test}');
    for ($i = 0; $i <= 16384; ++$i) {
        $key = BucketKey::from('collision', (string) $i);
        $candidate = RedisHashSlot::of($space->key($key->digest));
        if ($candidate === $migration) {
            // Reserve the one omitted slot in the collision search below.
            continue;
        }
        if (isset($seen[$candidate])) {
            $pair = [$seen[$candidate], $key];
            $slot = $candidate;
            break;
        }
        $seen[$candidate] = $key;
    }
    // Skipping a slot removes the strict pigeonhole guarantee for this
    // particular sample; continue a bounded search if necessary.
    if ($pair === []) {
        for ($i = 16385; $i < 32768; ++$i) {
            $key = BucketKey::from('collision', (string) $i);
            $candidate = RedisHashSlot::of($space->key($key->digest));
            if ($candidate === $migration) {
                continue;
            }
            if (isset($seen[$candidate])) {
                $pair = [$seen[$candidate], $key];
                $slot = $candidate;
                break;
            }
            $seen[$candidate] = $key;
        }
    }
    if ($slot === null || count($pair) !== 2) {
        throw new RuntimeException('Cannot construct a distinct-material slot collision.');
    }
    [$a, $b] = $pair;
    $keys = [$space->key($a->digest), $space->key($b->digest)];
    expect($keys[0])->not->toBe($keys[1]);
    expect(RedisHashSlot::common(...$keys))->toBe($slot);
    // Verify the collision with the actual server, not just the PHP CRC.
    $owner = $slot <= 5460 ? 0 : ($slot <= 10922 ? 1 : 2);
    $primary = new \Componenta\Redis\Transport\Internal\RespConnection('tcp://' . $nodes[$owner], 1.0, 2.0);
    try {
        foreach ($keys as $key) {
            expect($primary->request(['CLUSTER', 'KEYSLOT', $key]))->toBe($slot);
        }
    } finally {
        $primary->close();
    }

    // Start from another primary: the actual redirect must still validate
    // every member, despite the different hash materials.
    $executor = new RedisSocketExecutor($nodes[($owner + 1) % 3], cluster: true, clusterNodes: $nodes);
    $backend = new RedisAtomicBackend($executor, $space);
    $observer = new RedisBackend(new RedisSocketExecutor($nodes[$owner]), $space);
    $policy = new FixedWindowPolicy(3, 60_000);
    $batch = new RateLimitBatch(new RateLimitCharge($a, $policy, 2), new RateLimitCharge($b, $policy, 1));
    try {
        $accepted = $backend->consumeMany($batch);
        expect($accepted->accepted)->toBeTrue();
        expect(array_map(static fn ($s): int => $s->remaining, $accepted->snapshots))->toBe([1, 2]);
        expect($observer->inspect($a, $policy)->remaining)->toBe(1);
        expect($observer->inspect($b, $policy)->remaining)->toBe(2);

        $denied = $backend->consumeMany($batch);
        expect($denied->accepted)->toBeFalse();
        expect(array_map(static fn ($s): int => $s->remaining, $denied->snapshots))->toBe([1, 2]);
        expect($observer->inspect($a, $policy)->remaining)->toBe(1);
        expect($observer->inspect($b, $policy)->remaining)->toBe(2);
    } finally {
        $backend->reset($a, $policy);
        $backend->reset($b, $policy);
        $executor->close();
    }
});


test('resharding uses ASK without caching a temporary owner and rejects split batches', function (): void {
    $configured = getenv('REDIS_CLUSTER_NODES');
    if ($configured === false || $configured === '' || getenv('REDIS_TEST_ADMIN') !== '1') {
        test()->markTestSkipped('Requires a disposable three-node cluster with admin tests enabled.');
    }
    $nodes = explode(',', $configured);
    $space = new RedisKeyspace('migration:' . bin2hex(random_bytes(8)), 'migration-test');
    $policy = new FixedWindowPolicy(4,60000);
    $a=RateLimitCharge::from('migration','a',$policy);
    $b=RateLimitCharge::from('migration','b',$policy);
    $slot=RedisHashSlot::of($space->key($a->key->digest));
    $sourceIndex=$slot<=5460 ? 0 : ($slot<=10922 ? 1 : 2);
    $destinationIndex=($sourceIndex+1)%3;
    $sourceNode=$nodes[$sourceIndex];
    $destinationNode=$nodes[$destinationIndex];
    $source=new \Componenta\Redis\Transport\Internal\RespConnection('tcp://' . $sourceNode,1.0,2.0);
    $destination=new \Componenta\Redis\Transport\Internal\RespConnection('tcp://' . $destinationNode,1.0,2.0);
    $sourceId=$source->request(['CLUSTER','MYID']);
    $destinationId=$destination->request(['CLUSTER','MYID']);
    expect(is_string($sourceId) && strlen($sourceId)===40)->toBeTrue();
    expect(is_string($destinationId) && strlen($destinationId)===40)->toBeTrue();
    $executor=new RedisSocketExecutor($sourceNode, cluster:true, clusterNodes:$nodes);
    $backend=new RedisAtomicBackend($executor,$space);
    expect($backend->consume($a->key,$policy,1)->accepted)->toBeTrue();
    expect($destination->request(['CLUSTER','SETSLOT',(string)$slot,'IMPORTING',$sourceId]))->toBe('OK');
    expect($source->request(['CLUSTER','SETSLOT',(string)$slot,'MIGRATING',$destinationId]))->toBe('OK');

    // With one present and one absent key, the cluster refuses a multi-key
    // command while migration is active. No debit is permitted.
    expect(fn()=> $backend->consumeMany(new RateLimitBatch($a,$b)))
        ->toThrow(\Componenta\RateLimiter\Exception\BackendFailureException::class);
    expect($backend->inspect($a->key,$policy)->remaining)->toBe(3);
    $standalone = new RedisBackend(new RedisSocketExecutor($sourceNode), $space);
    expect(fn () => $standalone->consume($b->key, $policy, 1))
        ->toThrow(\Componenta\RateLimiter\Exception\BackendFailureException::class, 'Redis Cluster redirect requires cluster mode.');
    expect($backend->inspect($b->key, $policy)->remaining)->toBe(4);
    // Missing key routes via ASK to destination; subsequent existing key
    // must continue to be handled by the source, not a cached ASK owner.
    expect($backend->consume($b->key,$policy,1)->accepted)->toBeTrue();
    expect($backend->consume($a->key,$policy,1)->accepted)->toBeTrue();
    expect($backend->inspect($a->key,$policy)->remaining)->toBe(2);
    expect($backend->inspect($b->key,$policy)->remaining)->toBe(3);

    $colon=strrpos($destinationNode,':');
    $host=substr($destinationNode,0,$colon);
    $port=substr($destinationNode,$colon+1);
    expect($source->request(['MIGRATE',$host,$port,$space->key($a->key->digest),'0','2000','REPLACE']))->toBe('OK');
    foreach ([$destinationIndex,$sourceIndex,3-$destinationIndex-$sourceIndex] as $index) {
        $admin=new \Componenta\Redis\Transport\Internal\RespConnection('tcp://' . $nodes[$index],1.0,2.0);
        expect($admin->request(['CLUSTER','SETSLOT',(string)$slot,'NODE',$destinationId]))->toBe('OK');
    }
    try {
        expect($backend->consumeMany(new RateLimitBatch($a,$b))->accepted)->toBeTrue();
        expect($backend->inspect($a->key,$policy)->remaining)->toBe(1);
        expect($backend->inspect($b->key,$policy)->remaining)->toBe(2);
    } finally {
        $backend->reset($a->key,$policy);
        $backend->reset($b->key,$policy);
    }
});


test('cluster slot calculation agrees with the actual Redis server for binary and malformed hash tags', function (): void {
    $configured = getenv('REDIS_CLUSTER_NODES');
    if ($configured === false || $configured === '') {
        test()->markTestSkipped('Requires a real Redis Cluster.');
    }
    $node = explode(',', $configured)[0];
    $connection = new \Componenta\Redis\Transport\Internal\RespConnection('tcp://' . $node, 1.0, 2.0);
    $keys = ['', '{', '}', '{}', '{}{later}', '{tag}{second}', '{{tag}}',
        'prefix{tag', 'prefix}suffix{tag}', "prefix{\0\xff}suffix", "prefix\0\xff",
        '{x}{', '{x}{y}', 'x{{}y}z', '123456789'];
    $random = new Random\Randomizer(new Random\Engine\Mt19937(617787));
    for ($i = 0; $i < 192; ++$i) {
        $raw = $random->getBytes($random->getInt(1, 512));
        $keys[] = match ($i % 3) {
            0 => $raw,
            1 => 'prefix{' . $raw . '}suffix',
            2 => '{}{' . $raw . '}',
        };
    }
    try {
        foreach ($keys as $key) {
            expect(RedisHashSlot::of($key))->toBe($connection->request(['CLUSTER', 'KEYSLOT', $key]));
        }
    } finally {
        $connection->close();
    }
});
