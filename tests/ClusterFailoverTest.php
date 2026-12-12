<?php

declare(strict_types=1);

use Componenta\RateLimiter\{RateLimitBatch, RateLimitCharge};
use Componenta\RateLimiter\Exception\BackendFailureException;
use Componenta\RateLimiter\Policy\FixedWindowPolicy;
use Componenta\RateLimiter\Redis\RedisAtomicBackend;
use Componenta\Redis\RedisKeyspace;
use Componenta\Redis\Transport\Internal\RespConnection;
use Componenta\Redis\Transport\RedisSocketExecutor;
use Componenta\RateLimiter\Tests\TestClock;

require_once __DIR__ . '/Support/ControlledRedisClock.php';

test('automatic cluster failover recovers a warm executor without replaying quota mutations', function (): void {
    $configured = getenv('REDIS_FAILOVER_NODES');
    if ($configured === false || $configured === '' || getenv('REDIS_TEST_ADMIN') !== '1') {
        test()->markTestSkipped('Requires a disposable six-node Redis cluster with explicit destructive-test opt-in.');
    }
    $nodes = explode(',', $configured);
    expect(count($nodes))->toBe(6);
    $clock = new TestClock();
    $clock->ms = (int) (microtime(true) * 1000) + 600000;
    $executor = new RedisSocketExecutor($nodes[0], cluster: true, clusterNodes: $nodes);
    $space = new RedisKeyspace('failover:' . bin2hex(random_bytes(12)), 'failover');
    $backend = new RedisAtomicBackend(new ControlledRedisClock($executor, $clock), $space);
    $a = RateLimitCharge::from('failover', 'a', new FixedWindowPolicy(4, 60000), 2);
    $b = RateLimitCharge::from('failover', 'b', new FixedWindowPolicy(6, 60000), 3);
    $batch = new RateLimitBatch($a, $b);
    $keys = [$space->key($a->key->digest), $space->key($b->key->digest)];

    // Do not assume a particular slot allocation or replica pairing from
    // redis-cli --cluster create. Find the actual owner by reading the key
    // without enabling READONLY on each independent admin connection.
    expect($backend->consumeMany($batch)->accepted)->toBeTrue();
    $primaryNode = null;
    $primary = null;
    $records = null;
    $recovered = false;
    $capture = static function (RespConnection $connection) use ($keys): array {
        $state = [];
        foreach ($keys as $key) {
            $raw = $connection->request(['GET', $key]);
            // During initial replica synchronization an absent key has a
            // negative PEXPIRETIME. The narrow rate-limiter RESP protocol
            // intentionally accepts only nonnegative integer results.
            $state[] = $raw;
            $state[] = is_string($raw) ? $connection->request(['PEXPIRETIME', $key]) : null;
        }
        return $state;
    };
    try {
        foreach ($nodes as $node) {
            $candidate = new RespConnection('tcp://' . $node, 1.0, 2.0);
            $state = $capture($candidate);
            if (is_string($state[0]) && is_string($state[2])) {
                expect($primaryNode)->toBeNull();
                $primaryNode = $node;
                $primary = $candidate;
                $records = $state;
            } else {
                $candidate->close();
            }
        }
        expect($primaryNode)->not->toBeNull();
        expect($records[1])->toBe($clock->ms + 60000);
        expect($records[3])->toBe($clock->ms + 60000);

        // Verify both exact records and absolute expirations on the actual
        // replica before allowing the primary to stop. No writes follow this
        // observation until election and route recovery have completed.
        $replicaNode = null;
        $deadline = hrtime(true) + 15_000_000_000;
        do {
            foreach ($nodes as $node) {
                if ($node === $primaryNode) {
                    continue;
                }
                $candidate = new RespConnection('tcp://' . $node, 1.0, 2.0);
                if ($candidate->request(['READONLY']) === 'OK' && $capture($candidate) === $records) {
                    $replicaNode = $node;
                    $candidate->close();
                    break;
                }
                $candidate->close();
            }
            if ($replicaNode !== null) {
                break;
            }
            usleep(100000);
        } while (hrtime(true) < $deadline);
        expect($replicaNode)->not->toBeNull();

        // SHUTDOWN closes the TCP connection instead of replying. Redis
        // Cluster elects the replica automatically; no manual promotion or
        // forced CLUSTER FAILOVER command is used here.
        expect(fn () => $primary->request(['SHUTDOWN', 'NOSAVE', 'NOW']))->toThrow(RuntimeException::class);
        $primary->close();

        // Expected network failures are injected by this fixture. Capture
        // only diagnostics from contacting the deliberately stopped node;
        // unexpected warnings still fail the test.
        $unexpected = [];
        set_error_handler(static function (int $severity, string $message) use (&$unexpected, $primaryNode): bool {
            $expectedConnect = str_starts_with($message, 'stream_socket_client(): Unable to connect to tcp://' . $primaryNode . ' (');
            $expectedIo = str_starts_with($message, 'fwrite(): Send of ') || str_starts_with($message, 'fread(): Recv failure');
            if (!in_array($severity, [E_WARNING, E_NOTICE], true) || (!$expectedConnect && !$expectedIo)) {
                $unexpected[] = $message;
            }
            return true;
        });
        try {
            // The original executor holds the old primary's live socket/slot
            // mapping. Its first inspection must fail, not silently consult a
            // replica or claim fresh quota.
            expect(fn () => $backend->inspect($a->key, $a->policy))->toThrow(BackendFailureException::class);

            // Read-only probes are separate caller operations, not automatic
            // replay inside the transport. Wait for the elected owner to serve
            // the slot with the same warm executor.
            $deadline = hrtime(true) + 30_000_000_000;
            do {
                try {
                    $snapshot = $backend->inspect($a->key, $a->policy);
                    expect([$snapshot->remaining, $snapshot->resetAfterMilliseconds])->toBe([2, 60000]);
                    $recovered = true;
                    break;
                } catch (BackendFailureException) {
                    usleep(100000);
                }
            } while (hrtime(true) < $deadline);
            expect($recovered)->toBeTrue();
        } finally {
            restore_error_handler();
        }
        expect($unexpected)->toBe([]);

        // The promoted replica accepts reads without READONLY and retains
        // the same persisted state. Neither quota was replayed during recovery.
        $promoted = new RespConnection('tcp://' . $replicaNode, 1.0, 2.0);
        expect($capture($promoted))->toBe($records);
        expect($backend->inspect($b->key, $b->policy)->remaining)->toBe(3);
        expect($backend->consumeMany($batch)->accepted)->toBeTrue();
        expect($backend->inspect($a->key, $a->policy)->remaining)->toBe(0);
        expect($backend->inspect($b->key, $b->policy)->remaining)->toBe(0);
        $full = $capture($promoted);
        expect($backend->consumeMany($batch)->accepted)->toBeFalse();
        expect($capture($promoted))->toBe($full);
    } finally {
        // The entire cluster is disposable. If election failed, avoid
        // obscuring the original assertion with a cleanup connection error.
        if ($recovered) {
            $backend->reset($a->key, $a->policy);
            $backend->reset($b->key, $b->policy);
        }
        $executor->close();
    }
});
