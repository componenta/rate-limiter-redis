<?php

declare(strict_types=1);

use Componenta\RateLimiter\{BucketKey, RateLimitBatch, RateLimitCharge};
use Componenta\RateLimiter\Exception\{BackendFailureException, IndeterminateOperationException, PolicyMismatchException, UnsupportedPolicyException};
use Componenta\RateLimiter\Policy\{FixedWindowPolicy, SlidingWindowLogPolicy};
use Componenta\RateLimiter\Redis\{RedisAtomicBackend, RedisBackend, RedisBackendOptions, RedisKeyspace, RedisScriptExecutorInterface};
use Componenta\RateLimiter\Redis\Internal\ClusterSlot;
use Componenta\RateLimiter\Redis\Transport\RedisSocketExecutor;

final class RecordingExecutor implements RedisScriptExecutorInterface
{
    public array $reply = ['ok', '1', '0', '2', '1000'];
    public array $calls = [];

    public function execute(string $script, array $keys, array $arguments, bool $mutating): array
    {
        $this->calls[] = [$keys, $arguments, $mutating];
        return $this->reply;
    }
}

test('canonical keyspace and cluster slot vectors', function (): void {
    $bucket = BucketKey::from('api', 'user:1');
    $space = new RedisKeyspace('production', 'auth');
    expect($space->key($bucket))->toBe('production:{auth}:' . $bucket->digest)
        ->and(ClusterSlot::of('123456789'))->toBe(0x31c3)
        ->and(ClusterSlot::of('x:{auth}:one'))->toBe(ClusterSlot::of('y:{auth}:two'));
    expect(fn () => new RedisKeyspace('wrong{tag}'))->toThrow(InvalidArgumentException::class);
});

test('protocol preserves the core policy identity and distinguishes inspection', function (): void {
    $executor = new RecordingExecutor();
    $backend = new RedisBackend($executor);
    $policy = new FixedWindowPolicy(3, 1000);
    $key = BucketKey::from('api', 'user');
    $result = $backend->consume($key, $policy, 1);
    expect($result->accepted)->toBeTrue()->and($result->snapshot->remaining)->toBe(2)
        ->and($executor->calls[0][1][6])->toBe($policy->fingerprint)
        ->and($executor->calls[0][2])->toBeTrue();
    $executor->reply = ['ok', '2', '1000'];
    expect($backend->inspect($key, $policy)->remaining)->toBe(2)
        ->and($executor->calls[1][2])->toBeFalse();
});

test('invalid input and unsupported policy are rejected before I/O', function (): void {
    $executor = new RecordingExecutor();
    $backend = new RedisBackend($executor, options: new RedisBackendOptions(maxLogEntries: 2));
    $key = BucketKey::from('api', 'user');
    expect(fn () => $backend->consume($key, new FixedWindowPolicy(3, 1000), 0))->toThrow(InvalidArgumentException::class);
    expect(fn () => $backend->inspect($key, new SlidingWindowLogPolicy(3, 1000)))->toThrow(UnsupportedPolicyException::class);
    expect($executor->calls)->toBe([]);
});

test('malformed mutation response is indeterminate; malformed inspection is not', function (): void {
    $executor = new RecordingExecutor();
    $backend = new RedisBackend($executor);
    $key = BucketKey::from('api', 'user');
    $policy = new FixedWindowPolicy(3, 1000);
    $executor->reply = ['ok', '1', '0', '3', '1000'];
    expect(fn () => $backend->consume($key, $policy, 1))->toThrow(IndeterminateOperationException::class);
    expect(fn () => $backend->inspect($key, $policy))->toThrow(BackendFailureException::class);
    $executor->reply = ['error', 'mismatch'];
    expect(fn () => $backend->reset($key, $policy))->toThrow(PolicyMismatchException::class);
});

test('batch response is ordered and preserves snapshots on denial', function (): void {
    $executor = new RecordingExecutor();
    $executor->reply = ['ok', '0', '1000', '3', '0', '0', '1000'];
    $backend = new RedisAtomicBackend($executor);
    $result = $backend->consumeMany(new RateLimitBatch(
        RateLimitCharge::from('api','x',new FixedWindowPolicy(3,1000)),
        RateLimitCharge::from('api','y',new FixedWindowPolicy(2,1000)),
    ));
    expect($result->accepted)->toBeFalse()->and($result->retryAfterMilliseconds)->toBe(1000)
        ->and($result->snapshots[0]->remaining)->toBe(3)->and($result->snapshots[1]->remaining)->toBe(0);
});

test('cross-slot cluster requests fail before connecting', function (): void {
    $executor = new RedisSocketExecutor(cluster: true);
    expect(fn () => $executor->execute('return {}',['{a}:x','{b}:y'],[],true))->toThrow(UnsupportedPolicyException::class);
});
