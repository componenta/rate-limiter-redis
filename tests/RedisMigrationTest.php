<?php

declare(strict_types=1);

use Componenta\RateLimiter\BucketKey;
use Componenta\RateLimiter\Exception\{BackendCapacityException, BackendFailureException, IndeterminateOperationException, UnsupportedPolicyException};
use Componenta\RateLimiter\Policy\FixedWindowPolicy;
use Componenta\RateLimiter\Redis\RedisBackend;
use Componenta\Redis\Exception\{RedisIndeterminateException, RedisNotExecutedException, RedisReadFailedException};
use Componenta\Redis\{RedisKeyspace, RedisOperationEffect, RedisScript, RedisScriptExecutorInterface};

test('shared Redis execution preserves rate limiter wire keys, Lua and operation effects', function (): void {
    $transport = new class implements RedisScriptExecutorInterface {
        public array $requests = [];

        public function executeScript(RedisScript $script, array $keys, array $arguments, RedisOperationEffect $effect): array
        {
            $this->requests[] = [$script, $keys, $arguments, $effect];

            return match ($arguments[0]) {
                'consume' => ['ok', '1', '0', '2', '1000'],
                'inspect' => ['ok', '2', '1000'],
                'reset' => ['ok'],
            };
        }
    };
    $bucket = BucketKey::from('api', 'user');
    $policy = new FixedWindowPolicy(3, 1000);
    $backend = new RedisBackend($transport, new RedisKeyspace('production', 'auth'));

    expect($backend->consume($bucket, $policy, 1)->accepted)->toBeTrue()
        ->and($backend->inspect($bucket, $policy)->remaining)->toBe(2);
    $backend->reset($bucket, $policy);

    $requests = $transport->requests;
    expect(array_column($requests, 1))->toBe(array_fill(0, 3, ['production:{auth}:' . $bucket->digest]))
        ->and(array_column($requests, 3))->toBe([
            RedisOperationEffect::MayMutate, RedisOperationEffect::ReadOnly, RedisOperationEffect::MayMutate,
        ])
        ->and($requests[0][0]->source)->toBe(file_get_contents(dirname(__DIR__) . '/resources/lua/transition.lua'))
        ->and($requests[0][0]->reservesTransportErrors)->toBeTrue()
        ->and($requests[0][2][7])->toBe($policy->fingerprint);
});

test('neutral transport errors retain the Rate Limiter domain classification and original cause', function (
    Throwable $failure,
    bool $read,
    string $expected,
): void {
    $transport = new class($failure) implements RedisScriptExecutorInterface {
        public function __construct(private Throwable $failure) {}

        public function executeScript(RedisScript $script, array $keys, array $arguments, RedisOperationEffect $effect): array
        {
            throw $this->failure;
        }
    };
    $backend = new RedisBackend($transport);
    $key = BucketKey::from('api', 'user');
    $policy = new FixedWindowPolicy(3, 1000);
    $observed = null;
    try {
        $read ? $backend->inspect($key, $policy) : $backend->consume($key, $policy, 1);
    } catch (Throwable $error) {
        $observed = $error;
    }

    expect($observed)->toBeInstanceOf($expected)
        ->and($observed::class)->toBe($expected)
        ->and($observed->getPrevious())->toBe($failure);
})->with([
    'known refusal' => [new RedisNotExecutedException('Not sent.'), false, BackendFailureException::class],
    'local consume refusal' => [new InvalidArgumentException('Local configuration.'), false, UnsupportedPolicyException::class],
    'local inspect refusal' => [new InvalidArgumentException('Local configuration.'), true, UnsupportedPolicyException::class],
    'capacity' => [new RedisNotExecutedException('Capacity.', 'OOM'), false, BackendCapacityException::class],
    'cross slot' => [new RedisNotExecutedException('Cross-slot.', 'CROSSSLOT'), false, UnsupportedPolicyException::class],
    'uncertain mutation' => [new RedisIndeterminateException('Lost reply.'), false, IndeterminateOperationException::class],
    'uncertain read' => [new RedisIndeterminateException('Lost reply.'), true, BackendFailureException::class],
    'read failure' => [new RedisReadFailedException('Read failed.'), true, BackendFailureException::class],
    'unexpected read failure on mutation' => [new RedisReadFailedException('Wrong classification.'), false, IndeterminateOperationException::class],
]);

test('shared keyspace configurations remain subject to the backend namespace contract', function (RedisKeyspace $keyspace): void {
    $transport = new class implements RedisScriptExecutorInterface {
        public function executeScript(RedisScript $script, array $keys, array $arguments, RedisOperationEffect $effect): array
        {
            throw new LogicException('Invalid keyspace reached the transport.');
        }
    };
    expect(fn () => new RedisBackend($transport, $keyspace))->toThrow(InvalidArgumentException::class);
})->with([
    'empty prefix' => [new RedisKeyspace('')],
    'implicit tag' => [new RedisKeyspace('prefix{other}')],
    'oversized prefix' => [new RedisKeyspace(str_repeat('p', 129))],
    'invalid domain tag' => [new RedisKeyspace('prefix', 'tag with spaces')],
]);


test('a custom Redis executor cannot certify a quota result with a scalar or non-list reply', function (
    string|int|array|null $reply,
): void {
    $transport = new class($reply) implements RedisScriptExecutorInterface {
        public function __construct(private string|int|array|null $reply) {}

        public function executeScript(RedisScript $script, array $keys, array $arguments, RedisOperationEffect $effect): string|int|array|null
        {
            return $this->reply;
        }
    };
    $backend = new RedisBackend($transport);
    $bucket = BucketKey::from('api', 'user');
    $policy = new FixedWindowPolicy(3, 1000);

    expect(fn () => $backend->consume($bucket, $policy, 1))->toThrow(IndeterminateOperationException::class)
        ->and(fn () => $backend->inspect($bucket, $policy))->toThrow(BackendFailureException::class);
})->with([
    'integer' => [1],
    'string' => ['ok'],
    'null' => [null],
    'associative array' => [['result' => 'ok']],
]);
