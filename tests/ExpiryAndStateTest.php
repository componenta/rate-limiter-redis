<?php

declare(strict_types=1);

use Componenta\RateLimiter\BucketKey;
use Componenta\RateLimiter\Exception\InvalidStoredStateException;
use Componenta\RateLimiter\Policy\FixedWindowPolicy;
use Componenta\RateLimiter\Redis\{RedisBackend, RedisKeyspace};
use Componenta\RateLimiter\Redis\Transport\RedisSocketExecutor;

test('inspection and denial never create state or prolong a physical deadline', function (): void {
    $endpoint = getenv('REDIS_ENDPOINT');
    if ($endpoint === false || $endpoint === '') {
        test()->markTestSkipped('Requires real Redis.');
    }
    $executor = new RedisSocketExecutor($endpoint);
    $space = new RedisKeyspace('expiry:' . bin2hex(random_bytes(8)));
    $backend = new RedisBackend($executor,$space);
    $key=BucketKey::from('api','ttl');
    $redisKey=$space->key($key);
    $policy=new FixedWindowPolicy(1,500);
    $exists=fn () => $executor->execute('return {tostring(redis.call("EXISTS",KEYS[1]))}',[$redisKey],[],false)[0];
    $expiry=fn () => $executor->execute('return {string.format("%.0f",redis.call("PEXPIRETIME",KEYS[1]))}',[$redisKey],[],false)[0];
    try {
        expect($backend->inspect($key,$policy)->remaining)->toBe(1);
        expect($exists())->toBe('0');
        expect($backend->consume($key,$policy,1)->accepted)->toBeTrue();
        $deadline=$expiry();
        expect($backend->consume($key,$policy,1)->accepted)->toBeFalse();
        expect($backend->inspect($key,$policy)->remaining)->toBe(0);
        expect($expiry())->toBe($deadline);
        $until=hrtime(true)+2_000_000_000;
        while ($exists()==='1' && hrtime(true)<$until) {
            usleep(10000);
        }
        expect($exists())->toBe('0');
        expect($backend->inspect($key,new FixedWindowPolicy(2,500))->remaining)->toBe(2);
        expect($exists())->toBe('0');
    } finally {
        $executor->execute('redis.call("DEL",KEYS[1]); return {"ok"}',[$redisKey],[],true);
    }
});

test('wrong type malformed state and missing expiry are rejected without resetting quota', function (): void {
    $endpoint = getenv('REDIS_ENDPOINT');
    if ($endpoint === false || $endpoint === '') {
        test()->markTestSkipped('Requires real Redis.');
    }
    $executor=new RedisSocketExecutor($endpoint);
    $space=new RedisKeyspace('corrupt:' . bin2hex(random_bytes(8)));
    $backend=new RedisBackend($executor,$space);
    $key=BucketKey::from('api','state');
    $redisKey=$space->key($key);
    $policy=new FixedWindowPolicy(3,60000);
    $cleanup=fn () => $executor->execute('redis.call("DEL",KEYS[1]); return {"ok"}',[$redisKey],[],true);
    try {
        $executor->execute('redis.call("LPUSH",KEYS[1],"bad"); return {"ok"}',[$redisKey],[],true);
        expect(fn () => $backend->consume($key,$policy,1))->toThrow(InvalidStoredStateException::class);
        expect(fn () => $backend->reset($key,$policy))->toThrow(InvalidStoredStateException::class);
        $cleanup();
        $executor->execute('redis.call("SET",KEYS[1],"broken","PX","60000"); return {"ok"}',[$redisKey],[],true);
        expect(fn () => $backend->inspect($key,$policy))->toThrow(InvalidStoredStateException::class);
        expect(fn () => $backend->consume($key,$policy,1))->toThrow(InvalidStoredStateException::class);
        $cleanup();
        expect($backend->consume($key,$policy,1)->accepted)->toBeTrue();
        $executor->execute('redis.call("PERSIST",KEYS[1]); return {"ok"}',[$redisKey],[],true);
        expect(fn () => $backend->inspect($key,$policy))->toThrow(InvalidStoredStateException::class);
        expect(fn () => $backend->reset($key,$policy))->toThrow(InvalidStoredStateException::class);
    } finally {
        $cleanup();
    }
});
