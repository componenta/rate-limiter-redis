<?php

declare(strict_types=1);

use Componenta\RateLimiter\BucketKey;
use Componenta\RateLimiter\Exception\BackendFailureException;
use Componenta\RateLimiter\Policy\FixedWindowPolicy;
use Componenta\RateLimiter\Redis\RedisBackend;
use Componenta\Redis\RedisKeyspace;
use Componenta\Redis\Transport\Internal\RespConnection;
use Componenta\Redis\Transport\RedisSocketExecutor;

test('authenticated restricted Redis users cannot modify unauthorized quotas', function (): void {
    $endpoint=getenv('REDIS_ENDPOINT');
    if ($endpoint===false || $endpoint==='' || getenv('REDIS_TEST_ADMIN')!=='1') {
        test()->markTestSkipped('Requires disposable Redis and admin opt-in.');
    }
    $admin=new RespConnection('tcp://' . $endpoint,1.0,2.0);
    $user='rl-' . bin2hex(random_bytes(8));
    $password=bin2hex(random_bytes(16));
    $space=new RedisKeyspace($user);
    $key=BucketKey::from('acl','user');
    $policy=new FixedWindowPolicy(3,60000);
    try {
        expect($admin->request(['ACL','SETUSER',$user,'on','>' . $password,'~' . $user . ':*',
            '+eval','+evalsha','+time','+strlen','+get','+pexpiretime','+set','+del']))->toBe('OK');
        $executor=new RedisSocketExecutor($endpoint,username:$user,password:$password);
        $backend=new RedisBackend($executor,$space);
        expect($backend->consume($key,$policy,1)->accepted)->toBeTrue();
        expect($backend->inspect($key,$policy)->remaining)->toBe(2);
        $unauthorized=new RedisBackend($executor,new RedisKeyspace('foreign-' . $user));
        expect(fn()=> $unauthorized->consume($key,$policy,1))->toThrow(BackendFailureException::class);
        expect($admin->request(['ACL','SETUSER',$user,'-set','-del']))->toBe('OK');
        expect(fn()=> $backend->consume($key,$policy,1))->toThrow(BackendFailureException::class);
        expect(fn()=> $backend->reset($key,$policy))->toThrow(BackendFailureException::class);
        expect($backend->inspect($key,$policy)->remaining)->toBe(2);
        $executor->close();
        expect($backend->inspect($key,$policy)->remaining)->toBe(2);
        $wrong=new RedisBackend(new RedisSocketExecutor($endpoint,username:$user,password:'wrong-password'),$space);
        expect(fn()=> $wrong->consume($key,$policy,1))->toThrow(BackendFailureException::class);
    } finally {
        $admin->request(['DEL',$space->key($key->digest)]);
        $admin->request(['ACL','DELUSER',$user]);
    }
});


test('each denied pre-commit Redis command reports a known failure and preserves state', function (): void {
    $endpoint = getenv('REDIS_ENDPOINT');
    if ($endpoint === false || $endpoint === '' || getenv('REDIS_TEST_ADMIN') !== '1') {
        test()->markTestSkipped('Requires disposable Redis and admin opt-in.');
    }

    $admin = new RespConnection('tcp://' . $endpoint, 1.0, 2.0);
    $user = 'rl-acl-' . bin2hex(random_bytes(8));
    $password = bin2hex(random_bytes(16));
    $space = new RedisKeyspace($user);
    $a = BucketKey::from('acl', 'a');
    $b = BucketKey::from('acl', 'b');
    $policy = new FixedWindowPolicy(4, 60000);
    $keys = [$space->key($a->digest), $space->key($b->digest)];
    $atomic = getenv('REDIS_ATOMIC') === '1';

    try {
        $permissions = ['+eval', '+evalsha', '+time', '+strlen', '+get', '+pexpiretime', '+set', '+del'];
        if ($atomic) {
            $permissions[] = '+msetex';
        }
        expect($admin->request(['ACL', 'SETUSER', $user, 'on', '>' . $password, '~' . $user . ':*', ...$permissions]))->toBe('OK');
        $executor = new RedisSocketExecutor($endpoint, username: $user, password: $password);
        $backend = new \Componenta\RateLimiter\Redis\RedisAtomicBackend($executor, $space);
        $batch = new \Componenta\RateLimiter\RateLimitBatch(
            new \Componenta\RateLimiter\RateLimitCharge($a, $policy),
            new \Componenta\RateLimiter\RateLimitCharge($b, $policy),
        );
        expect($backend->consume($a, $policy, 1)->accepted)->toBeTrue();
        expect($backend->consume($b, $policy, 1)->accepted)->toBeTrue();
        // Compare both exact bytes and absolute physical deadlines.
        $state = static fn (): array => [
            $admin->request(['GET', $keys[0]]),
            $admin->request(['PEXPIRETIME', $keys[0]]),
            $admin->request(['GET', $keys[1]]),
            $admin->request(['PEXPIRETIME', $keys[1]]),
        ];
        $before = $state();
        foreach (['time', 'strlen', 'get', 'pexpiretime'] as $command) {
            expect($admin->request(['ACL', 'SETUSER', $user, '-' . $command]))->toBe('OK');
            try {
                expect(fn () => $backend->consume($a, $policy, 1))->toThrow(BackendFailureException::class);
                expect(fn () => $backend->inspect($a, $policy))->toThrow(BackendFailureException::class);
                expect(fn () => $backend->reset($a, $policy))->toThrow(BackendFailureException::class);
                if ($atomic) {
                    expect(fn () => $backend->consumeMany($batch))->toThrow(BackendFailureException::class);
                }
                expect($state())->toBe($before);
            } finally {
                expect($admin->request(['ACL', 'SETUSER', $user, '+' . $command]))->toBe('OK');
            }
        }
        if ($atomic) {
            expect($admin->request(['ACL', 'SETUSER', $user, '-msetex']))->toBe('OK');
            try {
                expect(fn () => $backend->consumeMany($batch))->toThrow(BackendFailureException::class);
                expect($state())->toBe($before);
            } finally {
                expect($admin->request(['ACL', 'SETUSER', $user, '+msetex']))->toBe('OK');
            }
        }
        expect($backend->inspect($a, $policy)->remaining)->toBe(3);
        expect($backend->inspect($b, $policy)->remaining)->toBe(3);
    } finally {
        $admin->request(['DEL', ...$keys]);
        $admin->request(['ACL', 'DELUSER', $user]);
    }
});


test('a live Redis executor recovers from script cache flush and a server-closed authenticated connection', function (): void {
    $endpoint = getenv('REDIS_ENDPOINT');
    if ($endpoint === false || $endpoint === '' || getenv('REDIS_TEST_ADMIN') !== '1') {
        test()->markTestSkipped('Requires a disposable Redis and admin opt-in.');
    }

    $admin = new RespConnection('tcp://' . $endpoint, 1.0, 2.0);
    $user = 'rl-recovery-' . bin2hex(random_bytes(8));
    $password = bin2hex(random_bytes(16));
    $space = new RedisKeyspace($user);
    $key = BucketKey::from('recovery', 'a');
    $redisKey = $space->key($key->digest);
    $policy = new FixedWindowPolicy(4, 60000);

    try {
        expect($admin->request(['ACL', 'SETUSER', $user, 'on', '>' . $password, '~' . $user . ':*',
            '+eval', '+evalsha', '+time', '+strlen', '+get', '+pexpiretime', '+set', '+del']))->toBe('OK');
        $executor = new RedisSocketExecutor($endpoint, username: $user, password: $password);
        $backend = new RedisBackend($executor, $space);
        expect($backend->consume($key, $policy, 1)->snapshot->remaining)->toBe(3);
        $ttl = $admin->request(['PEXPIRETIME', $redisKey]);

        // Force a real NOSCRIPT on the live connection, not just a
        // synthetic RESP error. The EVAL fallback must debit exactly once.
        expect($admin->request(['SCRIPT', 'FLUSH', 'SYNC']))->toBe('OK');
        expect($backend->consume($key, $policy, 1)->snapshot->remaining)->toBe(2);
        expect($admin->request(['PEXPIRETIME', $redisKey]))->toBe($ttl);
        $before = $admin->request(['GET', $redisKey]);

        // Only this test's named ACL connection is closed, not arbitrary
        // clients. A failed operation must not reconnect/replay by itself.
        expect($admin->request(['CLIENT', 'KILL', 'USER', $user]))->toBe(1);
        $unexpected = [];
        set_error_handler(static function (int $severity, string $message) use (&$unexpected): bool {
            if (!in_array($severity, [E_WARNING, E_NOTICE], true)
                || (!str_starts_with($message, 'fwrite():') && !str_starts_with($message, 'fread():'))) {
                $unexpected[] = $message;
            }
            return true;
        });
        try {
            expect(fn () => $backend->consume($key, $policy, 1))
                ->toThrow(\Componenta\RateLimiter\Exception\IndeterminateOperationException::class);
        } finally {
            restore_error_handler();
        }
        expect($unexpected)->toBe([]);
        expect($admin->request(['GET', $redisKey]))->toBe($before);
        expect($admin->request(['PEXPIRETIME', $redisKey]))->toBe($ttl);

        // Independent later operation establishes a fresh authenticated
        // connection and continues from the existing quota.
        expect($backend->inspect($key, $policy)->remaining)->toBe(2);
        expect($backend->consume($key, $policy, 1)->snapshot->remaining)->toBe(1);
        expect($admin->request(['PEXPIRETIME', $redisKey]))->toBe($ttl);
        $executor->close();
    } finally {
        $admin->request(['DEL', $redisKey]);
        $admin->request(['ACL', 'DELUSER', $user]);
    }
});
