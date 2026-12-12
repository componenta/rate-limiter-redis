<?php

declare(strict_types=1);

require_once __DIR__ . '/Support/ScriptFixture.php';

use Componenta\RateLimiter\Exception\IndeterminateOperationException;
use Componenta\Redis\Exception\{RedisIndeterminateException, RedisNotExecutedException, RedisReadFailedException};
use Componenta\Redis\Transport\RedisSocketExecutor;

/** @return list<string> */
function readCommand($connection): array
{
    $line = fgets($connection);
    if ($line === false || !str_starts_with($line, '*')) {
        throw new RuntimeException('Missing RESP command.');
    }
    $count = (int) substr($line, 1);
    $parts = [];
    for ($i = 0; $i < $count; ++$i) {
        $line = fgets($connection);
        if ($line === false || !str_starts_with($line,'$')) {
            throw new RuntimeException('Missing RESP argument.');
        }
        $length = (int) substr($line, 1);
        $data = '';
        while (strlen($data) < $length + 2) {
            $piece = fread($connection, $length + 2 - strlen($data));
            if ($piece === false || $piece === '') {
                throw new RuntimeException('Truncated RESP argument.');
            }
            $data .= $piece;
        }
        if (!str_ends_with($data, "\r\n")) {
            throw new RuntimeException('Invalid RESP argument terminator.');
        }
        $parts[] = substr($data, 0, -2);
    }
    return $parts;
}

/** Start a scripted fake Redis peer to exercise the exact production socket path. */
function fakeRedis(callable $server, callable $client, float $timeout = 1.0, array $options = []): void
{
    if (!function_exists('pcntl_fork')) {
        test()->markTestSkipped('Requires pcntl.');
    }
    $listener = stream_socket_server('tcp://127.0.0.1:0', $errno, $error);
    if ($listener === false) {
        throw new RuntimeException('Cannot create fake Redis listener.');
    }
    $endpoint = stream_socket_get_name($listener, false);
    $pid = pcntl_fork();
    if ($pid === -1) {
        fclose($listener);
        throw new RuntimeException('Cannot fork fake Redis.');
    }
    if ($pid === 0) {
        try {
            $connection = stream_socket_accept($listener, 3);
            if ($connection === false) {
                throw new RuntimeException('No test client.');
            }
            stream_set_timeout($connection, 3);
            $server($connection, $listener);
            if (is_resource($connection)) {
                fclose($connection);
            }
            fclose($listener);
            exit(0);
        } catch (Throwable $e) {
            fwrite(STDERR, $e->getMessage() . PHP_EOL);
            exit(1);
        }
    }
    fclose($listener);
    try {
        $client(new RedisSocketExecutor($endpoint, ...(['commandTimeout' => $timeout] + $options)));
    } finally {
        pcntl_waitpid($pid,$status);
        if (!pcntl_wifexited($status) || pcntl_wexitstatus($status) !== 0) {
            throw new RuntimeException('Fake Redis server assertion failed.');
        }
    }
}

test('NOSCRIPT triggers one EVAL and normal success, not a second debit', function (): void {
    $script = 'return {"ok"}';
    fakeRedis(static function ($connection) use ($script): void {
        if (readCommand($connection) !== ['EVALSHA',sha1($script),'1','key']) {
            throw new RuntimeException('Expected cached script.');
        }
        fwrite($connection, "-NOSCRIPT No matching script. Please use EVAL.\r\n");
        if (readCommand($connection) !== ['EVAL',$script,'1','key']) {
            throw new RuntimeException('Expected exactly one EVAL.');
        }
        fwrite($connection, "*1\r\n$2\r\nok\r\n");
    }, static function (RedisSocketExecutor $executor) use ($script): void {
        expect(executeFixtureScript($executor, $script,['key'],[],true))->toBe(['ok']);
    });
});

test('script digest reuse preserves exact script identity and bounds retained source bytes', function (): void {
    $a = 'return {"a"}';
    $b = 'return {"b"}';
    $atLimit = str_pad($a, 65536, ' ');
    $overLimit = $atLimit . ' ';
    $scripts = [$a, $a, $b, $b, $atLimit, $overLimit, $atLimit, $a];

    fakeRedis(static function ($connection) use ($scripts): void {
        foreach ($scripts as $i => $script) {
            requireRedisCommand($connection, ['EVALSHA', sha1($script), '1', 'key']);
            if ($i === 2 || $i === 7) {
                // Script switches must also preserve the exact EVAL body
                // if the server does not have the requested digest.
                fwrite($connection, "-NOSCRIPT No matching script. Please use EVAL.\r\n");
                requireRedisCommand($connection, ['EVAL', $script, '1', 'key']);
            }
            fwrite($connection, "*1\r\n\$2\r\nok\r\n");
        }
    }, static function (RedisSocketExecutor $executor) use ($scripts, $atLimit): void {
        $cache = new ReflectionProperty(RedisSocketExecutor::class, 'scriptDigestCache');
        foreach ($scripts as $i => $script) {
            expect(executeFixtureScript($executor, $script, ['key'], [], true))->toBe(['ok']);
            $retained = $i === 5 ? $atLimit : $script;
            // Directly verify the bounded cache contract, including that
            // an over-limit script does not retain its source.
            expect($cache->getValue($executor))->toBe([$retained, sha1($retained)]);
        }
        $executor->close();
    });
});


test('lost mutation response is indeterminate and never replayed', function (): void {
    fakeRedis(static function ($connection,$listener): void {
        $command = readCommand($connection);
        if ($command[0] !== 'EVALSHA') {
            throw new RuntimeException('Expected one submitted mutation.');
        }
        fclose($connection);
        $retry = @stream_socket_accept($listener, 0.3);
        if ($retry !== false) {
            fclose($retry);
            throw new RuntimeException('Mutation was retried after response loss.');
        }
    }, static function (RedisSocketExecutor $executor): void {
        expect(fn () => executeFixtureScript($executor, 'return {"ok"}',['key'],[],true))->toThrow(RedisIndeterminateException::class);
    });
});

test('lost read response is not a possible quota debit', function (): void {
    fakeRedis(static function ($connection): void {
        readCommand($connection);
        fclose($connection);
    }, static function (RedisSocketExecutor $executor): void {
        expect(fn () => executeFixtureScript($executor, 'return {"ok"}',['key'],[],false))->toThrow(RedisReadFailedException::class);
    });
});


test('standalone mode rejects valid cluster redirects as known failures without following them', function (string $redirect, bool $mutating): void {
    $script = 'return {"ok"}';
    $key = '{standalone}:key';
    $slot = \Componenta\Redis\RedisHashSlot::of($key);
    fakeRedisPair(static function ($listeners, $nodes) use ($redirect, $script, $key, $slot): void {
        $seed = acceptClusterPeer($listeners[0]);
        requireRedisCommand($seed, ['EVALSHA', sha1($script), '1', $key]);
        fwrite($seed, "-$redirect $slot {$nodes[1]}\r\n");
        $read = [$seed, ...$listeners];
        $write = $except = null;
        if (stream_select($read, $write, $except, 2) !== 1 || $read[0] !== $seed
            || fread($seed, 1) !== '' || !feof($seed)) {
            throw new RuntimeException('Client followed a redirect or kept a rejected standalone connection.');
        }
        fclose($seed);
    }, static function ($nodes) use ($script, $key, $mutating): void {
        $executor = new RedisSocketExecutor($nodes[0]);
        expect(fn () => executeFixtureScript($executor, $script, [$key], [], $mutating))
            ->toThrow(RedisNotExecutedException::class, 'Redis Cluster redirect requires cluster mode.');
    });
})->with([['MOVED', true], ['ASK', true], ['MOVED', false], ['ASK', false]]);

test('malformed redirect metadata cannot certify a known mutation rejection in either mode', function (bool $cluster, string $redirect, string $target, int $slotDelta, bool $canonical, bool $mutating): void {
    $key = '{standalone}:key';
    $slot = \Componenta\Redis\RedisHashSlot::of($key);
    fakeRedis(static function ($connection, $listener) use ($redirect, $target, $slot, $slotDelta, $canonical): void {
        readCommand($connection);
        $reported = (string) (($slot + $slotDelta) % 16384);
        if (!$canonical) {
            $reported = '0' . $reported;
        }
        fwrite($connection, "-$redirect $reported $target\r\n");
        $read = [$connection, $listener];
        $write = $except = null;
        if (stream_select($read, $write, $except, 2) !== 1 || $read[0] !== $connection
            || fread($connection, 1) !== '' || !feof($connection)) {
            throw new RuntimeException('Malformed redirect did not close the connection without replay.');
        }
    }, static function (RedisSocketExecutor $executor) use ($key, $mutating): void {
        expect(fn () => executeFixtureScript($executor, 'return {}', [$key], [], $mutating))
            ->toThrow($mutating ? RedisIndeterminateException::class : RedisReadFailedException::class);
    }, options: ['cluster' => $cluster]);
})->with([
    [false, 'MOVED', '127.0.0.1:6379', 1, true, true],
    [true, 'MOVED', '127.0.0.1:6379', 1, true, true],
    [false, 'ASK', '127.0.0.1:0', 0, true, true],
    [true, 'ASK', '127.0.0.1:0', 0, true, true],
    [false, 'MOVED', 'invalid/host:6379', 0, true, true],
    [true, 'MOVED', 'invalid/host:6379', 0, true, true],
    [false, 'ASK', '127.0.0.1:6379', 0, false, true],
    [true, 'ASK', '127.0.0.1:6379', 0, false, true],
    [false, 'MOVED', '127.0.0.1:6379', 1, true, false],
    [true, 'ASK', '127.0.0.1:0', 0, true, false],
]);

test('standalone redirect validation covers every key in a multi-key operation', function (string $redirect, bool $sameSlot): void {
    $script = 'return {"ok"}';
    $keys = ['{one}:a', $sameSlot ? '{one}:b' : '{two}:b'];
    $slot = \Componenta\Redis\RedisHashSlot::of($keys[0]);
    expect(\Componenta\Redis\RedisHashSlot::of($keys[1]) === $slot)->toBe($sameSlot);

    fakeRedisPair(static function ($listeners, $nodes) use ($redirect, $script, $keys, $slot): void {
        $seed = acceptClusterPeer($listeners[0]);
        requireRedisCommand($seed, ['EVALSHA', sha1($script), '2', ...$keys]);
        fwrite($seed, "-$redirect $slot {$nodes[1]}\r\n");
        $read = [$seed, ...$listeners];
        $write = $except = null;
        if (stream_select($read, $write, $except, 2) !== 1 || $read[0] !== $seed
            || fread($seed, 1) !== '' || !feof($seed)) {
            throw new RuntimeException('Client followed a redirect or kept a rejected standalone connection.');
        }
        fclose($seed);
    }, static function ($nodes) use ($script, $keys, $sameSlot): void {
        $executor = new RedisSocketExecutor($nodes[0]);
        expect(fn () => executeFixtureScript($executor, $script, $keys, [], true))
            ->toThrow($sameSlot ? RedisNotExecutedException::class : RedisIndeterminateException::class);
    });
})->with([['MOVED', true], ['MOVED', false], ['ASK', true], ['ASK', false]]);

test('confirmed server rejection is not an indeterminate mutation or retry', function (string $reply): void {
    fakeRedis(static function ($connection, $listener) use ($reply): void {
        readCommand($connection);
        fwrite($connection, '-' . $reply . "\r\n");
        stream_set_timeout($connection, 0, 100000);
        if (fread($connection, 1) !== '' && !feof($connection)) {
            throw new RuntimeException('Unexpected second command.');
        }
        $retry = @stream_socket_accept($listener, 0.1);
        if ($retry !== false) {
            fclose($retry);
            throw new RuntimeException('Unexpected reconnect.');
        }
    }, static function (RedisSocketExecutor $executor): void {
        expect(fn () => executeFixtureScript($executor, 'return {"ok"}',['key'],[],true))->toThrow(RedisNotExecutedException::class);
    });
})->with([
    'READONLY Can not run script with write flag on readonly replica',
    'TRYAGAIN Multiple keys request during rehashing of slot',
    'CLUSTERDOWN The cluster is down',
    'NOPERM this user has no permissions to run the evalsha command',
]);

test('inherited executor rejects operations after fork', function (): void {
    if (!function_exists('pcntl_fork')) {
        test()->markTestSkipped('Requires pcntl.');
    }
    $executor = new RedisSocketExecutor('127.0.0.1:1');
    $pid = pcntl_fork();
    if ($pid === -1) {
        throw new RuntimeException('Cannot fork.');
    }
    if ($pid === 0) {
        try {
            executeFixtureScript($executor, 'return {"ok"}',['key'],[],true);
            exit(1);
        } catch (RedisNotExecutedException $e) {
            if ($e->getMessage() !== 'Create a new Redis executor after fork.') {
                exit(2);
            }
            try {
                $executor->close();
                exit(4);
            } catch (LogicException $closeError) {
                exit($closeError->getMessage() === 'Cannot use an inherited Redis executor.' ? 0 : 5);
            }
        } catch (Throwable) {
            exit(3);
        }
    }
    pcntl_waitpid($pid,$status);
    expect(pcntl_wifexited($status))->toBeTrue()->and(pcntl_wexitstatus($status))->toBe(0);
});

test('overlapping execution and close cannot disturb an active Redis request', function (): void {
    if (!function_exists('pcntl_fork') || !function_exists('pcntl_async_signals') || !function_exists('posix_kill')) {
        test()->markTestSkipped('Requires pcntl and POSIX signals.');
    }
    $parent = getmypid();
    $script = 'return {"ok"}';

    fakeRedis(static function ($connection) use ($parent, $script): void {
        if (readCommand($connection) !== ['EVALSHA', sha1($script), '1', 'first']) {
            throw new RuntimeException('Unexpected first command.');
        }
        // The client is inside the production request path when the signal
        // is sent. Its handler attempts reentrant use of the same executor.
        if (!posix_kill($parent, SIGUSR1)) {
            throw new RuntimeException('Cannot signal active test client.');
        }
        fwrite($connection, "*1\r\n$2\r\nok\r\n");

        // Only the next independent operation may reach this connection.
        if (readCommand($connection) !== ['EVALSHA', sha1($script), '1', 'second']) {
            throw new RuntimeException('Reentrant operation reached the socket.');
        }
        fwrite($connection, "*1\r\n$4\r\ndone\r\n");
    }, static function (RedisSocketExecutor $executor) use ($script): void {
        $errors = [];
        $previousHandler = pcntl_signal_get_handler(SIGUSR1);
        $previousAsync = pcntl_async_signals();
        try {
            pcntl_signal(SIGUSR1, static function () use ($executor, $script, &$errors): void {
                try {
                    executeFixtureScript($executor, $script, ['overlap'], [], true);
                    $errors[] = 'unexpected execution';
                } catch (Throwable $e) {
                    $errors[] = [$e::class, $e->getMessage()];
                }
                try {
                    $executor->close();
                    $errors[] = 'unexpected close';
                } catch (Throwable $e) {
                    $errors[] = [$e::class, $e->getMessage()];
                }
            }, true);
            pcntl_async_signals(true);

            expect(executeFixtureScript($executor, $script, ['first'], [], true))->toBe(['ok']);
            expect($errors)->toBe([
                [RedisNotExecutedException::class, 'Redis executor is already executing an operation.'],
                [LogicException::class, 'Cannot close an active Redis executor.'],
            ]);
            expect(executeFixtureScript($executor, $script, ['second'], [], true))->toBe(['done']);
            $executor->close();
        } finally {
            pcntl_signal(SIGUSR1, $previousHandler);
            pcntl_async_signals($previousAsync);
        }
    });
});

test('lost actual Redis commit acknowledgement is never replayed', function (): void {
    $endpoint = getenv('REDIS_ENDPOINT');
    if ($endpoint === false || $endpoint === '') {
        test()->markTestSkipped('Requires real Redis.');
    }
    $space = new \Componenta\Redis\RedisKeyspace('lost-reply:' . bin2hex(random_bytes(8)));
    $backend = new \Componenta\RateLimiter\Redis\RedisBackend(new RedisSocketExecutor($endpoint),$space);
    $key = \Componenta\RateLimiter\BucketKey::from('api','lost-reply');
    $policy = new \Componenta\RateLimiter\Policy\FixedWindowPolicy(3,60000);
    // Warm the exact production script cache on the primary.
    expect($backend->inspect($key,$policy)->remaining)->toBe(3);
    try {
        fakeRedis(static function ($connection,$listener) use ($endpoint): void {
            $command = readCommand($connection);
            $primary = new \Componenta\Redis\Transport\Internal\RespConnection('tcp://' . $endpoint,1.0,1.0);
            $reply = $primary->request($command);
            if ($reply !== ['ok','1','0','2','60000']) {
                throw new RuntimeException('Expected an actual committed Redis debit.');
            }
            fclose($connection); // The primary committed; caller never receives the response.
            $retry = @stream_socket_accept($listener,0.2);
            if ($retry !== false) {
                fclose($retry);
                throw new RuntimeException('Unexpected replay after actual commit.');
            }
        }, static function (RedisSocketExecutor $executor) use ($space,$key,$policy): void {
            $proxied = new \Componenta\RateLimiter\Redis\RedisBackend($executor,$space);
            expect(fn () => $proxied->consume($key,$policy,1))->toThrow(IndeterminateOperationException::class);
        });
        expect($backend->inspect($key,$policy)->remaining)->toBe(2);
    } finally {
        $backend->reset($key,$policy);
    }
});


test('RESP parser handles fragmented lines and bulk strings on a reused connection', function (): void {
    fakeRedis(static function ($connection): void {
        readCommand($connection);
        foreach (["*2\r","\n$","2\r\n","o","k\r","\n$16\r\n","4503599627","370495\r\n"] as $fragment) {
            fwrite($connection,$fragment);
            usleep(1000);
        }
        readCommand($connection);
        fwrite($connection,"*1\r\n$2\r\nok\r\n");
    }, static function (RedisSocketExecutor $executor): void {
        expect(executeFixtureScript($executor, 'return {}',['key'],[],true))->toBe(['ok','4503599627370495']);
        expect(executeFixtureScript($executor, 'return {}',['key'],[],true))->toBe(['ok']);
    });
});

test('unexpected trailing RESP data does not become a later successful mutation', function (): void {
    fakeRedis(static function ($connection): void {
        readCommand($connection);
        fwrite($connection,"*1\r\n$2\r\nok\r\n*1\r\n$2\r\nok\r\n");
    }, static function (RedisSocketExecutor $executor): void {
        expect(fn()=> executeFixtureScript($executor, 'return {}',['key'],[],true))->toThrow(RedisIndeterminateException::class);
    });
});

test('trailing bytes in PHP stream read-ahead cannot authorize a second script invocation', function (bool $noscript, bool $mutating): void {
    fakeRedis(static function ($connection, $listener) use ($noscript): void {
        readCommand($connection);
        // End the first RESP frame at exactly the production fread size.
        // On the loopback socket PHP may buffer the following bytes
        // internally even though the application parser buffer is empty.
        $prefix = $noscript ? '-NOSCRIPT ' : "*1\r\n+";
        $frame = $prefix . str_repeat('x', 4094 - strlen($prefix)) . "\r\n";
        $wire = $frame . "*1\r\n\$2\r\nok\r\n";
        if (strlen($frame) !== 4096 || fwrite($connection, $wire) !== strlen($wire)) {
            throw new RuntimeException('Cannot deliver the read-ahead test fixture.');
        }

        // A valid parser must close without using the unsolicited frame
        // as a reply to EVAL or any other subsequent command.
        $read = [$connection, $listener];
        $write = $except = null;
        if (stream_select($read, $write, $except, 2) !== 1 || $read[0] !== $connection
            || fread($connection, 1) !== '' || !feof($connection)) {
            throw new RuntimeException('Trailing buffered data permitted a replay or an open connection.');
        }
    }, static function (RedisSocketExecutor $executor) use ($mutating): void {
        expect(fn () => executeFixtureScript($executor, 'return {}', ['key'], [], $mutating))
            ->toThrow($mutating ? RedisIndeterminateException::class : RedisReadFailedException::class);
    });
})->with([[true, true], [true, false], [false, true], [false, false]]);


test('oversized RESP line is rejected without trusting the mutation reply', function (): void {
    fakeRedis(static function ($connection): void {
        readCommand($connection);
        @fwrite($connection,'+' . str_repeat('x',5000) . "\r\n");
    }, static function (RedisSocketExecutor $executor): void {
        expect(fn()=> executeFixtureScript($executor, 'return {}',['key'],[],true))->toThrow(RedisIndeterminateException::class);
    });
});


test('server rejecting an unknown script after EVAL is not automatically replayed', function (): void {
    fakeRedis(static function ($connection): void {
        readCommand($connection);
        fwrite($connection,"-NOSCRIPT No matching script. Please use EVAL.\r\n");
        readCommand($connection);
        fwrite($connection,"-ERR Unexpected execution error\r\n");
    }, static function (RedisSocketExecutor $executor): void {
        expect(fn()=> executeFixtureScript($executor, 'return {}',['key'],[],true))->toThrow(RedisIndeterminateException::class);
    });
});

test('malformed reply lengths, nested arrays and bulk terminators are rejected', function (string $reply): void {
    fakeRedis(static function ($connection) use ($reply): void {
        readCommand($connection);
        fwrite($connection,$reply);
    }, static function (RedisSocketExecutor $executor): void {
        expect(fn()=> executeFixtureScript($executor, 'return {}',['key'],[],true))->toThrow(RedisIndeterminateException::class);
    });
})->with(["*260\r\n","*1\r\n$257\r\n","*1\r\n*0\r\n","*1\r\n$2\r\nokxx","*1\r\n$01\r\nx\r\n","*1\r\n-ERR nested\r\n","?unknown\r\n"]);

test('RESP parser preserves exact wire bounds and types across reused connections', function (): void {
    $maximum = 4503599627370495;
    $bulk = str_repeat('b', 256);
    // A control line includes its RESP type byte in the 4094-byte bound.
    $line = str_repeat('x', 4093);
    fakeRedis(static function ($connection) use ($maximum, $bulk, $line): void {
        readCommand($connection);
        fwrite($connection, "*4\r\n:0\r\n:$maximum\r\n\$-1\r\n\$256\r\n$bulk\r\n");
        readCommand($connection);
        // Exercise the line limit even when CRLF is split across reads.
        fwrite($connection, "*1\r\n+$line\r");
        usleep(1000);
        fwrite($connection, "\n");
        readCommand($connection);
        fwrite($connection, "*259\r\n" . str_repeat("\$0\r\n\r\n", 259));
        readCommand($connection);
        fwrite($connection, "*0\r\n");
    }, static function (RedisSocketExecutor $executor) use ($maximum, $bulk, $line): void {
        $script = 'return {}';
        expect(executeFixtureScript($executor, $script, ['key'], [], false))->toBe([0, $maximum, null, $bulk]);
        expect(executeFixtureScript($executor, $script, ['key'], [], false))->toBe([$line]);
        expect(executeFixtureScript($executor, $script, ['key'], [], false))->toBe(array_fill(0, 259, ''));
        expect(executeFixtureScript($executor, $script, ['key'], [], false))->toBe([]);
    });
});

test('out-of-range or noncanonical RESP integers and control lines never certify mutation results', function (string $reply): void {
    fakeRedis(static function ($connection) use ($reply): void {
        readCommand($connection);
        fwrite($connection, $reply);
        stream_set_timeout($connection, 2);
        if (fread($connection, 1) !== '' || !feof($connection)) {
            throw new RuntimeException('Malformed reply did not close the connection without replay.');
        }
    }, static function (RedisSocketExecutor $executor): void {
        expect(fn () => executeFixtureScript($executor, 'return {}', ['key'], [], true))
            ->toThrow(RedisIndeterminateException::class);
    });
})->with([
    ["*1\r\n:4503599627370496\r\n"],
    ["*1\r\n:9223372036854775807\r\n"],
    ["*1\r\n:-1\r\n"],
    ["*1\r\n:00\r\n"],
    ["*1\r\n:+1\r\n"],
    ["*1\r\n\$-2\r\n"],
    ["*1\r\n+" . str_repeat('x', 4094) . "\r\n"],
]);

test('a refused connection cannot have committed a quota operation', function (): void {
    $listener=stream_socket_server('tcp://127.0.0.1:0',$errno,$error);
    if ($listener===false) { throw new RuntimeException('Cannot open test listener.'); }
    $endpoint=stream_socket_get_name($listener,false);
    fclose($listener);
    $executor=new RedisSocketExecutor($endpoint,connectTimeout:0.1);
    // PHP's stream API emits a warning on an expected refusal, even when
    // suppressed by the transport. Capture only that expected diagnostic;
    // assert that no other warning was hidden.
    $unexpected=[];
    set_error_handler(static function(int $severity,string $message) use (&$unexpected):bool {
        if ($severity!==E_WARNING || !str_starts_with($message,'stream_socket_client(): Unable to connect')) {
            $unexpected[]=$message;
        }
        return true;
    });
    try {
        expect(fn()=> executeFixtureScript($executor, 'return {}',['key'],[],true))->toThrow(RedisNotExecutedException::class);
    } finally {
        restore_error_handler();
    }
    expect($unexpected)->toBe([]);
});


/** Two isolated peers for deterministic cluster redirect failure paths. */
function fakeRedisPair(callable $server,callable $client,string $host = '127.0.0.1'):void
{
    if (!function_exists('pcntl_fork')) {
        test()->markTestSkipped('Requires pcntl.');
    }
    $listeners=[];
    $nodes=[];
    for ($i=0;$i<2;++$i) {
        $listener=stream_socket_server('tcp://' . $host . ':0',$errno,$error);
        if ($listener===false) { throw new RuntimeException('Cannot open test listener.'); }
        $listeners[]=$listener;
        $nodes[]=stream_socket_get_name($listener,false);
    }
    $pid=pcntl_fork();
    if ($pid===-1) {
        foreach ($listeners as $listener) { fclose($listener); }
        throw new RuntimeException('Cannot fork cluster fixture.');
    }
    if ($pid===0) {
        try {
            $server($listeners,$nodes);
            foreach ($listeners as $listener) { fclose($listener); }
            exit(0);
        } catch(Throwable $e) {
            fwrite(STDERR,$e->getMessage() . PHP_EOL);
            exit(1);
        }
    }
    foreach ($listeners as $listener) { fclose($listener); }
    try { $client($nodes); }
    finally {
        pcntl_waitpid($pid,$status);
        if (!pcntl_wifexited($status) || pcntl_wexitstatus($status)!==0) {
            throw new RuntimeException('Fake Redis cluster peer assertion failed.');
        }
    }
}

function acceptClusterPeer($listener)
{
    $connection=stream_socket_accept($listener,3);
    if ($connection===false) { throw new RuntimeException('Expected connection to cluster peer.'); }
    stream_set_timeout($connection,3);
    return $connection;
}

function requireRedisCommand($connection,array $expected):void
{
    if (readCommand($connection)!==$expected) {
        throw new RuntimeException('Unexpected Redis command or routing order.');
    }
}

test('empty-host MOVED is cached; a lost acknowledgement invalidates routing without replay', function ():void {
    $script='return {"ok"}';
    $command=['EVALSHA',sha1($script),'1','{key}:a'];
    $slot=\Componenta\Redis\RedisHashSlot::of('{key}:a');
    fakeRedisPair(static function($listeners,$nodes)use($command,$slot):void {
        $seed=acceptClusterPeer($listeners[0]);
        requireRedisCommand($seed,$command);
        $port=substr($nodes[1],strrpos($nodes[1],':')+1);
        fwrite($seed,"-MOVED {$slot} :{$port}\r\n");
        $target=acceptClusterPeer($listeners[1]);
        requireRedisCommand($target,$command);
        fwrite($target,"*1\r\n$2\r\nok\r\n");
        // The next command must use the cached target, not the seed.
        requireRedisCommand($target,$command);
        fwrite($target,"*1\r\n$2\r\nok\r\n");
        // Lose the third acknowledgement after submission.
        requireRedisCommand($target,$command);
        fclose($target);
        // Only a new independent operation may go back to the seed.
        requireRedisCommand($seed,$command);
        fwrite($seed,"*1\r\n$2\r\nok\r\n");
        fclose($seed);
    },static function($nodes)use($script):void {
        $executor=new RedisSocketExecutor($nodes[0],cluster:true,clusterNodes:$nodes,commandTimeout:1.0);
        expect(executeFixtureScript($executor, $script,['{key}:a'],[],true))->toBe(['ok']);
        expect(executeFixtureScript($executor, $script,['{key}:a'],[],true))->toBe(['ok']);
        expect(fn()=> executeFixtureScript($executor, $script,['{key}:a'],[],true))->toThrow(RedisIndeterminateException::class);
        expect(executeFixtureScript($executor, $script,['{key}:a'],[],true))->toBe(['ok']);
    });
});

test('ASK and NOSCRIPT require ASKING before each redirected invocation and do not cache temporary ownership', function ():void {
    $script='return {"ok"}';
    $command=['EVALSHA',sha1($script),'1','{key}:a'];
    $slot=\Componenta\Redis\RedisHashSlot::of('{key}:a');
    fakeRedisPair(static function($listeners,$nodes)use($command,$script,$slot):void {
        $seed=acceptClusterPeer($listeners[0]);
        requireRedisCommand($seed,$command);
        fwrite($seed,"-ASK {$slot} {$nodes[1]}\r\n");
        $target=acceptClusterPeer($listeners[1]);
        requireRedisCommand($target,['ASKING']);
        fwrite($target,"+OK\r\n");
        requireRedisCommand($target,$command);
        fwrite($target,"-NOSCRIPT No matching script. Please use EVAL.\r\n");
        requireRedisCommand($target,['ASKING']);
        fwrite($target,"+OK\r\n");
        requireRedisCommand($target,['EVAL',$script,'1','{key}:a']);
        fwrite($target,"*1\r\n$2\r\nok\r\n");
        requireRedisCommand($seed,$command);
        fwrite($seed,"*1\r\n$2\r\nok\r\n");
        fclose($target);
        fclose($seed);
    },static function($nodes)use($script):void {
        $executor=new RedisSocketExecutor($nodes[0],cluster:true,clusterNodes:$nodes,commandTimeout:1.0);
        expect(executeFixtureScript($executor, $script,['{key}:a'],[],true))->toBe(['ok']);
        expect(executeFixtureScript($executor, $script,['{key}:a'],[],true))->toBe(['ok']);
    });
});

test('cluster redirect target allowlist slot and redirect budget are enforced before connecting', function(string $scenario):void {
    $script='return {"ok"}';
    $command=['EVALSHA',sha1($script),'1','{key}:a'];
    $slot=\Componenta\Redis\RedisHashSlot::of('{key}:a');
    fakeRedisPair(static function($listeners,$nodes)use($command,$slot,$scenario):void {
        $seed=acceptClusterPeer($listeners[0]);
        requireRedisCommand($seed,$command);
        $reported=$scenario==='wrong-slot' ? (($slot+1)%16384) : $slot;
        fwrite($seed,"-MOVED {$reported} {$nodes[1]}\r\n");
        // A rejected redirect must not attempt a connection to the target.
        $read=[$listeners[1]];
        $write=$except=null;
        if (stream_select($read,$write,$except,0,200000)!==0) {
            throw new RuntimeException('Rejected redirect nevertheless opened a connection.');
        }
        fclose($seed);
    },static function($nodes)use($script,$scenario):void {
        $executor=new RedisSocketExecutor($nodes[0],cluster:true,
            clusterNodes:$scenario==='not-allowed'?[]:$nodes,
            maxRedirects:$scenario==='budget'?0:5,commandTimeout:1.0);
        expect(fn()=> executeFixtureScript($executor, $script,['{key}:a'],[],true))
            ->toThrow($scenario === 'wrong-slot' ? RedisIndeterminateException::class : RedisNotExecutedException::class);
    });
})->with(['not-allowed','wrong-slot','budget']);


test('lost acknowledgement of a real atomic batch or reset is not replayed', function (string $operation):void {
    $endpoint=getenv('REDIS_ENDPOINT');
    if ($endpoint===false || $endpoint==='' || getenv('REDIS_ATOMIC')!=='1') {
        test()->markTestSkipped('Requires real Redis 8.4+.');
    }
    $space=new \Componenta\Redis\RedisKeyspace('lost-batch:' . bin2hex(random_bytes(8)),'batch');
    $backend=new \Componenta\RateLimiter\Redis\RedisAtomicBackend(new RedisSocketExecutor($endpoint),$space);
    $a=\Componenta\RateLimiter\RateLimitCharge::from('api','a',new \Componenta\RateLimiter\Policy\FixedWindowPolicy(3,60000));
    $b=\Componenta\RateLimiter\RateLimitCharge::from('api','b',new \Componenta\RateLimiter\Policy\FixedWindowPolicy(5,60000));
    $batch=new \Componenta\RateLimiter\RateLimitBatch($a,$b);
    // Warm script and create state for reset case.
    expect($backend->consumeMany($batch)->accepted)->toBeTrue();
    try {
        fakeRedis(static function($connection,$listener)use($endpoint,$operation):void {
            $command=readCommand($connection);
            $primary=new \Componenta\Redis\Transport\Internal\RespConnection('tcp://' . $endpoint,1.0,1.0);
            $reply=$primary->request($command);
            if (!is_array($reply) || $reply[0]!=='ok' || ($operation==='batch' && $reply[1]!=='1')) {
                throw new RuntimeException('Expected actual committed mutation.');
            }
            fclose($connection);
            $retry=@stream_socket_accept($listener,0.2);
            if ($retry!==false) {
                fclose($retry);
                throw new RuntimeException('Unexpected replay of committed mutation.');
            }
        },static function(RedisSocketExecutor $executor)use($space,$a,$batch,$operation):void {
            $proxied=new \Componenta\RateLimiter\Redis\RedisAtomicBackend($executor,$space);
            expect(fn()=> $operation==='batch' ? $proxied->consumeMany($batch) : $proxied->reset($a->key,$a->policy))
                ->toThrow(IndeterminateOperationException::class);
        });
        expect($backend->inspect($a->key,$a->policy)->remaining)->toBe($operation==='batch'?1:3);
        expect($backend->inspect($b->key,$b->policy)->remaining)->toBe($operation==='batch'?3:4);
    } finally {
        $backend->reset($a->key,$a->policy);
        $backend->reset($b->key,$b->policy);
    }
})->with(['batch','reset']);


test('incomplete response must respect the command deadline and close the connection without replay', function ():void {
    fakeRedis(static function($connection,$listener):void {
        readCommand($connection);
        fwrite($connection,"*1\r\n$2\r\no"); // never finish the reply
        // The client must close its timed-out stream. The fixture never closes
        // first, so success cannot be caused by an immediate EOF.
        $read=[$connection,$listener];
        $write=$except=null;
        if (stream_select($read,$write,$except,2)!==1 || $read[0]!==$connection) {
            throw new RuntimeException('Client did not close the timed-out connection.');
        }
        if (fread($connection,1)!=='' || !feof($connection)) {
            throw new RuntimeException('Client sent another command on a timed-out stream.');
        }
    },static function(RedisSocketExecutor $executor):void {
        expect(fn()=> executeFixtureScript($executor, 'return {}',['key'],[],true))->toThrow(RedisIndeterminateException::class);
    },0.15);
});


test('continuous reply progress cannot renew the absolute command deadline', function (bool $mutating): void {
    fakeRedis(static function ($connection, $listener): void {
        readCommand($connection);
        fwrite($connection, "*1\r\n\$64\r\n");
        // Each fragment arrives well within the nominal 150ms command
        // timeout. Completing the entire frame takes at least 1.28s.
        // An inactivity timeout alone would incorrectly accept this reply.
        for ($i = 0; $i < 64; ++$i) {
            $read = [$connection, $listener];
            $write = $except = null;
            $ready = stream_select($read, $write, $except, 0, 20000);
            if ($ready === false) {
                throw new RuntimeException('Cannot observe the client connection.');
            }
            if ($ready > 0) {
                if ($ready !== 1 || $read[0] !== $connection
                    || fread($connection, 1) !== '' || !feof($connection)) {
                    throw new RuntimeException('Client replayed a command instead of closing.');
                }
                return;
            }
            if (@fwrite($connection, 'x') !== 1) {
                // A close can race with the preceding select. Only actual
                // client EOF, never an arbitrary write failure, passes.
                $byte = @fread($connection, 1);
                if (($byte === '' || $byte === false) && feof($connection)) {
                    return;
                }
                throw new RuntimeException('Unexpected fixture write failure.');
            }
        }
        fwrite($connection, "\r\n");
        throw new RuntimeException('Client allowed the full slow reply to arrive.');
    }, static function (RedisSocketExecutor $executor) use ($mutating): void {
        expect(fn () => executeFixtureScript($executor, 'return {}', ['key'], [], $mutating))
            ->toThrow($mutating ? RedisIndeterminateException::class : RedisReadFailedException::class);
    }, 0.15);
})->with([true, false]);


test('cluster bootstrap failure is not replayed and the next operation uses the alternate seed', function (): void {
    $script = 'return {"ok"}';
    $command = ['EVALSHA', sha1($script), '1', '{key}:a'];
    fakeRedisPair(static function ($listeners, $nodes) use ($command): void {
        $seed = acceptClusterPeer($listeners[0]);
        requireRedisCommand($seed, $command);
        fwrite($seed, "-READONLY Former primary is read-only\r\n");
        fclose($seed);

        $alternate = acceptClusterPeer($listeners[1]);
        requireRedisCommand($alternate, $command);
        fwrite($alternate, "*1\r\n$2\r\nok\r\n");
        fclose($alternate);

        // close() resets the bootstrap preference.
        $seed = acceptClusterPeer($listeners[0]);
        requireRedisCommand($seed, $command);
        fwrite($seed, "*1\r\n$2\r\nok\r\n");
        fclose($seed);
    }, static function ($nodes) use ($script): void {
        $executor = new RedisSocketExecutor($nodes[0], cluster: true, clusterNodes: $nodes);
        expect(fn () => executeFixtureScript($executor, $script, ['{key}:a'], [], true))->toThrow(RedisNotExecutedException::class);
        expect(executeFixtureScript($executor, $script, ['{key}:a'], [], true))->toBe(['ok']);
        $executor->close();
        expect(executeFixtureScript($executor, $script, ['{key}:a'], [], true))->toBe(['ok']);
    });
});

test('failed ASKING never submits the mutating script to the temporary owner', function (): void {
    $script = 'return {"ok"}';
    $command = ['EVALSHA', sha1($script), '1', '{key}:a'];
    $slot = \Componenta\Redis\RedisHashSlot::of('{key}:a');
    fakeRedisPair(static function ($listeners, $nodes) use ($command, $slot): void {
        $seed = acceptClusterPeer($listeners[0]);
        requireRedisCommand($seed, $command);
        fwrite($seed, "-ASK {$slot} {$nodes[1]}\r\n");

        $temporary = acceptClusterPeer($listeners[1]);
        requireRedisCommand($temporary, ['ASKING']);
        fwrite($temporary, "-ERR ASKING refused\r\n");
        stream_set_timeout($temporary, 2);
        if (fread($temporary, 1) !== '' || !feof($temporary)) {
            throw new RuntimeException('Failed ASKING did not close the temporary connection.');
        }
        fclose($temporary);
        fclose($seed);
    }, static function ($nodes) use ($script): void {
        $executor = new RedisSocketExecutor($nodes[0], cluster: true, clusterNodes: $nodes);
        expect(fn () => executeFixtureScript($executor, $script, ['{key}:a'], [], true))->toThrow(RedisNotExecutedException::class);
    });
});


test('IPv6 MOVED and ASK normalize literal addresses without changing temporary ownership semantics', function (string $redirect, string $address): void {
    $probe = @stream_socket_server('tcp://[::1]:0', $errno, $error);
    if ($probe === false) {
        test()->markTestSkipped('Requires IPv6 loopback.');
    }
    fclose($probe);
    $script = 'return {"ok"}';
    $command = ['EVALSHA', sha1($script), '1', '{ipv6}:a'];
    $slot = \Componenta\Redis\RedisHashSlot::of('{ipv6}:a');
    fakeRedisPair(static function ($listeners, $nodes) use ($command, $redirect, $address, $slot): void {
        $seed = acceptClusterPeer($listeners[0]);
        requireRedisCommand($seed, $command);
        $port = substr($nodes[1], strrpos($nodes[1], ':') + 1);
        $targetAddress = match ($address) {
            'raw' => '::1:' . $port,
            'expanded' => '0:0:0:0:0:0:0:1:' . $port,
            'bracketed' => '[::1]:' . $port,
            'empty' => ':' . $port,
        };
        fwrite($seed, "-{$redirect} {$slot} {$targetAddress}\r\n");
        $target = acceptClusterPeer($listeners[1]);
        if ($redirect === 'ASK') {
            requireRedisCommand($target, ['ASKING']);
            fwrite($target, "+OK\r\n");
        }
        requireRedisCommand($target, $command);
        fwrite($target, "*1\r\n$2\r\nok\r\n");

        $next = $redirect === 'MOVED' ? $target : $seed;
        requireRedisCommand($next, $command);
        fwrite($next, "*1\r\n$2\r\nok\r\n");
        fclose($target);
        fclose($seed);
    }, static function ($nodes) use ($script): void {
        $port = substr($nodes[1], strrpos($nodes[1], ':') + 1);
        $executor = new RedisSocketExecutor($nodes[0], cluster: true,
            clusterNodes: ['[0:0:0:0:0:0:0:1]:' . $port]);
        expect(executeFixtureScript($executor, $script, ['{ipv6}:a'], [], true))->toBe(['ok']);
        expect(executeFixtureScript($executor, $script, ['{ipv6}:a'], [], true))->toBe(['ok']);
    }, '[::1]');
})->with([
    ['MOVED', 'raw'],
    ['ASK', 'expanded'],
    ['MOVED', 'empty'],
    ['ASK', 'bracketed'],
]);

test('normalizing an IPv6 redirect does not expand the configured allowlist', function (): void {
    $probe = @stream_socket_server('tcp://[::1]:0', $errno, $error);
    if ($probe === false) {
        test()->markTestSkipped('Requires IPv6 loopback.');
    }
    fclose($probe);
    $script = 'return {"ok"}';
    $command = ['EVALSHA', sha1($script), '1', '{ipv6}:a'];
    $slot = \Componenta\Redis\RedisHashSlot::of('{ipv6}:a');
    fakeRedisPair(static function ($listeners, $nodes) use ($command, $slot): void {
        $seed = acceptClusterPeer($listeners[0]);
        requireRedisCommand($seed, $command);
        $port = substr($nodes[1], strrpos($nodes[1], ':') + 1);
        fwrite($seed, "-MOVED {$slot} ::1:{$port}\r\n");
        $read = [$listeners[1]];
        $write = $except = null;
        if (stream_select($read, $write, $except, 0, 200000) !== 0) {
            throw new RuntimeException('Unlisted IPv6 endpoint was contacted.');
        }
        fclose($seed);
    }, static function ($nodes) use ($script): void {
        $executor = new RedisSocketExecutor($nodes[0], cluster: true);
        expect(fn () => executeFixtureScript($executor, $script, ['{ipv6}:a'], [], true))->toThrow(RedisNotExecutedException::class);
    }, '[::1]');
});


test('password-only authentication sends one exact binary-safe AUTH before submitting a script', function (): void {
    $password = "example-test-password\r\n\0";
    $script = 'return {"ok"}';
    fakeRedis(static function ($connection) use ($password, $script): void {
        if (readCommand($connection) !== ['AUTH', $password]) {
            throw new RuntimeException('Unexpected password-only AUTH frame.');
        }
        fwrite($connection, "+OK\r\n");
        if (readCommand($connection) !== ['EVALSHA', sha1($script), '1', 'key']) {
            throw new RuntimeException('Mutation did not follow authentication.');
        }
        fwrite($connection, "*1\r\n$2\r\nok\r\n");
        if (readCommand($connection) !== ['EVALSHA', sha1($script), '1', 'key']) {
            throw new RuntimeException('Authentication was unnecessarily repeated.');
        }
        fwrite($connection, "*1\r\n$2\r\nok\r\n");
    }, static function (RedisSocketExecutor $executor) use ($script): void {
        expect(executeFixtureScript($executor, $script, ['key'], [], true))->toBe(['ok']);
        expect(executeFixtureScript($executor, $script, ['key'], [], true))->toBe(['ok']);
    }, options: ['password' => $password]);
});

test('failed password-only authentication cannot submit any mutation', function (): void {
    $password = 'example-invalid-test-password';
    fakeRedis(static function ($connection) use ($password): void {
        if (readCommand($connection) !== ['AUTH', $password]) {
            throw new RuntimeException('Unexpected AUTH frame.');
        }
        fwrite($connection, "-WRONGPASS invalid username-password pair\r\n");
        stream_set_timeout($connection, 2);
        if (fread($connection, 1) !== '' || !feof($connection)) {
            throw new RuntimeException('Rejected AUTH did not close the connection.');
        }
    }, static function (RedisSocketExecutor $executor): void {
        expect(fn () => executeFixtureScript($executor, 'return {}', ['key'], [], true))
            ->toThrow(RedisNotExecutedException::class);
    }, options: ['password' => $password]);
});


test('malformed error lines cannot certify rejection or cause automatic replay', function (string $reply, bool $mutating): void {
    fakeRedis(static function ($connection, $listener) use ($reply): void {
        readCommand($connection);
        fwrite($connection, $reply);
        $read = [$connection, $listener];
        $write = $except = null;
        if (stream_select($read, $write, $except, 2) !== 1 || $read[0] !== $connection
            || fread($connection, 1) !== '' || !feof($connection)) {
            throw new RuntimeException('Malformed reply did not close the connection without another command.');
        }
    }, static function (RedisSocketExecutor $executor) use ($mutating): void {
        expect(fn () => executeFixtureScript($executor, 'return {"ok"}', ['key'], [], $mutating))
            ->toThrow($mutating ? RedisIndeterminateException::class : RedisReadFailedException::class);
    });
})->with([
    ["-NOSCRIPT invalid\nerror\r\n", true],
    ["-NOSCRIPT invalid\rerror\r\n", true],
    ["-READONLY invalid\nerror\r\n", true],
    ["-OOM invalid\rerror\r\n", true],
    ["-NOPERM invalid\nerror\r\n", true],
    ["-NOSCRIPT invalid\rerror\r\n", false],
    ["*1\r\n+invalid\nvalue\r\n", true],
    ["*1\r\n+invalid\rvalue\r\n", false],
]);

test('RESP bulk strings remain binary safe when control lines reject embedded CR and LF', function (): void {
    $payload = "a\r\nb\nc\rd\0\xff";
    fakeRedis(static function ($connection) use ($payload): void {
        readCommand($connection);
        fwrite($connection, "*1\r\n$" . strlen($payload) . "\r\n" . $payload . "\r\n");
        readCommand($connection);
        fwrite($connection, "*1\r\n+ok\r\n");
    }, static function (RedisSocketExecutor $executor) use ($payload): void {
        expect(executeFixtureScript($executor, 'return {}', ['key'], [], false))->toBe([$payload]);
        expect(executeFixtureScript($executor, 'return {}', ['key'], [], false))->toBe(['ok']);
    });
});

test('a malformed NOSCRIPT acknowledgement after an actual Redis debit is not replayed', function (): void {
    $endpoint = getenv('REDIS_ENDPOINT');
    if ($endpoint === false || $endpoint === '') {
        test()->markTestSkipped('Requires real Redis.');
    }
    $space = new \Componenta\Redis\RedisKeyspace('malformed-ack:' . bin2hex(random_bytes(12)));
    $backend = new \Componenta\RateLimiter\Redis\RedisBackend(new RedisSocketExecutor($endpoint), $space);
    $key = \Componenta\RateLimiter\BucketKey::from('api', 'malformed-ack');
    $policy = new \Componenta\RateLimiter\Policy\FixedWindowPolicy(3, 60000);
    // Warm the exact Lua script so the forwarded EVALSHA executes it.
    expect($backend->inspect($key, $policy)->remaining)->toBe(3);
    try {
        fakeRedis(static function ($connection, $listener) use ($endpoint): void {
            $command = readCommand($connection);
            $primary = new \Componenta\Redis\Transport\Internal\RespConnection('tcp://' . $endpoint, 1.0, 1.0);
            if ($primary->request($command) !== ['ok', '1', '0', '2', '60000']) {
                throw new RuntimeException('Expected an actual committed Redis debit.');
            }
            // This is a deliberately invalid protocol frame, not a valid
            // server NOSCRIPT response or a simulation of a malicious
            // authoritative server. A malformed acknowledgement proves
            // nothing about whether the original command ran.
            fwrite($connection, "-NOSCRIPT invalid\nacknowledgement\r\n");
            $read = [$connection, $listener];
            $write = $except = null;
            if (stream_select($read, $write, $except, 2) !== 1 || $read[0] !== $connection
                || fread($connection, 1) !== '' || !feof($connection)) {
                throw new RuntimeException('Client attempted a replay after a committed debit.');
            }
        }, static function (RedisSocketExecutor $executor) use ($space, $key, $policy): void {
            $proxied = new \Componenta\RateLimiter\Redis\RedisBackend($executor, $space);
            expect(fn () => $proxied->consume($key, $policy, 1))->toThrow(IndeterminateOperationException::class);
        });
        expect($backend->inspect($key, $policy)->remaining)->toBe(2);
    } finally {
        $backend->reset($key, $policy);
    }
});


test('RESP cursor preserves all fields across packet boundaries and rejects trailing data after a large response', function (bool $trailing): void {
    // The maximum legal array with mixed bulk lengths, binary data and
    // empty values spans many parser refills. Force CRLF splits as well.
    $values = [];
    $wire = "*259\r\n";
    for ($i = 0; $i < 259; ++$i) {
        $length = $i % 5 === 0 ? 256 : $i % 17;
        $value = substr(str_repeat("a\r\n\0\xff", 52), 0, $length);
        $values[] = $value;
        $wire .= '$' . $length . "\r\n" . $value . "\r\n";
    }
    fakeRedis(static function ($connection) use ($wire, $trailing): void {
        readCommand($connection);
        // Keep the last complete frame and unsolicited suffix in one
        // write, with earlier fields delivered in awkward-sized packets.
        $last = strlen($wire) - 64;
        for ($offset = 0; $offset < $last; $offset += $size) {
            $size = min(4093, $last - $offset);
            if (fwrite($connection, substr($wire, $offset, $size)) !== $size) {
                throw new RuntimeException('Cannot deliver RESP fixture.');
            }
            usleep(1000);
        }
        $final = substr($wire, $last) . ($trailing ? "+unsolicited\r\n" : '');
        if (fwrite($connection, $final) !== strlen($final)) {
            throw new RuntimeException('Cannot deliver RESP suffix.');
        }
        if ($trailing) {
            if (fread($connection, 1) !== '' || !feof($connection)) {
                throw new RuntimeException('Unexpected buffered response was not rejected.');
            }
            return;
        }
        readCommand($connection);
        fwrite($connection, "*1\r\n$2\r\nok\r\n");
    }, static function (RedisSocketExecutor $executor) use ($values, $trailing): void {
        $script = 'return {}';
        if ($trailing) {
            expect(fn () => executeFixtureScript($executor, $script, ['key'], [], true))
                ->toThrow(RedisIndeterminateException::class);
            return;
        }
        expect(executeFixtureScript($executor, $script, ['key'], [], true))->toBe($values);
        expect(executeFixtureScript($executor, $script, ['key'], [], true))->toBe(['ok']);
    });
})->with([false, true]);


test('transport accepts exact key and argument count bounds without changing binary arguments', function (): void {
    $script = 'return {"ok"}';
    $keys = array_map(static fn (int $i): string => 'boundary:' . $i, range(1, 128));
    $args = array_fill(0, 1024, "a\r\n\0\xff");
    fakeRedis(static function ($connection) use ($script, $keys, $args): void {
        requireRedisCommand($connection, ['EVALSHA', sha1($script), '128', ...$keys, ...$args]);
        fwrite($connection, "*1\r\n$2\r\nok\r\n");
    }, static function (RedisSocketExecutor $executor) use ($script, $keys, $args): void {
        expect(fn () => executeFixtureScript($executor, $script, [...$keys, 'extra'], $args, true))
            ->toThrow(InvalidArgumentException::class);
        expect(fn () => executeFixtureScript($executor, $script, $keys, [...$args, 'extra'], true))
            ->toThrow(InvalidArgumentException::class);
        expect(executeFixtureScript($executor, $script, $keys, $args, true))->toBe(['ok']);
    });
});
