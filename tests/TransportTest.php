<?php

declare(strict_types=1);

use Componenta\RateLimiter\Exception\{BackendFailureException, IndeterminateOperationException};
use Componenta\RateLimiter\Redis\Transport\RedisSocketExecutor;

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
function fakeRedis(callable $server, callable $client): void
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
        $client(new RedisSocketExecutor($endpoint, commandTimeout: 1.0));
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
        expect($executor->execute($script,['key'],[],true))->toBe(['ok']);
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
        expect(fn () => $executor->execute('return {"ok"}',['key'],[],true))->toThrow(IndeterminateOperationException::class);
    });
});

test('lost read response is not a possible quota debit', function (): void {
    fakeRedis(static function ($connection): void {
        readCommand($connection);
        fclose($connection);
    }, static function (RedisSocketExecutor $executor): void {
        expect(fn () => $executor->execute('return {"ok"}',['key'],[],false))->toThrow(BackendFailureException::class);
    });
});
