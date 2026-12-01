<?php

declare(strict_types=1);

use Componenta\RateLimiter\BucketKey;
use Componenta\RateLimiter\Exception\BackendFailureException;
use Componenta\RateLimiter\Policy\FixedWindowPolicy;
use Componenta\RateLimiter\Redis\{RedisBackend, RedisKeyspace};
use Componenta\RateLimiter\Redis\Transport\RedisSocketExecutor;

/**
 * Do not suppress arbitrary diagnostics in the suite. OpenSSL reports expected
 * certificate/connection failures as warnings even with @ on the socket call.
 */
function expectTlsConnectionFailure(callable $operation): void
{
    $unexpected = [];
    set_error_handler(static function (int $severity, string $message) use (&$unexpected): bool {
        $expected = str_starts_with($message, 'stream_socket_client():')
            || str_starts_with($message, 'fwrite(): SSL')
            || str_starts_with($message, 'fread(): SSL');
        if ($severity !== E_WARNING || !$expected) {
            $unexpected[] = $message;
        }
        return true;
    });
    try {
        expect($operation)->toThrow(BackendFailureException::class);
    } finally {
        restore_error_handler();
    }
    expect($unexpected)->toBe([]);
}

test('TLS options reject configurations that cannot authenticate the connection', function (): void {
    $file = __FILE__;
    expect(fn () => new RedisSocketExecutor(tlsCaFile: $file))->toThrow(InvalidArgumentException::class);
    expect(fn () => new RedisSocketExecutor(tls: true, tlsCaFile: $file . '.missing'))->toThrow(InvalidArgumentException::class);
    expect(fn () => new RedisSocketExecutor(tls: true, tlsClientKey: $file))->toThrow(InvalidArgumentException::class);
});

test('real Redis TLS validates CA and peer identity and supports mutual TLS', function (): void {
    $endpoint = getenv('REDIS_TLS_ENDPOINT');
    $dir = getenv('REDIS_TLS_FIXTURES');
    if ($endpoint === false || $endpoint === '' || $dir === false || $dir === '') {
        test()->markTestSkipped('Requires disposable TLS Redis and generated certificates.');
    }
    $key = BucketKey::from('tls', 'client');
    $space = new RedisKeyspace('tls:' . bin2hex(random_bytes(8)));
    $policy = new FixedWindowPolicy(3, 60000);
    $make = static fn (string $node, string $ca, ?string $certificate, ?string $privateKey) =>
        new RedisBackend(new RedisSocketExecutor(
            $node, tls: true, tlsCaFile: $ca,
            tlsClientCertificate: $certificate, tlsClientKey: $privateKey,
        ), $space);
    $ca = $dir . '/ca.crt';
    $cert = $dir . '/client.crt';
    $privateKey = $dir . '/client.key';
    $valid = $make($endpoint, $ca, $cert, $privateKey);
    try {
        expect($valid->consume($key, $policy, 1)->accepted)->toBeTrue();
        // Certificate contains DNS:localhost, deliberately not IP:127.0.0.1.
        $wrongHost = $make(str_replace('localhost', '127.0.0.1', $endpoint), $ca, $cert, $privateKey);
        $wrongCa = $make($endpoint, $dir . '/other-ca.crt', $cert, $privateKey);
        $noClientCertificate = $make($endpoint, $ca, null, null);
        expectTlsConnectionFailure(fn () => $wrongHost->consume($key, $policy, 1));
        expectTlsConnectionFailure(fn () => $wrongCa->consume($key, $policy, 1));
        // With TLS 1.3 the server may reject a missing client certificate only
        // after the TLS handshake appears successful locally; then a submitted
        // mutation is conservatively indeterminate. Use read-only inspection.
        expectTlsConnectionFailure(fn () => $noClientCertificate->inspect($key, $policy));
        expect($valid->inspect($key, $policy)->remaining)->toBe(2);
    } finally {
        $valid->reset($key, $policy);
    }
});


test('an unresponsive TLS peer cannot consume the default PHP socket timeout', function (): void {
    if (getenv('REDIS_TLS_ENDPOINT') === false || !function_exists('pcntl_fork')) {
        test()->markTestSkipped('Requires TLS test environment and pcntl.');
    }
    $listener = stream_socket_server('tcp://127.0.0.1:0', $errno, $error);
    if ($listener === false) {
        throw new RuntimeException('Cannot open TLS timeout fixture.');
    }
    $endpoint = stream_socket_get_name($listener, false);
    $pid = pcntl_fork();
    if ($pid === -1) {
        fclose($listener);
        throw new RuntimeException('Cannot fork TLS timeout fixture.');
    }
    if ($pid === 0) {
        $peer = stream_socket_accept($listener, 3.0);
        if ($peer === false) {
            fclose($listener);
            exit(1);
        }
        // Keep TCP alive but deliberately never answer the TLS ClientHello.
        usleep(2500000);
        fclose($peer);
        fclose($listener);
        exit(0);
    }

    fclose($listener);
    try {
        $executor = new RedisSocketExecutor($endpoint, tls: true, connectTimeout: 0.15, commandTimeout: 1.0);
        $started = hrtime(true);
        expectTlsConnectionFailure(fn () => $executor->execute('return {"ok"}', ['tls-timeout'], [], true));
        $elapsed = (hrtime(true) - $started) / 1e9;
        // Allow substantial scheduler slack but not a full wait for EOF.
        expect($elapsed)->toBeLessThan(1.5);
    } finally {
        pcntl_waitpid($pid, $status);
        expect(pcntl_wifexited($status) && pcntl_wexitstatus($status) === 0)->toBeTrue();
    }
});
