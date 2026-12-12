<?php

declare(strict_types=1);

require_once __DIR__ . '/Support/ScriptFixture.php';

use Componenta\RateLimiter\BucketKey;
use Componenta\RateLimiter\Exception\BackendFailureException;
use Componenta\RateLimiter\Policy\FixedWindowPolicy;
use Componenta\RateLimiter\Redis\RedisBackend;
use Componenta\Redis\RedisKeyspace;
use Componenta\Redis\Transport\RedisSocketExecutor;

/**
 * Do not suppress arbitrary diagnostics in the suite. OpenSSL reports expected
 * certificate/connection failures as warnings even with @ on the socket call.
 */
function expectTlsConnectionFailure(callable $operation, string $expectedClass = BackendFailureException::class): void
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
        expect($operation)->toThrow($expectedClass);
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


function expectTlsTransportFailure(callable $operation): void
{
    expectTlsConnectionFailure($operation, \Componenta\Redis\Exception\RedisNotExecutedException::class);
}

test('an unresponsive TLS peer cannot consume the default PHP socket timeout', function (float $connectTimeout): void {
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
        $executor = new RedisSocketExecutor($endpoint, tls: true, connectTimeout: $connectTimeout, commandTimeout: 1.0);
        $started = hrtime(true);
        expectTlsTransportFailure(fn () => executeFixtureScript($executor, 'return {"ok"}', ['tls-timeout'], [], true));
        $elapsed = (hrtime(true) - $started) / 1e9;
        // Allow substantial scheduler slack but not a full wait for EOF.
        expect($elapsed)->toBeLessThan(1.5);
    } finally {
        pcntl_waitpid($pid, $status);
        expect(pcntl_wifexited($status) && pcntl_wexitstatus($status) === 0)->toBeTrue();
    }
})->with([0.15, 0.0000001]);


/**
 * Exercise real IPv6 TLS handshakes using generated certificates and a small
 * PHP TLS peer. No real Redis admin settings or external hosts are required.
 * The peer must observe a command only on the authenticated connection.
 */
function ipv6TlsPeer(string $certificate, string $key, int $protocol, bool $valid, callable $client, string $host = '[::1]'): void
{
    $context = stream_context_create(['ssl' => [
        'local_cert' => $certificate,
        'local_pk' => $key,
        'verify_peer' => false,
    ]]);
    $listener = @stream_socket_server('tcp://' . $host . ':0', $errno, $error, STREAM_SERVER_BIND | STREAM_SERVER_LISTEN, $context);
    if ($listener === false) {
        test()->markTestSkipped('Requires IPv6 loopback.');
    }
    $endpoint = stream_socket_get_name($listener, false);
    $pid = pcntl_fork();
    if ($pid === -1) {
        fclose($listener);
        throw new RuntimeException('Cannot fork IPv6 TLS fixture.');
    }
    if ($pid === 0) {
        $peer = stream_socket_accept($listener, 3.0);
        if ($peer === false) {
            fclose($listener);
            exit(1);
        }
        stream_set_timeout($peer, 3);
        try {
            // Expected handshake failures on negative cases are local to
            // this child. Never interpret a warning as a successful test.
            set_error_handler(static fn (): bool => true);
            try {
                $secured = stream_socket_enable_crypto($peer, true, $protocol);
                if ($secured !== true) {
                    exit($valid ? 2 : 0);
                }
                $line = fgets($peer);
            } finally {
                restore_error_handler();
            }
            if (!$valid) {
                // In TLS 1.3 the server can finish its handshake before
                // the client's certificate-name check; no command is safe.
                exit($line === false || $line === '' ? 0 : 3);
            }
            $script = 'return {"ok"}';
            $expected = ['EVALSHA', sha1($script), '1', 'ipv6-tls'];
            if ($line !== "*4\r\n") {
                exit(4);
            }
            foreach ($expected as $part) {
                if (fgets($peer) !== '$' . strlen($part) . "\r\n") {
                    exit(5);
                }
                $read = '';
                while (strlen($read) < strlen($part) + 2) {
                    $chunk = fread($peer, strlen($part) + 2 - strlen($read));
                    if ($chunk === false || $chunk === '') {
                        exit(6);
                    }
                    $read .= $chunk;
                }
                if ($read !== $part . "\r\n") {
                    exit(7);
                }
            }
            exit(fwrite($peer, "*1\r\n$2\r\nok\r\n") === 12 ? 0 : 8);
        } finally {
            fclose($peer);
            fclose($listener);
        }
    }

    fclose($listener);
    try {
        $client($endpoint);
    } finally {
        pcntl_waitpid($pid, $status);
        expect(pcntl_wifexited($status))->toBeTrue();
        expect(pcntl_wexitstatus($status))->toBe(0);
    }
}

test('IPv6 TLS verifies the literal IP SAN for both supported TLS versions', function (int $protocol): void {
    $dir = getenv('REDIS_TLS_FIXTURES');
    if ($dir === false || $dir === '' || !function_exists('pcntl_fork')) {
        test()->markTestSkipped('Requires TLS fixtures and pcntl.');
    }
    $ca = $dir . '/ca.crt';
    $operation = static fn (RedisSocketExecutor $executor): array => executeFixtureScript($executor, 'return {"ok"}', ['ipv6-tls'], [], true);

    ipv6TlsPeer($dir . '/ipv6.crt', $dir . '/ipv6.key', $protocol, true,
        static function (string $endpoint) use ($ca, $operation): void {
            $executor = new RedisSocketExecutor($endpoint, tls: true, tlsCaFile: $ca);
            expect($operation($executor))->toBe(['ok']);
            $executor->close();
        });

    // Same trusted CA but DNS-only certificate: a certificate for localhost
    // must not be accepted for the literal address ::1.
    ipv6TlsPeer($dir . '/server.crt', $dir . '/server.key', $protocol, false,
        static function (string $endpoint) use ($ca, $operation): void {
            $executor = new RedisSocketExecutor($endpoint, tls: true, tlsCaFile: $ca);
            expectTlsTransportFailure(fn () => $operation($executor));
        });
})->with([STREAM_CRYPTO_METHOD_TLSv1_2_SERVER, STREAM_CRYPTO_METHOD_TLSv1_3_SERVER]);


test('trusted certificates with a matching common name but missing or wrong typed SAN never receive AUTH or Lua', function (int $protocol): void {
    $dir = getenv('REDIS_TLS_FIXTURES');
    if ($dir === false || $dir === '' || !function_exists('pcntl_fork')) {
        test()->markTestSkipped('Requires TLS fixtures and pcntl.');
    }
    $ca = $dir . '/ca.crt';
    foreach ([
        ['cn-ipv6', '[::1]', false, false],
        ['wrong-ipv6-san', '[::1]', false, false],
        ['cn-ipv4', '127.0.0.1', false, false],
        ['wrong-ipv4-san', '127.0.0.1', false, false],
        ['cn-dns', '127.0.0.1', true, false],
        ['wrong-dns-san', '127.0.0.1', true, false],
        ['ipv4', '127.0.0.1', false, true],
        ['server', '127.0.0.1', true, true],
    ] as [$name,$listen,$dns,$valid]) {
        ipv6TlsPeer($dir . '/' . $name . '.crt', $dir . '/' . $name . '.key', $protocol, $valid,
            static function (string $endpoint) use ($ca,$dns,$valid): void {
                if ($dns) {
                    $endpoint = str_replace('127.0.0.1', 'localhost', $endpoint);
                }
                // On rejection even authentication must not be sent.
                $executor = new RedisSocketExecutor($endpoint, tls: true, tlsCaFile: $ca,
                    password: $valid ? null : 'test-only-password');
                $call = static fn () => executeFixtureScript($executor, 'return {"ok"}', ['ipv6-tls'], [], true);
                if ($valid) {
                    expect($call())->toBe(['ok']);
                    $executor->close();
                } else {
                    expectTlsTransportFailure($call);
                }
            }, $listen);
    }
})->with([STREAM_CRYPTO_METHOD_TLSv1_2_SERVER, STREAM_CRYPTO_METHOD_TLSv1_3_SERVER]);


test('absolute DNS endpoint retains its resolver name but verifies the undotted certificate identity', function (int $protocol): void {
    $dir = getenv('REDIS_TLS_FIXTURES');
    if ($dir === false || $dir === '' || !function_exists('pcntl_fork')) {
        test()->markTestSkipped('Requires generated certificate fixtures and pcntl.');
    }
    // The setup script maps both spellings to the loopback address in
    // /etc/hosts. No dependency on an external DNS server.
    $name = 'rl-absolute.test.';
    expect(gethostbyname($name))->toBe('127.0.0.1');
    foreach ([['absolute-dns', true], ['absolute-dns-wrong', false]] as [$file, $valid]) {
        ipv6TlsPeer($dir . '/' . $file . '.crt', $dir . '/' . $file . '.key', $protocol, $valid,
            static function (string $endpoint) use ($dir, $name, $valid): void {
                $node = str_replace('127.0.0.1', $name, $endpoint);
                $executor = new RedisSocketExecutor($node, tls: true, tlsCaFile: $dir . '/ca.crt',
                    password: $valid ? null : 'test-only-password');
                expect($executor->__debugInfo()['seed'])->toBe($node);
                $call = static fn () => executeFixtureScript($executor, 'return {"ok"}', ['ipv6-tls'], [], true);
                if ($valid) {
                    expect($call())->toBe(['ok']);
                    $executor->close();
                } else {
                    expectTlsTransportFailure($call);
                }
            }, '127.0.0.1');
    }
})->with([STREAM_CRYPTO_METHOD_TLSv1_2_SERVER, STREAM_CRYPTO_METHOD_TLSv1_3_SERVER]);
