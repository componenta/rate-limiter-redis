<?php

declare(strict_types=1);

namespace Componenta\RateLimiter\Redis\Internal;

/** @internal Narrow bounded RESP2 transport for the rate-limit protocol. */
final class RespConnection
{
    /** @var resource */
    private $stream;
    private int $deadline = 0;
    private string $buffer = '';
    private int $offset = 0;

    /** @param array{cafile?: string, local_cert?: string, local_pk?: string} $tlsOptions */
    public function __construct(string $uri, float $connectTimeout, private readonly float $commandTimeout, array $tlsOptions = [])
    {
        $ssl = [
            'verify_peer' => true, 'verify_peer_name' => true, 'allow_self_signed' => false,
        ];
        $peerName = null;
        if (str_starts_with($uri, 'tls://')) {
            if (preg_match('/\Atls:\/\/(\[[0-9A-Fa-f:.]+\]|[A-Za-z0-9.-]+):[0-9]+\z/', $uri, $matches) !== 1) {
                throw new \RuntimeException('Invalid Redis TLS endpoint.');
            }
            $peerName = trim($matches[1], '[]');
            // A root dot makes the socket's DNS lookup absolute, but is
            // not part of the certificate's reference identity or SNI.
            // Retain the original URI and allowlist entry unchanged.
            if (str_ends_with($peerName, '.')) {
                if (!DnsName::isUnambiguous($peerName)) {
                    throw new \RuntimeException('Invalid Redis TLS DNS identity.');
                }
                $peerName = substr($peerName, 0, -1);
            }
            // Keep native chain/name checks enabled. Explicit peer_name
            // also avoids PHP's bracketed IPv6 URI extraction problem.
            $ssl['crypto_method'] = STREAM_CRYPTO_METHOD_TLSv1_2_CLIENT | STREAM_CRYPTO_METHOD_TLSv1_3_CLIENT;
            $ssl['peer_name'] = $peerName;
            $ssl['capture_peer_cert'] = true;
            $ssl += $tlsOptions;
        }
        $context = stream_context_create(['ssl' => $ssl]);
        // PHP converts the connection timeout to a timeval. A positive
        // sub-microsecond value otherwise truncates to zero, which can
        // remove the deadline during the TLS handshake.
        $stream = @stream_socket_client($uri, $errno, $error, max(0.000001, $connectTimeout), STREAM_CLIENT_CONNECT, $context);
        if ($stream === false) {
            throw new \RuntimeException('Redis connection failed.');
        }
        $this->stream = $stream;
        if ($peerName !== null) {
            $sslOptions = stream_context_get_options($stream)['ssl'] ?? null;
            $certificate = is_array($sslOptions) ? ($sslOptions['peer_certificate'] ?? null) : null;
            if (!$certificate instanceof \OpenSSLCertificate || !TlsCertificateIdentity::matches($certificate, $peerName)) {
                $this->close();
                throw new \RuntimeException('Redis certificate subject alternative name does not match the endpoint.');
            }
        }
        if (!stream_set_blocking($stream, true)) {
            $this->close();
            throw new \RuntimeException('Cannot configure Redis socket.');
        }
    }

    /** @param non-empty-list<string> $command */
    public function request(#[\SensitiveParameter] array $command): mixed
    {
        $this->deadline = hrtime(true) + (int) ceil($this->commandTimeout * 1_000_000_000);
        $parts = ['*' . count($command) . "\r\n"];
        foreach ($command as $arg) {
            $parts[] = '$' . strlen($arg) . "\r\n" . $arg . "\r\n";
        }
        $wire = implode('', $parts);
        $length = strlen($wire);
        for ($offset = 0; $offset < $length;) {
            $this->timeout();
            $sent = @fwrite($this->stream, substr($wire, $offset, 65536));
            if ($sent === false || $sent === 0) {
                throw new \RuntimeException('Redis write failed.');
            }
            $offset += $sent;
        }
        $reply = $this->read(0);
        // fread() may consume a larger packet into PHP's stream buffer
        // than it returns to our parser. Do not trust a complete reply
        // (especially a replay-authorizing error) while either buffer
        // already contains additional bytes.
        if ($this->offset !== strlen($this->buffer) || stream_get_meta_data($this->stream)['unread_bytes'] > 0) {
            throw new \RuntimeException('Unexpected trailing Redis reply data.');
        }
        $this->buffer = '';
        $this->offset = 0;
        return $reply;
    }

    private function timeout(): void
    {
        $remaining = $this->deadline - hrtime(true);
        if ($remaining <= 0) {
            throw new \RuntimeException('Redis command deadline exceeded.');
        }
        $microseconds = max(1, intdiv($remaining, 1000));
        if (!stream_set_timeout($this->stream, intdiv($microseconds, 1000000), $microseconds % 1000000)) {
            throw new \RuntimeException('Cannot configure Redis socket timeout.');
        }
    }

    private function line(): string
    {
        // Bounded packet buffering avoids per-byte socket timeout changes.
        // Recompute the remaining deadline before every underlying read.
        while (true) {
            $end = strpos($this->buffer, "\r\n", $this->offset);
            if ($end !== false) {
                if ($end - $this->offset > 4094) {
                    throw new \RuntimeException('Oversized Redis reply line.');
                }
                $line = substr($this->buffer, $this->offset, $end - $this->offset);
                // A control line may contain neither CR nor LF before its
                // terminator. In particular, never interpret a malformed
                // error as a known pre-execution rejection such as NOSCRIPT.
                if (strcspn($line, "\r\n") !== strlen($line)) {
                    throw new \RuntimeException('Malformed Redis reply line.');
                }
                $this->offset = $end + 2;
                return $line;
            }
            if (strlen($this->buffer) - $this->offset >= 4096) {
                throw new \RuntimeException('Oversized Redis reply line.');
            }
            $this->readMore();
        }
    }

    private function readMore(): void
    {
        $this->timeout();
        $part = @fread($this->stream, 4096);
        if ($part === false || $part === '') {
            throw new \RuntimeException('Redis read failed.');
        }
        // Compact only at a refill boundary, not for each parsed field.
        // Keep the entire unread suffix, including a split CRLF terminator.
        if ($this->offset !== 0) {
            $this->buffer = substr($this->buffer, $this->offset);
            $this->offset = 0;
        }
        $this->buffer .= $part;
    }

    private function count(string $line, int $max): int
    {
        if (preg_match('/\A(?:0|[1-9][0-9]{0,15})\z/', $line) !== 1 || (int) $line > $max) {
            throw new \RuntimeException('Invalid Redis reply length.');
        }
        return (int) $line;
    }

    private function read(int $depth): mixed
    {
        $line = $this->line();
        $value = substr($line, 1);
        return match ($line[0] ?? '') {
            '+' => $value,
            '-' => $depth === 0 ? new RedisError($value) : throw new \RuntimeException('Unexpected nested Redis error.'),
            ':' => $this->count($value, 4503599627370495),
            '$' => $value === '-1' ? null : $this->bulk($this->count($value, 256)),
            '*' => $depth === 0 ? $this->array($this->count($value, 259)) : throw new \RuntimeException('Unexpected nested Redis array.'),
            default => throw new \RuntimeException('Unsupported Redis reply.'),
        };
    }

    private function bulk(int $length): string
    {
        while (strlen($this->buffer) - $this->offset < $length + 2) {
            $this->readMore();
        }
        if (substr_compare($this->buffer, "\r\n", $this->offset + $length, 2) !== 0) {
            throw new \RuntimeException('Invalid Redis bulk terminator.');
        }
        $value = substr($this->buffer, $this->offset, $length);
        $this->offset += $length + 2;
        return $value;
    }

    /** @return list<mixed> */
    private function array(int $length): array
    {
        $result = [];
        for ($i = 0; $i < $length; ++$i) {
            $result[] = $this->read(1);
        }
        return $result;
    }

    public function close(): void
    {
        if (is_resource($this->stream)) {
            fclose($this->stream);
        }
    }

    public function __destruct()
    {
        $this->close();
    }

    private function __clone(): void {}
}
