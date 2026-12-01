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

    /** @param array{cafile?: string, local_cert?: string, local_pk?: string} $tlsOptions */
    public function __construct(string $uri, float $connectTimeout, private readonly float $commandTimeout, array $tlsOptions = [])
    {
        $ssl = [
            'verify_peer' => true, 'verify_peer_name' => true, 'allow_self_signed' => false,
        ];
        if (str_starts_with($uri, 'tls://')) {
            // Keep identity validation enabled and exclude obsolete TLS versions.
            $ssl['crypto_method'] = STREAM_CRYPTO_METHOD_TLSv1_2_CLIENT | STREAM_CRYPTO_METHOD_TLSv1_3_CLIENT;
            // PHP's implicit peer-name extraction from a bracketed IPv6
            // socket URI can fail to match an otherwise correct IP SAN.
            // Use the unbracketed literal as the certificate identity,
            // never a DNS alias or an option supplied by the caller.
            if (preg_match('/\Atls:\/\/\[([0-9A-Fa-f:.]+)\]:[0-9]+\z/', $uri, $matches) === 1) {
                $ssl['peer_name'] = $matches[1];
            }
            $ssl += $tlsOptions;
        }
        $context = stream_context_create(['ssl' => $ssl]);
        $stream = @stream_socket_client($uri, $errno, $error, $connectTimeout, STREAM_CLIENT_CONNECT, $context);
        if ($stream === false) {
            throw new \RuntimeException('Redis connection failed.');
        }
        $this->stream = $stream;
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
        if ($this->buffer !== '') {
            throw new \RuntimeException('Unexpected trailing Redis reply data.');
        }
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
            $end = strpos($this->buffer, "\r\n");
            if ($end !== false) {
                if ($end > 4094) {
                    throw new \RuntimeException('Oversized Redis reply line.');
                }
                $line = substr($this->buffer, 0, $end);
                // A control line may contain neither CR nor LF before its
                // terminator. In particular, never interpret a malformed
                // error as a known pre-execution rejection such as NOSCRIPT.
                if (strcspn($line, "\r\n") !== strlen($line)) {
                    throw new \RuntimeException('Malformed Redis reply line.');
                }
                $this->buffer = substr($this->buffer, $end + 2);
                return $line;
            }
            if (strlen($this->buffer) >= 4096) {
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
        $this->buffer .= $part;
    }

    private function exact(int $length): string
    {
        while (strlen($this->buffer) < $length) {
            $this->readMore();
        }
        $value = substr($this->buffer, 0, $length);
        $this->buffer = substr($this->buffer, $length);
        return $value;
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
        $value = $this->exact($length);
        if ($this->exact(2) !== "\r\n") {
            throw new \RuntimeException('Invalid Redis bulk terminator.');
        }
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
