<?php

declare(strict_types=1);

namespace Componenta\RateLimiter\Redis\Internal;

/** @internal Narrow bounded RESP2 transport for the rate-limit protocol. */
final class RespConnection
{
    /** @var resource */
    private $stream;
    private int $deadline = 0;

    public function __construct(string $uri, float $connectTimeout, private readonly float $commandTimeout)
    {
        $context = stream_context_create(['ssl' => [
            'verify_peer' => true, 'verify_peer_name' => true, 'allow_self_signed' => false,
        ]]);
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
    public function request(array $command): mixed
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
        return $this->read(0);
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
        // Read a bounded line without allowing a trickle of bytes to extend
        // the overall command deadline.
        $line = '';
        while (strlen($line) < 4096) {
            $line .= $this->exact(1);
            if (str_ends_with($line, "\r\n")) {
                return substr($line, 0, -2);
            }
        }
        throw new \RuntimeException('Oversized Redis reply line.');
    }

    private function exact(int $length): string
    {
        $value = '';
        while (($remaining = $length - strlen($value)) > 0) {
            $this->timeout();
            $part = @fread($this->stream, $remaining);
            if ($part === false || $part === '') {
                throw new \RuntimeException('Redis read failed.');
            }
            $value .= $part;
        }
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
