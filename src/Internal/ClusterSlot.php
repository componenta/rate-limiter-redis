<?php

declare(strict_types=1);

namespace Componenta\RateLimiter\Redis\Internal;

/** @internal Redis Cluster CRC16/XMODEM, using only the first brace pair if nonempty. */
final class ClusterSlot
{
    public static function of(string $key): int
    {
        return self::crc(self::material($key));
    }

    /** @param non-empty-list<string> $keys */
    public static function common(array $keys): ?int
    {
        $material = self::material($keys[0]);
        $slot = self::crc($material);
        for ($i = 1, $count = count($keys); $i < $count; ++$i) {
            $next = self::material($keys[$i]);
            // Exact byte equality is sufficient, but not necessary: distinct
            // hash materials can collide in the same Redis Cluster slot.
            if ($next !== $material && self::crc($next) !== $slot) {
                return null;
            }
        }
        return $slot;
    }

    private static function material(string $key): string
    {
        $start = strpos($key, '{');
        if ($start !== false) {
            $end = strpos($key, '}', $start + 1);
            if ($end !== false && $end > $start + 1) {
                return substr($key, $start + 1, $end - $start - 1);
            }
        }
        return $key;
    }

    private static function crc(string $key): int
    {
        $crc = 0;
        for ($i = 0, $n = strlen($key); $i < $n; ++$i) {
            // Fold eight CRC16/XMODEM polynomial steps into one byte
            // transition. The intermediate x is an unsigned byte.
            $x = ($crc >> 8) ^ ord($key[$i]);
            $x ^= $x >> 4;
            $crc = (($crc << 8) ^ ($x << 12) ^ ($x << 5) ^ $x) & 0xffff;
        }
        return $crc & 0x3fff;
    }
}
