<?php

declare(strict_types=1);

namespace Componenta\RateLimiter\Redis\Internal;

/** @internal Redis Cluster CRC16/XMODEM, using only the first brace pair if nonempty. */
final class ClusterSlot
{
    public static function of(string $key): int
    {
        $start = strpos($key, '{');
        if ($start !== false) {
            $end = strpos($key, '}', $start + 1);
            if ($end !== false && $end > $start + 1) {
                $key = substr($key, $start + 1, $end - $start - 1);
            }
        }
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
