<?php

declare(strict_types=1);

namespace Componenta\RateLimiter\Redis\Internal;

/** @internal Redis Cluster CRC16/XMODEM, including the first nonempty hash tag. */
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
            $crc ^= ord($key[$i]) << 8;
            for ($bit = 0; $bit < 8; ++$bit) {
                $crc = (($crc << 1) ^ (($crc & 0x8000) !== 0 ? 0x1021 : 0)) & 0xffff;
            }
        }
        return $crc & 0x3fff;
    }
}
