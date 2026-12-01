<?php

declare(strict_types=1);

namespace Componenta\RateLimiter\Redis;

final readonly class RedisBackendOptions
{
    public function __construct(
        public int $maxLogEntries = 1024,
        public int $maxRecordBytes = 65536,
        public int $maxBatchSize = 128,
        public int $maxBatchBytes = 1048576,
        public int $maxRecoveryHorizonMilliseconds = 86400000,
    ) {
        // Hard ceilings bound execution time/size even when misconfigured.
        if ($maxLogEntries < 1 || $maxLogEntries > 8192
            || $maxRecordBytes < 512 || $maxRecordBytes > 1048576
            || $maxBatchSize < 1 || $maxBatchSize > 128
            || $maxBatchBytes < $maxRecordBytes || $maxBatchBytes > 4194304
            || $maxRecoveryHorizonMilliseconds < 1 || $maxRecoveryHorizonMilliseconds > 4503599627370495) {
            throw new \InvalidArgumentException('Invalid Redis rate limiter resource bounds.');
        }
    }
}
