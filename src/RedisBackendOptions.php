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
        public int $maxBatchLogEntries = 4096,
    ) {
        // Hard ceilings bound work and state size, not elapsed wall-clock time.
        if ($maxLogEntries < 1 || $maxLogEntries > 8192
            || $maxBatchLogEntries < $maxLogEntries || $maxBatchLogEntries > 8192
            || $maxRecordBytes < 512 || $maxRecordBytes > 1048576
            || $maxBatchSize < 1 || $maxBatchSize > 128
            || $maxBatchBytes < $maxRecordBytes || $maxBatchBytes > 4194304
            || $maxRecoveryHorizonMilliseconds < 1 || $maxRecoveryHorizonMilliseconds > 4503599627370495) {
            throw new \InvalidArgumentException('Invalid Redis rate limiter resource bounds.');
        }
    }

    /** @return array{maxLogEntries: int, maxRecordBytes: int, maxBatchSize: int, maxBatchBytes: int, maxRecoveryHorizonMilliseconds: int, maxBatchLogEntries: int} */
    public function __serialize(): array
    {
        return [
            'maxLogEntries' => $this->maxLogEntries,
            'maxRecordBytes' => $this->maxRecordBytes,
            'maxBatchSize' => $this->maxBatchSize,
            'maxBatchBytes' => $this->maxBatchBytes,
            'maxRecoveryHorizonMilliseconds' => $this->maxRecoveryHorizonMilliseconds,
            'maxBatchLogEntries' => $this->maxBatchLogEntries,
        ];
    }

    /** @param array<array-key, mixed> $data */
    public function __unserialize(array $data): void
    {
        if (count($data) !== 6
            || !is_int($data['maxLogEntries'] ?? null)
            || !is_int($data['maxRecordBytes'] ?? null)
            || !is_int($data['maxBatchSize'] ?? null)
            || !is_int($data['maxBatchBytes'] ?? null)
            || !is_int($data['maxRecoveryHorizonMilliseconds'] ?? null)
            || !is_int($data['maxBatchLogEntries'] ?? null)) {
            throw new \InvalidArgumentException('Invalid serialized Redis backend options.');
        }

        $this->__construct(
            $data['maxLogEntries'],
            $data['maxRecordBytes'],
            $data['maxBatchSize'],
            $data['maxBatchBytes'],
            $data['maxRecoveryHorizonMilliseconds'],
            $data['maxBatchLogEntries'],
        );
    }
}
