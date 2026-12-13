<?php

declare(strict_types=1);

namespace Componenta\RateLimiter\Redis;

use Componenta\RateLimiter\{AtomicMultiBucketBackendInterface, CompositeRateLimitResult, RateLimitBackendInterface, RateLimitBatch};
use Componenta\RateLimiter\Redis\Internal\SingleBucketOperations;

/** Multi-key writes require Redis 8.4+ and a single atomic consistency domain. */
final class RedisAtomicBackend implements RateLimitBackendInterface, AtomicMultiBucketBackendInterface
{
    use SingleBucketOperations;

    public function consumeMany(RateLimitBatch $batch): CompositeRateLimitResult
    {
        return $this->engine->consume($batch->charges);
    }
}
