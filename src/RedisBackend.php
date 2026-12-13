<?php

declare(strict_types=1);

namespace Componenta\RateLimiter\Redis;

use Componenta\RateLimiter\RateLimitBackendInterface;
use Componenta\RateLimiter\Redis\Internal\SingleBucketOperations;

final class RedisBackend implements RateLimitBackendInterface
{
    use SingleBucketOperations;
}
