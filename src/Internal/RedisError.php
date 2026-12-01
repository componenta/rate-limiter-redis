<?php

declare(strict_types=1);

namespace Componenta\RateLimiter\Redis\Internal;

/** @internal A complete top-level RESP2 error, not a transport failure. */
final readonly class RedisError
{
    public function __construct(public string $message) {}
}
