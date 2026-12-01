<?php

declare(strict_types=1);

namespace Componenta\RateLimiter\Redis;

use Componenta\RateLimiter\Exception\{BackendFailureException, IndeterminateOperationException};

/** Execute a trusted script on the primary; never replay an ambiguous write. */
interface RedisScriptExecutorInterface
{
    /**
     * @param non-empty-list<string> $keys
     * @param list<string> $arguments
     * @return array<array-key, mixed> Raw response; the backend validates the wire shape.
     * @throws BackendFailureException when no mutation could have committed
     * @throws IndeterminateOperationException when a mutation may have committed
     */
    public function execute(string $script, array $keys, array $arguments, bool $mutating): array;
}
