<?php

declare(strict_types=1);

namespace Componenta\RateLimiter\Redis\Internal;

use Componenta\RateLimiter\Exception\BackendFailureException;

/** @internal Load the packaged, trusted script before any Redis operation. */
final class ScriptSource
{
    public static function load(string $path): string
    {
        try {
            $script = @file_get_contents($path);
        } catch (\Throwable $e) {
            throw new BackendFailureException('Rate limiter script unavailable.', 0, $e);
        }
        if ($script === false || $script === '') {
            throw new BackendFailureException('Rate limiter script unavailable.');
        }
        return $script;
    }
}
