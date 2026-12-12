<?php

declare(strict_types=1);

use Componenta\Redis\RedisOperationEffect;
use Componenta\Redis\RedisScript;
use Componenta\Redis\RedisScriptExecutorInterface;

/** Controlled test and benchmark scripts exercise the original cache/redirect contract. */
function executeFixtureScript(
    RedisScriptExecutorInterface $executor,
    string $source,
    array $keys,
    array $arguments,
    bool $mutating,
): array {
    $reply = $executor->executeScript(
        new RedisScript($source, reservesTransportErrors: true),
        $keys,
        $arguments,
        $mutating ? RedisOperationEffect::MayMutate : RedisOperationEffect::ReadOnly,
    );
    if (!is_array($reply)) {
        throw new LogicException('Expected an array reply from the controlled Redis fixture.');
    }
    return $reply;
}
