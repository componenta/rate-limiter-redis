<?php

declare(strict_types=1);

namespace Componenta\RateLimiter\Redis\Internal;

use Componenta\RateLimiter\{CompositeRateLimitResult, RateLimitCharge, RateLimitSnapshot};
use Componenta\RateLimiter\Exception\{BackendCapacityException, BackendFailureException, ClockRegressionException, IndeterminateOperationException, InvalidStoredStateException, PolicyMismatchException, UnsupportedPolicyException};
use Componenta\RateLimiter\Policy\{FixedWindowPolicy, GcraPolicy, SlidingWindowCounterPolicy, SlidingWindowLogPolicy, TokenBucketPolicy};
use Componenta\RateLimiter\Redis\{RedisBackendOptions, RedisKeyspace, RedisScriptExecutorInterface};

/** @internal */
final class Engine
{
    private readonly string $script;

    public function __construct(
        private readonly RedisScriptExecutorInterface $executor,
        private readonly RedisKeyspace $keyspace,
        private readonly RedisBackendOptions $options,
    ) {
        $script = file_get_contents(__DIR__ . '/../../resources/lua/transition.lua');
        if ($script === false || $script === '') {
            throw new BackendFailureException('Rate limiter script unavailable.');
        }
        $this->script = $script;
    }

    /** @param non-empty-list<RateLimitCharge> $charges */
    public function consume(array $charges): CompositeRateLimitResult
    {
        $response = $this->run('consume', $charges);
        try {
            if (count($response) !== 3 + count($charges) * 2 || $response[0] !== 'ok'
                || !in_array($response[1], ['0', '1'], true)) {
                throw new \UnexpectedValueException('Invalid consume response.');
            }
            $accepted = $response[1] === '1';
            $retry = self::integer($response[2]);
            $snapshots = [];
            $maxDeniedReset = 0;
            $minRetry = 0;
            foreach ($charges as $i => $charge) {
                $snapshot = self::snapshot($charge, $response[3 + $i * 2], $response[4 + $i * 2]);
                if ($accepted && $snapshot->remaining > $snapshot->limit - $charge->cost) {
                    throw new \UnexpectedValueException('Impossible accepted quota.');
                }
                if ($accepted && $charge->policy instanceof SlidingWindowLogPolicy
                    && $snapshot->resetAfterMilliseconds !== $charge->policy->windowMilliseconds) {
                    throw new \UnexpectedValueException('Impossible accepted log recovery delay.');
                }
                if (!$accepted && $snapshot->remaining < $charge->cost) {
                    $maxDeniedReset = max($maxDeniedReset, $snapshot->resetAfterMilliseconds);
                    if ($charge->policy instanceof FixedWindowPolicy) {
                        $minRetry = max($minRetry, $snapshot->resetAfterMilliseconds);
                    }
                }
                $snapshots[] = $snapshot;
            }
            if (!$accepted && ($maxDeniedReset === 0 || $retry > $maxDeniedReset || $retry < $minRetry)) {
                throw new \UnexpectedValueException('Impossible denied quota.');
            }
            return new CompositeRateLimitResult($accepted, $snapshots, $retry);
        } catch (\Throwable $e) {
            throw new IndeterminateOperationException('Invalid response to a mutating Redis operation.', 0, $e);
        }
    }

    public function inspect(RateLimitCharge $charge): RateLimitSnapshot
    {
        $response = $this->run('inspect', [$charge]);
        try {
            if (count($response) !== 3 || $response[0] !== 'ok') {
                throw new \UnexpectedValueException('Invalid inspect response.');
            }
            return self::snapshot($charge, $response[1], $response[2]);
        } catch (\Throwable $e) {
            throw new BackendFailureException('Invalid Redis inspection response.', 0, $e);
        }
    }

    public function reset(RateLimitCharge $charge): void
    {
        if ($this->run('reset', [$charge]) !== ['ok']) {
            throw new IndeterminateOperationException('Invalid Redis reset response.');
        }
    }

    private static function horizon(RateLimitCharge $charge): int
    {
        $policy = $charge->policy;
        if ($policy instanceof TokenBucketPolicy || $policy instanceof GcraPolicy) {
            $credits = $policy->capacity * $policy->refillPeriodMilliseconds;
            $rate = $policy->refillTokens;
            return intdiv($credits, $rate) + (int) ($credits % $rate !== 0);
        }
        return $policy instanceof SlidingWindowCounterPolicy
            ? 2 * $policy->windowMilliseconds
            : $policy->windowMilliseconds;
    }

    private static function snapshot(RateLimitCharge $charge, mixed $remaining, mixed $reset): RateLimitSnapshot
    {
        $snapshot = new RateLimitSnapshot($charge->policy->capacity, self::integer($remaining), self::integer($reset));
        if ($snapshot->resetAfterMilliseconds > self::horizon($charge)) {
            throw new \UnexpectedValueException('Recovery delay exceeds policy horizon.');
        }
        return $snapshot;
    }

    private static function integer(mixed $value): int
    {
        if (!is_string($value) || preg_match('/\A(?:0|[1-9][0-9]{0,15})\z/', $value) !== 1
            || (int) $value > 4503599627370495) {
            throw new \UnexpectedValueException('Invalid Redis integer.');
        }
        return (int) $value;
    }

    /** @param non-empty-list<RateLimitCharge> $charges
     * @return list<mixed>
     */
    private function run(string $operation, array $charges): array
    {
        if (count($charges) > $this->options->maxBatchSize) {
            throw new UnsupportedPolicyException('Batch size exceeds backend bound.');
        }

        $keys = [];
        $arguments = [$operation, (string) $this->options->maxLogEntries,
            (string) $this->options->maxRecordBytes, (string) $this->options->maxBatchBytes,
            (string) $this->options->maxRecoveryHorizonMilliseconds,
            (string) $this->options->maxBatchLogEntries];
        foreach ($charges as $charge) {
            $policy = $charge->policy;
            $algorithm = match (true) {
                $policy instanceof FixedWindowPolicy => 'fixed',
                $policy instanceof SlidingWindowLogPolicy => 'log',
                $policy instanceof SlidingWindowCounterPolicy => 'counter',
                $policy instanceof TokenBucketPolicy => 'token',
                $policy instanceof GcraPolicy => 'gcra',
            };
            if ($charge->cost < 1 || $charge->cost > $policy->capacity) {
                throw new \InvalidArgumentException('Cost must fit policy capacity.');
            }
            if ($policy instanceof SlidingWindowLogPolicy && min($policy->capacity, $policy->windowMilliseconds) > $this->options->maxLogEntries) {
                throw new UnsupportedPolicyException('Sliding log exceeds backend entry bound.');
            }
            if ($policy instanceof TokenBucketPolicy || $policy instanceof GcraPolicy) {
                $p = $policy->refillTokens;
                $q = $policy->refillPeriodMilliseconds;
            } else {
                $p = $policy->windowMilliseconds;
                $q = 0;
            }
            if (self::horizon($charge) > $this->options->maxRecoveryHorizonMilliseconds) {
                throw new UnsupportedPolicyException('Policy recovery horizon exceeds backend bound.');
            }
            $keys[] = $this->keyspace->key($charge->key);
            array_push($arguments, $algorithm, $policy->fingerprint, (string) $policy->capacity, (string) $p, (string) $q, (string) $charge->cost);
        }
        if (count(array_unique($keys)) !== count($keys)) {
            throw new \InvalidArgumentException('Batch must contain distinct buckets.');
        }
        $mutating = $operation !== 'inspect';
        try {
            $response = $this->executor->execute($this->script, $keys, $arguments, $mutating);
        } catch (IndeterminateOperationException $e) {
            // Inspection never submits a quota mutation. An executor may use
            // a conservative error classification, but the backend knows
            // that no quota debit or reset could have committed.
            throw $mutating ? $e : new BackendFailureException('Redis inspection failed.', 0, $e);
        } catch (\Componenta\RateLimiter\Exception\RateLimiterExceptionInterface $e) {
            throw $e;
        } catch (\Throwable $e) {
            throw $mutating
                ? new IndeterminateOperationException('Unexpected executor failure; operation may have committed.', 0, $e)
                : new BackendFailureException('Unexpected executor inspection failure.', 0, $e);
        }
        if (!array_is_list($response)) {
            throw $mutating
                ? new IndeterminateOperationException('Malformed Redis response.')
                : new BackendFailureException('Malformed Redis response.');
        }
        if (count($response) === 2 && $response[0] === 'error') {
            throw match ($response[1]) {
                'mismatch' => new PolicyMismatchException('Active Redis bucket uses another policy.'),
                'clock' => new ClockRegressionException('Redis time regressed or is outside the supported range.'),
                'state' => new InvalidStoredStateException('Invalid Redis rate limiter state.'),
                'unsupported' => new UnsupportedPolicyException('Unsupported Redis rate limiter configuration.'),
                'capacity' => new BackendCapacityException('Redis rate limiter capacity exhausted.'),
                'backend' => new BackendFailureException('Redis rejected the operation without a debit.'),
                default => $mutating
                    ? new IndeterminateOperationException('Unknown Redis operation result.')
                    : new BackendFailureException('Unknown Redis inspection result.'),
            };
        }
        return $response;
    }
}
