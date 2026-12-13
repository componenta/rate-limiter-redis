<?php

declare(strict_types=1);

namespace Componenta\RateLimiter\Redis\Internal;

use Componenta\RateLimiter\{CompositeRateLimitResult, RateLimitCharge, RateLimitSnapshot};
use Componenta\RateLimiter\Exception\{BackendCapacityException, BackendFailureException, ClockRegressionException, IndeterminateOperationException, InvalidStoredStateException, PolicyMismatchException, UnsupportedPolicyException};
use Componenta\RateLimiter\Policy\{FixedWindowPolicy, GcraPolicy, SlidingWindowCounterPolicy, SlidingWindowLogPolicy, TokenBucketPolicy};
use Componenta\RateLimiter\Redis\RedisBackendOptions;
use Componenta\Redis\{RedisKeyspace, RedisOperationEffect, RedisScript, RedisScriptExecutorInterface};
use Componenta\Redis\Exception\RedisNotExecutedException;

/** @internal */
final class Engine
{
    private readonly RedisScript $script;

    public function __construct(
        private readonly RedisScriptExecutorInterface $executor,
        private readonly RedisKeyspace $keyspace,
        private readonly RedisBackendOptions $options,
    ) {
        if (preg_match('/\A[A-Za-z0-9:_-]{1,128}\z/', $keyspace->prefix) !== 1
            || ($keyspace->hashTag !== null && preg_match('/\A[A-Za-z0-9:_-]{1,128}\z/', $keyspace->hashTag) !== 1)) {
            throw new \InvalidArgumentException('Invalid Redis rate limiter keyspace.');
        }
        // The packaged script uses pcall for Redis commands and returns domain
        // failures as arrays; reserved transport errors are not script results.
        static $script = null;
        $this->script = $script ??= new RedisScript(
            ScriptSource::load(__DIR__ . '/../../resources/lua/transition.lua'),
            reservesTransportErrors: true,
        );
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
            $counterBoundaries = [];
            $counterMinimumTime = 0;
            $maxRetry = 0;
            $minRetry = 0;
            foreach ($charges as $i => $charge) {
                $snapshot = self::snapshot($charge, $response[3 + $i * 2], $response[4 + $i * 2]);
                if ($accepted && $snapshot->remaining > $snapshot->limit - $charge->cost) {
                    throw new \UnexpectedValueException('Impossible accepted quota.');
                }
                $policy = $charge->policy;
                if ($policy instanceof SlidingWindowCounterPolicy && $snapshot->resetAfterMilliseconds > 0) {
                    // Aligned counters with equal windows observe the same
                    // boundary in an atomic response, even if one has only
                    // previous-window usage. Empty counters expose no phase.
                    $window = $policy->windowMilliseconds;
                    $boundary = $snapshot->resetAfterMilliseconds;
                    if ($boundary > $window) {
                        $boundary -= $window;
                    }
                    if (isset($counterBoundaries[$window]) && $counterBoundaries[$window] !== $boundary) {
                        throw new \UnexpectedValueException('Counter snapshots disagree on the aligned window boundary.');
                    }
                    $counterBoundaries[$window] = $boundary;
                    // Current usage can exist in the first aligned window;
                    // previous-only usage requires at least one elapsed
                    // window. In both cases this is the earliest instant
                    // consistent with the reported nonempty recovery delay.
                    $counterMinimumTime = max($counterMinimumTime, 2 * $window - $snapshot->resetAfterMilliseconds);
                }
                if ($accepted) {
                    if ($policy instanceof FixedWindowPolicy
                        && $snapshot->remaining === $snapshot->limit - $charge->cost
                        && $snapshot->resetAfterMilliseconds !== $policy->windowMilliseconds) {
                        throw new \UnexpectedValueException('A first fixed-window debit must start a complete window.');
                    }
                    if ($policy instanceof SlidingWindowLogPolicy
                        && $snapshot->resetAfterMilliseconds !== $policy->windowMilliseconds) {
                        throw new \UnexpectedValueException('Impossible accepted log recovery delay.');
                    }
                    if ($policy instanceof SlidingWindowCounterPolicy
                        && $snapshot->resetAfterMilliseconds <= $policy->windowMilliseconds) {
                        throw new \UnexpectedValueException('An accepted counter must retain usage in the current window.');
                    }
                    if (($policy instanceof TokenBucketPolicy || $policy instanceof GcraPolicy)
                        && $snapshot->resetAfterMilliseconds < self::ceilDiv($charge->cost * $policy->refillPeriodMilliseconds, $policy->refillTokens)) {
                        throw new \UnexpectedValueException('Continuous recovery delay cannot cover the accepted debit.');
                    }
                } elseif ($snapshot->remaining < $charge->cost) {
                    [$earliest, $latest] = self::retryBounds($charge, $snapshot);
                    $minRetry = max($minRetry, $earliest);
                    $maxRetry = max($maxRetry, $latest);
                }
                $snapshots[] = $snapshot;
            }
            // Different durations require a bounded congruence intersection.
            // A single phase is already feasible at its earliest instant
            // unless another requested horizon might exclude that instant.
            // The configured horizon provides a cheap safe fast path.
            if (count($counterBoundaries) > 1
                || $counterMinimumTime > 4503599627370495 - $this->options->maxRecoveryHorizonMilliseconds) {
                $maximumTime = 4503599627370495;
                foreach ($charges as $charge) {
                    $maximumTime = min($maximumTime, 4503599627370495 - self::horizon($charge));
                }
                if (!CounterClockPhase::compatible($counterBoundaries, $maximumTime, $counterMinimumTime)) {
                    throw new \UnexpectedValueException('Counter snapshots admit no shared aligned observation within the time horizon.');
                }
            }
            if (!$accepted && ($maxRetry === 0 || $retry > $maxRetry || $retry < $minRetry)) {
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
            return self::ceilDiv($credits, $rate);
        }
        return $policy instanceof SlidingWindowCounterPolicy
            ? 2 * $policy->windowMilliseconds
            : $policy->windowMilliseconds;
    }

    private static function snapshot(RateLimitCharge $charge, mixed $remaining, mixed $reset): RateLimitSnapshot
    {
        $snapshot = new RateLimitSnapshot($charge->policy->capacity, self::integer($remaining), self::integer($reset));
        $horizon = self::horizon($charge);
        if ($snapshot->resetAfterMilliseconds > $horizon) {
            throw new \UnexpectedValueException('Recovery delay exceeds policy horizon.');
        }
        $policy = $charge->policy;
        if ($policy instanceof TokenBucketPolicy || $policy instanceof GcraPolicy) {
            self::continuousDebtBounds($policy, $snapshot);
        } elseif ($policy instanceof SlidingWindowCounterPolicy && $snapshot->resetAfterMilliseconds > 0) {
            // The Lua request is admitted only at now <= M - horizon.
            // A nonempty counter's earliest possible observation is
            // 2*window-reset, including a complete elapsed window for
            // a previous-only snapshot. This also applies to inspection.
            if ($horizon - $snapshot->resetAfterMilliseconds > 4503599627370495 - $horizon) {
                throw new \UnexpectedValueException('Counter snapshot has no possible observation within the time horizon.');
            }
            if ($snapshot->resetAfterMilliseconds <= $policy->windowMilliseconds) {
                self::previousCounterBounds($policy, $snapshot);
            }
        }
        return $snapshot;
    }

    private static function ceilDiv(int $numerator, int $denominator): int
    {
        return intdiv($numerator, $denominator) + (int) ($numerator % $denominator !== 0);
    }

    /**
     * Intersect the exact debt interval implied by whole remaining units with
     * the interval implied by ceil(debt / refillTokens). The policy caps
     * capacity*period at M=2^52-1. After horizon validation, reset*rate is
     * at most M+rate-1, well inside the required 64-bit PHP integer range.
     *
     * @return array{int, int}
     */
    private static function continuousDebtBounds(TokenBucketPolicy|GcraPolicy $policy, RateLimitSnapshot $snapshot): array
    {
        $used = $policy->capacity - $snapshot->remaining;
        if ($used === 0) {
            return [0, 0];
        }
        $period = $policy->refillPeriodMilliseconds;
        $rate = $policy->refillTokens;
        $reset = $snapshot->resetAfterMilliseconds;
        $minDebt = max(($used - 1) * $period + 1, ($reset - 1) * $rate + 1);
        $maxDebt = min($used * $period, $reset * $rate);
        if ($minDebt > $maxDebt) {
            throw new \UnexpectedValueException('Remaining quota and recovery delay describe incompatible continuous debt.');
        }
        return [$minDebt, $maxDebt];
    }

    /**
     * With only previous-window usage, reset is the number of milliseconds
     * left in the current window. Each previous unit contributes reset
     * scaled credits to the estimate. Intersect the interval implied by
     * whole remaining quota with the range of possible integer counters.
     *
     * @return array{int, int}
     */
    private static function previousCounterBounds(SlidingWindowCounterPolicy $policy, RateLimitSnapshot $snapshot): array
    {
        $used = $policy->capacity - $snapshot->remaining;
        $window = $policy->windowMilliseconds;
        $boundary = $snapshot->resetAfterMilliseconds;
        // The policy bounds capacity*window to the exact Lua integer range.
        $minimum = self::ceilDiv(($used - 1) * $window + 1, $boundary);
        $maximum = min($policy->capacity, intdiv($used * $window, $boundary));
        if ($minimum > $maximum) {
            throw new \UnexpectedValueException('Remaining quota and recovery delay describe incompatible previous-window usage.');
        }
        return [$minimum, $maximum];
    }

    /**
     * Necessary retry interval for a denying counter with current-window usage.
     *
     * Put W = window, b = time until its boundary, u = capacity - remaining,
     * and T = capacity - cost. The hidden counts c >= 1 and p >= 0 satisfy
     * (u-1)*W < c*W+p*b <= u*W. Before the boundary only p decays;
     * afterwards only c decays. All scaled products are bounded by C*W.
     * The upper endpoint is attainable with c=u,p=0. The lower endpoint
     * is conservative in the first phase (exact when b=W) and exact if
     * no feasible current count can recover before the boundary.
     *
     * @return array{int, int}
     */
    private static function currentCounterRetryBounds(SlidingWindowCounterPolicy $policy, RateLimitSnapshot $snapshot, int $cost): array
    {
        $window = $policy->windowMilliseconds;
        $boundary = $snapshot->resetAfterMilliseconds - $window;
        $used = $policy->capacity - $snapshot->remaining;
        $threshold = $policy->capacity - $cost;
        $minimumCurrent = max(1, $used - self::ceilDiv($policy->capacity * $boundary, $window));
        $latest = $boundary + self::ceilDiv(($used - $threshold) * $window, $used);

        if ($minimumCurrent > $threshold) {
            // Every feasible state must cross the boundary. The delay
            // b+ceil((c-T)*W/c) is monotone in the current count.
            return [
                $boundary + self::ceilDiv(($minimumCurrent - $threshold) * $window, $minimumCurrent),
                $latest,
            ];
        }

        // At least one current unit consumes W credits. Bound the largest
        // possible previous count, and the smallest strictly positive
        // excess over the lower whole-unit edge. Both c*W and p*b are
        // multiples of gcd(W,b), which tightens the excess at exact boundaries.
        $maximumPrevious = min($policy->capacity, intdiv(($used - 1) * $window, $boundary));
        $a = $window;
        $b = $boundary;
        while ($b !== 0) {
            [$a, $b] = [$b, $a % $b];
        }
        $minimumDeficit = ($used - $threshold - 1) * $window + $a;

        return [self::ceilDiv($minimumDeficit, $maximumPrevious), $latest];
    }

    /** @return array{int, int} Inclusive possible retry bounds for a denying bucket. */
    private static function retryBounds(RateLimitCharge $charge, RateLimitSnapshot $snapshot): array
    {
        $policy = $charge->policy;
        // A charge equal to the full capacity cannot become eligible
        // earlier than full recovery, for any supported policy.
        if ($policy instanceof FixedWindowPolicy || $charge->cost === $policy->capacity) {
            return [$snapshot->resetAfterMilliseconds, $snapshot->resetAfterMilliseconds];
        }
        if ($policy instanceof SlidingWindowCounterPolicy
            && $snapshot->resetAfterMilliseconds <= $policy->windowMilliseconds) {
            [$minimum, $maximum] = self::previousCounterBounds($policy, $snapshot);
            $threshold = ($policy->capacity - $charge->cost) * $policy->windowMilliseconds;
            $boundary = $snapshot->resetAfterMilliseconds;
            // Eligibility requires prev*(boundary-delay) <= threshold.
            // Delay is monotone in prev, so endpoints bound every possible
            // retry even when the discrete set has gaps.
            return [
                $boundary - intdiv($threshold, $minimum),
                $boundary - intdiv($threshold, $maximum),
            ];
        }
        if ($policy instanceof SlidingWindowCounterPolicy) {
            return self::currentCounterRetryBounds($policy, $snapshot, $charge->cost);
        }
        if ($policy instanceof TokenBucketPolicy || $policy instanceof GcraPolicy) {
            [$minDebt, $maxDebt] = self::continuousDebtBounds($policy, $snapshot);
            $threshold = ($policy->capacity - $charge->cost) * $policy->refillPeriodMilliseconds;
            // remaining < cost guarantees minDebt > threshold.
            return [
                self::ceilDiv($minDebt - $threshold, $policy->refillTokens),
                self::ceilDiv($maxDebt - $threshold, $policy->refillTokens),
            ];
        }
        return [1, $snapshot->resetAfterMilliseconds];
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
            throw new BackendCapacityException('Batch size exceeds backend bound.');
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
            $keys[] = $this->keyspace->key($charge->key->digest);
            array_push($arguments, $algorithm, $policy->fingerprint, (string) $policy->capacity, (string) $p, (string) $q, (string) $charge->cost);
        }
        // Public entry points supply one charge or a validated RateLimitBatch.
        // Its distinct canonical digests stay distinct under the fixed keyspace prefix.
        $mutating = $operation !== 'inspect';
        try {
            $response = $this->executor->executeScript(
                $this->script,
                $keys,
                $arguments,
                $mutating ? RedisOperationEffect::MayMutate : RedisOperationEffect::ReadOnly,
            );
        } catch (RedisNotExecutedException $e) {
            throw match ($e->serverErrorCode) {
                'OOM' => new BackendCapacityException('Redis memory capacity exhausted.', 0, $e),
                'CROSSSLOT' => new UnsupportedPolicyException('Redis rejected a cross-slot operation.', 0, $e),
                default => new BackendFailureException($e->getMessage(), 0, $e),
            };
        } catch (\InvalidArgumentException $e) {
            // The common executor contract guarantees local argument failures
            // precede dispatch (including a locally rejected cluster slot).
            throw new UnsupportedPolicyException('Redis executor rejected the operation configuration.', 0, $e);
        } catch (\Throwable $e) {
            throw $mutating
                ? new IndeterminateOperationException('Unexpected executor failure; operation may have committed.', 0, $e)
                : new BackendFailureException('Unexpected executor inspection failure.', 0, $e);
        }
        $response = self::validateReply($response, $mutating);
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

    /** @return list<mixed> */
    private static function validateReply(mixed $response, bool $mutating): array
    {
        if (!is_array($response) || !array_is_list($response)) {
            throw $mutating
                ? new IndeterminateOperationException('Malformed Redis response.')
                : new BackendFailureException('Malformed Redis response.');
        }

        return $response;
    }
}
