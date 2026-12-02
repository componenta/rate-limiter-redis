<?php

declare(strict_types=1);

use Componenta\RateLimiter\{BucketKey, RateLimitBatch, RateLimitCharge};
use Componenta\RateLimiter\Policy\{FixedWindowPolicy, GcraPolicy, SlidingWindowCounterPolicy, SlidingWindowLogPolicy, TokenBucketPolicy};

require_once __DIR__ . '/Support/ControlledRedisClock.php';

/**
 * Deliberately slow test oracle using accepted-event histories. It does not
 * call the local backend, reuse its transition formulas, or consult Redis.
 * Tiny policies permit exhaustive searches for the first eligible tick.
 */
final class EventHistoryOracle
{
    /** @var list<array{int, int}> */
    private array $history = [];

    public function __construct(
        public readonly FixedWindowPolicy|SlidingWindowLogPolicy|SlidingWindowCounterPolicy|TokenBucketPolicy|GcraPolicy $policy,
    ) {}

    public function reset(): void
    {
        $this->history = [];
    }

    private function fixedHistory(int $now): array
    {
        $active = [];
        foreach ($this->history as [$tick, $cost]) {
            if ($active !== [] && $tick >= $active[0][0] + $this->policy->windowMilliseconds) {
                $active = [];
            }
            $active[] = [$tick, $cost];
        }
        if ($active !== [] && $now >= $active[0][0] + $this->policy->windowMilliseconds) {
            return [];
        }
        return $active;
    }

    public function remaining(int $now): int
    {
        $policy = $this->policy;
        if ($policy instanceof FixedWindowPolicy) {
            return $policy->capacity - array_sum(array_column($this->fixedHistory($now), 1));
        }
        if ($policy instanceof SlidingWindowLogPolicy) {
            $used = 0;
            foreach ($this->history as [$tick, $cost]) {
                if ($tick + $policy->windowMilliseconds > $now) {
                    $used += $cost;
                }
            }
            return $policy->capacity - $used;
        }
        if ($policy instanceof SlidingWindowCounterPolicy) {
            $w = $policy->windowMilliseconds;
            $window = intdiv($now, $w);
            // Count fractional usage as integer subunits. Enumerate candidate
            // integer charges rather than inverting the production formula.
            $usage = 0;
            foreach ($this->history as [$tick, $cost]) {
                $bucket = intdiv($tick, $w);
                if ($bucket === $window) {
                    $usage += $cost * $w;
                } elseif ($bucket === $window - 1) {
                    $usage += $cost * (($window + 1) * $w - $now);
                }
            }
            for ($candidate = $policy->capacity; $candidate >= 0; --$candidate) {
                if ($usage + $candidate * $w <= $policy->capacity * $w) {
                    return $candidate;
                }
            }
            throw new LogicException('Invalid oracle counter history.');
        }

        // Continuous algorithms use a small discrete credit simulation.
        // Refill each individual tick, capping at full before each debit.
        $maximum = $policy->capacity * $policy->refillPeriodMilliseconds;
        $credit = $maximum;
        $cursor = $this->history[0][0] ?? $now;
        foreach ($this->history as [$tick, $cost]) {
            while ($cursor < $tick) {
                $credit = min($maximum, $credit + $policy->refillTokens);
                ++$cursor;
            }
            $credit -= $cost * $policy->refillPeriodMilliseconds;
            if ($credit < 0) {
                throw new LogicException('Invalid oracle credit history.');
            }
        }
        while ($cursor < $now && $credit < $maximum) {
            $credit = min($maximum, $credit + $policy->refillTokens);
            ++$cursor;
        }
        return intdiv($credit, $policy->refillPeriodMilliseconds);
    }

    public function retry(int $now, int $cost): int
    {
        for ($delay = 0; $delay <= 1000; ++$delay) {
            if ($this->remaining($now + $delay) >= $cost) {
                return $delay;
            }
        }
        throw new LogicException('Oracle search horizon exhausted.');
    }

    /** @return array{int, int, int} */
    public function snapshot(int $now): array
    {
        return [$this->policy->capacity, $this->remaining($now), $this->retry($now, $this->policy->capacity)];
    }

    public function debit(int $now, int $cost): void
    {
        if ($this->remaining($now) < $cost) {
            throw new LogicException('Oracle cannot debit an ineligible request.');
        }
        $this->history[] = [$now, $cost];
    }
}

/** @return array{int, int, int} */
function independentSnapshot(\Componenta\RateLimiter\RateLimitSnapshot $snapshot): array
{
    return [$snapshot->limit, $snapshot->remaining, $snapshot->resetAfterMilliseconds];
}

test('independent history oracle proves earliest weighted eligibility and reset across single and mixed batch traces', function (): void {
    [$backend, $clock] = controlledFixture();
    $random = new Random\Randomizer(new Random\Engine\Mt19937(123601));
    $atomic = getenv('REDIS_ATOMIC') === '1';

    foreach ([3, 5, 9] as $capacity) {
        $policies = [
            new FixedWindowPolicy($capacity, 7),
            new SlidingWindowLogPolicy($capacity, 9),
            new SlidingWindowCounterPolicy($capacity, 5),
            new TokenBucketPolicy($capacity, 2, 7),
            new GcraPolicy($capacity, 3, 8),
        ];
        $keys = [];
        $oracles = [];
        foreach ($policies as $index => $policy) {
            $keys[$index] = BucketKey::from('independent-oracle', $capacity . ':' . $index);
            $oracles[$index] = new EventHistoryOracle($policy);
        }

        try {
            for ($step = 0; $step < 120; ++$step) {
                // Deliberately include repeated timestamps, short advances,
                // window crossings and complete refill/expiry gaps.
                $clock->ms += [0, 0, 1, 2, 4, 8, 24, 100][$random->getInt(0, 7)];
                $now = $clock->ms;
                $index = $random->getInt(0, 4);
                $operation = $random->getInt(0, 9);
                $cost = $random->getInt(1, $capacity);
                if ($operation === 0) {
                    $backend->reset($keys[$index], $policies[$index]);
                    $oracles[$index]->reset();
                } elseif ($operation === 1) {
                    expect(independentSnapshot($backend->inspect($keys[$index], $policies[$index])))
                        ->toBe($oracles[$index]->snapshot($now));
                } elseif ($atomic && $operation >= 6) {
                    $second = ($index + $random->getInt(1, 4)) % 5;
                    $indices = [$index, $second];
                    if ($operation === 9) {
                        $indices = [0, 1, 2, 3, 4];
                    }
                    $charges = [];
                    $costs = [];
                    $retry = 0;
                    foreach ($indices as $i) {
                        $costs[$i] = $random->getInt(1, $capacity);
                        $charges[] = new RateLimitCharge($keys[$i], $policies[$i], $costs[$i]);
                        $retry = max($retry, $oracles[$i]->retry($now, $costs[$i]));
                    }
                    $accepted = $retry === 0;
                    if ($accepted) {
                        foreach ($indices as $i) {
                            $oracles[$i]->debit($now, $costs[$i]);
                        }
                    }
                    $result = $backend->consumeMany(new RateLimitBatch(...$charges));
                    expect([$result->accepted, $result->retryAfterMilliseconds])->toBe([$accepted, $retry]);
                    foreach ($indices as $position => $i) {
                        expect(independentSnapshot($result->snapshots[$position]))->toBe($oracles[$i]->snapshot($now));
                    }
                } else {
                    $oracle = $oracles[$index];
                    $retry = $oracle->retry($now, $cost);
                    $accepted = $retry === 0;
                    if ($accepted) {
                        $oracle->debit($now, $cost);
                    }
                    $result = $backend->consume($keys[$index], $policies[$index], $cost);
                    expect([$result->accepted, $result->retryAfterMilliseconds])->toBe([$accepted, $retry]);
                    expect(independentSnapshot($result->snapshot))->toBe($oracle->snapshot($now));
                }

                // Check every bucket after every decision, including
                // nonmembers of a batch and members of a denied batch.
                foreach ($keys as $i => $key) {
                    expect(independentSnapshot($backend->inspect($key, $policies[$i])))
                        ->toBe($oracles[$i]->snapshot($now));
                }
            }
        } finally {
            foreach ($keys as $i => $key) {
                $backend->reset($key, $policies[$i]);
            }
        }
    }
});


test('validated recovery deadlines preserve exact window rollover and fractional refill transitions', function (): void {
    [$backend, $clock] = controlledFixture();
    $counterSteps = [[12, 4], [12, 0], [13, 0], [13, 2], [14, 2], [17, 2],
        [25, 0], [26, 1], [38, 0], [39, 7], [52, 0], [65, 0]];
    $continuousSteps = [[0, 7], [1, 1], [2, 1], [3, 1], [17, 7], [18, 7],
        [33, 0], [34, 0], [34, 7], [50, 0]];
    foreach ([
        [new SlidingWindowCounterPolicy(7, 13), $counterSteps],
        [new TokenBucketPolicy(7, 4, 9), $continuousSteps],
        [new GcraPolicy(7, 4, 9), $continuousSteps],
        [new FixedWindowPolicy(7, 13), [[0, 3], [0, 0], [12, 5], [13, 0], [13, 7], [25, 0], [26, 0]]],
    ] as $i => [$policy, $steps]) {
        $key = BucketKey::from('deadline-oracle', (string) $i);
        $history = new EventHistoryOracle($policy);
        $start = $clock->ms + (13 - $clock->ms % 13);
        try {
            foreach ($steps as [$offset, $cost]) {
                $clock->ms = $start + $offset;
                $now = $clock->ms;
                expect(independentSnapshot($backend->inspect($key, $policy)))->toBe($history->snapshot($now));
                if ($cost === 0) {
                    continue;
                }
                $retry = $history->retry($now, $cost);
                if ($retry === 0) {
                    $history->debit($now, $cost);
                }
                $result = $backend->consume($key, $policy, $cost);
                expect([$result->accepted, $result->retryAfterMilliseconds])->toBe([$retry === 0, $retry]);
                expect(independentSnapshot($result->snapshot))->toBe($history->snapshot($now));
                expect(independentSnapshot($backend->inspect($key, $policy)))->toBe($history->snapshot($now));
            }
        } finally {
            $backend->reset($key, $policy);
        }
    }
});


test('maximum weighted rolling histories survive repeated partial expiry and modular prefix rollover in both backends', function (): void {
    [$redis, $clock] = controlledFixture();
    $atomic = getenv('REDIS_ATOMIC') === '1';
    $maximum = 4503599627370495;
    $window = 32;
    $policies = [
        new SlidingWindowLogPolicy($maximum, $window),
        new SlidingWindowLogPolicy($maximum - 7, $window),
    ];
    $keys = [
        BucketKey::from('maximum-history', 'a'),
        BucketKey::from('maximum-history', 'b'),
    ];
    // Both journals can hold at most two physical entries throughout the
    // deterministic trace. The exact global budget exposes over-accounting
    // during partial reclamation and same-millisecond coalescing.
    $memory = new \Componenta\RateLimiter\Backend\InMemoryBackend($clock, 2, $window, 4);
    $history = array_map(static fn ($p): EventHistoryOracle => new EventHistoryOracle($p), $policies);
    $start = $clock->ms;
    $check = static function (array $costs) use ($redis, $memory, $clock, $atomic, $policies, $keys, $history): void {
        $now = $clock->ms;
        $charges = [];
        foreach ($costs as $i => $cost) {
            $charges[] = new RateLimitCharge($keys[$i], $policies[$i], $cost);
        }

        if ($atomic && count($charges) > 1) {
            $retry = 0;
            foreach ($costs as $i => $cost) {
                $retry = max($retry, $history[$i]->retry($now, $cost));
            }
            if ($retry === 0) {
                foreach ($costs as $i => $cost) {
                    $history[$i]->debit($now, $cost);
                }
            }
            $batch = new RateLimitBatch(...$charges);
            foreach ([$memory, $redis] as $backend) {
                $result = $backend->consumeMany($batch);
                expect([$result->accepted, $result->retryAfterMilliseconds])->toBe([$retry === 0, $retry]);
                expect(array_map(independentSnapshot(...), $result->snapshots))->toBe(
                    array_map(static fn (int $i): array => $history[$i]->snapshot($now), array_keys($costs)),
                );
            }
        } else {
            foreach ($costs as $i => $cost) {
                $retry = $history[$i]->retry($now, $cost);
                if ($retry === 0) {
                    $history[$i]->debit($now, $cost);
                }
                foreach ([$memory, $redis] as $backend) {
                    $result = $backend->consume($keys[$i], $policies[$i], $cost);
                    expect([$result->accepted, $result->retryAfterMilliseconds])->toBe([$retry === 0, $retry]);
                    expect(independentSnapshot($result->snapshot))->toBe($history[$i]->snapshot($now));
                }
            }
        }

        foreach ([$memory, $redis] as $backend) {
            foreach ($keys as $i => $key) {
                expect(independentSnapshot($backend->inspect($key, $policies[$i])))->toBe($history[$i]->snapshot($now));
            }
        }
    };
    try {
        for ($cycle = 0; $cycle < 64; ++$cycle) {
            $clock->ms = $start + $cycle * $window;
            // Each heavy prefix expires at this tick, leaving the previous
            // small suffix active. Accumulated historical weights exceed
            // the modular prefix range, while
            // the active usage remains within the exact policy bound.
            $large = [$maximum - 1, $maximum - 9];
            if ($cycle % 2 !== 0) {
                $large = array_reverse($large, true);
            }
            $check($large);
            // At the first cycle one member remains eligible. On an
            // atomic server, the rejected full-capacity debit must leave it
            // unchanged. On Redis 7 test only the denying member here.
            $check($atomic ? [0 => $maximum, 1 => 1] : [0 => $maximum]);
            ++$clock->ms;
            // Split the two-unit debit to exercise same-tick coalescing
            // without using another slot in the journal entry budget.
            $check([0 => 1, 1 => 1]);
            $check([1 => 1]);
            $check([0 => $maximum - 32, 1 => $maximum - 39]);
            ++$clock->ms;
            $check([0 => 1, 1 => 1]);
        }
        $clock->ms = $start + 64 * $window + 1;
        foreach ([$memory, $redis] as $backend) {
            foreach ($keys as $i => $key) {
                expect(independentSnapshot($backend->inspect($key, $policies[$i])))
                    ->toBe([$policies[$i]->capacity, $policies[$i]->capacity, 0]);
            }
        }
    } finally {
        foreach ($keys as $i => $key) {
            $redis->reset($key, $policies[$i]);
        }
    }
});
