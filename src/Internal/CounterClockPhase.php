<?php

declare(strict_types=1);

namespace Componenta\RateLimiter\Redis\Internal;

/** @internal Feasibility of a single bounded observation for aligned counters. */
final class CounterClockPhase
{
    /**
     * Each nonempty counter exposes time modulo its aligned window: now %
     * window = window - boundary. Intersect these congruences using the
     * generalized Chinese remainder theorem without constructing an LCM
     * or intermediate product larger than the supported integer range.
     *
     * @param array<int, int> $boundaries positive window => boundary in 1..window
     * @param int $maximumTime nonnegative, at most 2^52-1
     * @param int $minimumTime nonnegative, at most 2^52-1
     */
    public static function compatible(array $boundaries, int $maximumTime, int $minimumTime = 0): bool
    {
        if ($minimumTime > $maximumTime) {
            return false;
        }
        $time = 0;
        $period = 1;
        foreach ($boundaries as $window => $boundary) {
            $target = $window - $boundary;
            if ($period === 0) {
                // The combined period exceeds maximumTime, so only the
                // previously found smallest nonnegative solution can fit.
                if ($time % $window !== $target) {
                    return false;
                }
                continue;
            }
            $delta = $target - $time % $window;
            $gcd = self::gcd($period, $window);
            if ($delta % $gcd !== 0) {
                return false;
            }
            $factor = intdiv($window, $gcd);
            if ($factor === 1) {
                continue;
            }
            $delta = intdiv($delta, $gcd);
            if ($delta < 0) {
                $delta += $factor;
            }
            // Solve period/gcd * k = delta/gcd (mod window/gcd).
            // k is the least nonnegative offset in the current solution set.
            $inverse = self::inverse(intdiv($period, $gcd) % $factor, $factor);
            $offset = self::multiplyMod($delta, $inverse, $factor);
            if ($offset > intdiv($maximumTime - $time, $period)) {
                return false;
            }
            $time += $offset * $period;
            $period = $factor > intdiv($maximumTime, $period) ? 0 : $period * $factor;
        }
        if ($time >= $minimumTime) {
            return true;
        }
        if ($period === 0) {
            return false;
        }
        // The least solution is too early. Determine whether a whole
        // combined period fits before the upper bound without overflow.
        $distance = $minimumTime - $time;
        $steps = intdiv($distance, $period) + (int) ($distance % $period !== 0);
        return $steps <= intdiv($maximumTime - $time, $period);
    }

    private static function gcd(int $a, int $b): int
    {
        while ($b !== 0) {
            [$a, $b] = [$b, $a % $b];
        }
        return $a;
    }

    /** Inverse of a positive residue coprime to modulus > 1. */
    private static function inverse(int $value, int $modulus): int
    {
        $a = $modulus;
        $b = $value;
        $x = 0;
        $y = 1;
        // Extended Euclidean coefficients grow in magnitude at most to
        // modulus; all quotients, coefficient products and sums fit int64.
        while ($b !== 0) {
            $q = intdiv($a, $b);
            [$a, $b] = [$b, $a % $b];
            [$x, $y] = [$y, $x - $q * $y];
        }
        return $x < 0 ? $x + $modulus : $x;
    }

    /** Exact modular product, even when two valid operands overflow int64. */
    private static function multiplyMod(int $a, int $b, int $modulus): int
    {
        if ($a === 0 || $b <= intdiv(PHP_INT_MAX, $a)) {
            return ($a * $b) % $modulus;
        }
        $result = 0;
        // Both addends are below modulus <= 2^52-1; no float conversion.
        while ($b > 0) {
            if (($b & 1) !== 0) {
                $result = ($result + $a) % $modulus;
            }
            $a = ($a + $a) % $modulus;
            $b = intdiv($b, 2);
        }
        return $result;
    }
}
