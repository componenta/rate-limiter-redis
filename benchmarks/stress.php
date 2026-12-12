<?php

declare(strict_types=1);

require __DIR__ . '/../vendor/autoload.php';

use Componenta\RateLimiter\{BucketKey, RateLimitBatch, RateLimitCharge};
use Componenta\RateLimiter\Policy\FixedWindowPolicy;
use Componenta\RateLimiter\Redis\{RedisAtomicBackend, RedisBackend};
use Componenta\Redis\RedisKeyspace;
use Componenta\Redis\Transport\RedisSocketExecutor;

if (!function_exists('pcntl_fork')) {
    throw new RuntimeException('Stress test requires pcntl.');
}
$endpoint = getenv('REDIS_ENDPOINT');
if ($endpoint === false || $endpoint === '' || getenv('REDIS_ATOMIC') !== '1') {
    throw new RuntimeException('Use a disposable Redis 8.4+ with REDIS_ENDPOINT and REDIS_ATOMIC=1.');
}
$configured = getenv('STRESS_ROUNDS');
$rounds = $configured === false ? 1 : filter_var($configured, FILTER_VALIDATE_INT, ['options' => ['min_range' => 1, 'max_range' => 50]]);
if ($rounds === false) {
    throw new InvalidArgumentException('STRESS_ROUNDS must be an integer in 1..50.');
}
$workers = 8;
$iterations = 2000;
$capacity = 4000;
// The whole workload must finish well before the first window can expire.
// Each round has independent keys, not a reset racing with another worker.
$window = 600000;
$space = new RedisKeyspace('stress:' . bin2hex(random_bytes(12)), 'stress');
$policyA = new FixedWindowPolicy($capacity, $window);
$policyB = new FixedWindowPolicy(48000, $window);
$roundKeys = [];
for ($round = 0; $round < $rounds; ++$round) {
    $roundKeys[] = [BucketKey::from('stress', 'a:' . $round), BucketKey::from('stress', 'b:' . $round)];
}
$children = [];
$started = hrtime(true);
try {
    for ($worker = 0; $worker < $workers; ++$worker) {
        $pair = stream_socket_pair(STREAM_PF_UNIX, STREAM_SOCK_STREAM, STREAM_IPPROTO_IP);
        if ($pair === false) {
            throw new RuntimeException('Cannot open worker result channel.');
        }
        [$parent, $child] = $pair;
        $pid = pcntl_fork();
        if ($pid === -1) {
            fclose($parent);
            fclose($child);
            throw new RuntimeException('Cannot start stress worker.');
        }
        if ($pid === 0) {
            fclose($parent);
            foreach ($children as $previous) {
                fclose($previous);
            }
            try {
                // Reuse the same transport and adapters across all rounds.
                $executor = new RedisSocketExecutor($endpoint);
                $single = new RedisBackend($executor, $space);
                $atomic = new RedisAtomicBackend($executor, $space);
                $results = [];
                $allocated = memory_get_usage(true);
                foreach ($roundKeys as [$a, $b]) {
                    $batches = [];
                    for ($cost = 1; $cost <= 3; ++$cost) {
                        $batches[$cost] = new RateLimitBatch(new RateLimitCharge($a, $policyA, $cost), new RateLimitCharge($b, $policyB, $cost));
                    }
                    $accepted = $denied = $debit = $batchDebit = 0;
                    for ($i = 0; $i < $iterations; ++$i) {
                        $cost = 1 + (($i + $worker) % 3);
                        $batch = (($i + $worker) % 2 === 0);
                        $result = $batch ? $atomic->consumeMany($batches[$cost]) : $single->consume($a, $policyA, $cost);
                        if ($result->accepted) {
                            ++$accepted;
                            $debit += $cost;
                            if ($batch) {
                                $batchDebit += $cost;
                            }
                        } else {
                            ++$denied;
                        }
                    }
                    $results[] = [$accepted, $denied, $debit, $batchDebit];
                }
                $message = json_encode([$results, max(0, memory_get_usage(true) - $allocated)], JSON_THROW_ON_ERROR);
                for ($offset = 0; $offset < strlen($message);) {
                    $written = fwrite($child, substr($message, $offset));
                    if ($written === false || $written === 0) {
                        throw new RuntimeException('Cannot deliver stress worker result.');
                    }
                    $offset += $written;
                }
                fclose($child);
                exit(0);
            } catch (Throwable $e) {
                fwrite(STDERR, $e::class . ': ' . $e->getMessage() . PHP_EOL);
                fclose($child);
                exit(1);
            }
        }
        fclose($child);
        $children[$pid] = $parent;
    }
    $totals = array_fill(0, $rounds, [0, 0, 0, 0]);
    $maxAllocatedGrowth = 0;
    $failed = false;
    foreach ($children as $pid => $pipe) {
        $result = stream_get_contents($pipe);
        fclose($pipe);
        unset($children[$pid]);
        pcntl_waitpid($pid, $status);
        if (!pcntl_wifexited($status) || pcntl_wexitstatus($status) !== 0 || $result === false || $result === '') {
            $failed = true;
            continue;
        }
        [$results, $growth] = json_decode($result, true, 512, JSON_THROW_ON_ERROR);
        if (count($results) !== $rounds) {
            throw new RuntimeException('Incomplete stress worker round report.');
        }
        $maxAllocatedGrowth = max($maxAllocatedGrowth, $growth);
        foreach ($results as $round => $counters) {
            foreach ($counters as $index => $value) {
                $totals[$round][$index] += $value;
            }
        }
    }
    $elapsed = (hrtime(true) - $started) / 1e9;
    if ($failed || $elapsed >= $window / 1000) {
        throw new RuntimeException('Concurrent workload did not complete inside one window.');
    }
    $backend = new RedisBackend(new RedisSocketExecutor($endpoint), $space);
    $accepted = $denied = $debit = $batchDebit = 0;
    foreach ($totals as $round => [$ok, $no, $spent, $batchSpent]) {
        [$a, $b] = $roundKeys[$round];
        if ($ok + $no !== $workers * $iterations || $spent !== $capacity
            || $backend->inspect($a, $policyA)->remaining !== 0
            || $backend->inspect($b, $policyB)->remaining !== $policyB->capacity - $batchSpent) {
            throw new RuntimeException('Overspend or partial batch debit detected in round ' . $round . '.');
        }
        $accepted += $ok;
        $denied += $no;
        $debit += $spent;
        $batchDebit += $batchSpent;
    }
    printf(
        "Stress: %d workers, %d rounds, %d operations, %d accepted, %d denied, %d shared units and %d batch units debited, %.2fs, %.0f ops/s, max worker allocated-memory growth %d bytes\n",
        $workers, $rounds, $accepted + $denied, $accepted, $denied, $debit, $batchDebit,
        $elapsed, ($accepted + $denied) / $elapsed, $maxAllocatedGrowth,
    );
} finally {
    foreach ($children as $pid => $pipe) {
        fclose($pipe);
        pcntl_waitpid($pid, $status);
    }
    $cleanup = new RedisBackend(new RedisSocketExecutor($endpoint), $space);
    foreach ($roundKeys as [$a, $b]) {
        $cleanup->reset($a, $policyA);
        $cleanup->reset($b, $policyB);
    }
}
