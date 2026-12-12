<?php

declare(strict_types=1);

use Componenta\RateLimiter\{BucketKey, RateLimitBatch, RateLimitCharge};
use Componenta\RateLimiter\Policy\FixedWindowPolicy;
use Componenta\RateLimiter\Redis\RedisAtomicBackend;
use Componenta\Redis\RedisKeyspace;
use Componenta\Redis\Transport\RedisSocketExecutor;
use Componenta\RateLimiter\Tests\TestClock;

require_once __DIR__ . '/Support/ControlledRedisClock.php';

/**
 * Independent finite-state oracle for a fixed instant. Search all serial
 * orders compatible with measured invocation/response intervals. A history
 * must explain both individual results and the final two quota states.
 */
function redisHistoryIsLinearizable(array $history, array $final): bool
{
    $size = count($history);
    $complete = (1 << $size) - 1;
    $predecessors = array_fill(0, $size, 0);
    foreach ($history as $i => $operation) {
        foreach ($history as $j => $other) {
            if ($i !== $j && $other['end'] <= $operation['start']) {
                $predecessors[$i] |= 1 << $j;
            }
        }
    }

    $visited = [];
    $search = static function (int $mask, int $a, int $b) use (
        &$search, &$visited, $history, $predecessors, $complete, $final,
    ): bool {
        if ($mask === $complete) {
            return [$a, $b] === $final;
        }
        $identity = "$mask:$a:$b";
        if (isset($visited[$identity])) {
            return false;
        }
        $visited[$identity] = true;
        foreach ($history as $i => $operation) {
            $bit = 1 << $i;
            if (($mask & $bit) !== 0 || ($mask & $predecessors[$i]) !== $predecessors[$i]) {
                continue;
            }

            $nextA = $a;
            $nextB = $b;
            $cost = $operation['cost'];
            $snapshot = static fn (int $remaining, int $limit): array =>
                [$limit, $remaining, $remaining === $limit ? 0 : 1000];

            switch ($operation['op']) {
                case 'reset-a':
                    $nextA = 3;
                    $expected = null;
                    break;
                case 'reset-b':
                    $nextB = 4;
                    $expected = null;
                    break;
                case 'inspect-a':
                    $expected = $snapshot($a, 3);
                    break;
                case 'inspect-b':
                    $expected = $snapshot($b, 4);
                    break;
                case 'consume-a':
                    $accepted = $a >= $cost;
                    if ($accepted) {
                        $nextA -= $cost;
                    }
                    $expected = [$accepted, $accepted ? 0 : 1000, $snapshot($nextA, 3)];
                    break;
                case 'consume-b':
                    $accepted = $b >= $cost;
                    if ($accepted) {
                        $nextB -= $cost;
                    }
                    $expected = [$accepted, $accepted ? 0 : 1000, $snapshot($nextB, 4)];
                    break;
                case 'batch':
                    $accepted = $a >= $cost && $b >= $cost;
                    if ($accepted) {
                        $nextA -= $cost;
                        $nextB -= $cost;
                    }
                    $expected = [$accepted, $accepted ? 0 : 1000, [$snapshot($nextA, 3), $snapshot($nextB, 4)]];
                    break;
                default:
                    throw new LogicException('Unknown history operation.');
            }

            if ($operation['result'] === $expected && $search($mask | $bit, $nextA, $nextB)) {
                return true;
            }
        }
        return false;
    };

    return $search(0, 3, 4);
}

function redisHistorySnapshot(\Componenta\RateLimiter\RateLimitSnapshot $snapshot): array
{
    return [$snapshot->limit, $snapshot->remaining, $snapshot->resetAfterMilliseconds];
}

test('the history checker rejects impossible results and respects real-time ordering', function (): void {
    $history = [
        ['op'=>'consume-a','cost'=>3,'start'=>0,'end'=>1,'result'=>[true,0,[3,0,1000]]],
        ['op'=>'reset-a','cost'=>1,'start'=>2,'end'=>3,'result'=>null],
        ['op'=>'inspect-a','cost'=>1,'start'=>4,'end'=>5,'result'=>[3,3,0]],
    ];
    expect(redisHistoryIsLinearizable($history, [3,4]))->toBeTrue();
    $history[2]['result'] = [3,0,1000];
    expect(redisHistoryIsLinearizable($history, [3,4]))->toBeFalse();
    $history[1]['start'] = 0;
    $history[1]['end'] = 5;
    expect(redisHistoryIsLinearizable($history, [3,4]))->toBeTrue();

    $history = [
        ['op'=>'batch','cost'=>3,'start'=>0,'end'=>1,'result'=>[true,0,[[3,0,1000],[4,1,1000]]]],
        ['op'=>'batch','cost'=>1,'start'=>2,'end'=>3,'result'=>[false,1000,[[3,0,1000],[4,0,1000]]]],
    ];
    expect(redisHistoryIsLinearizable($history, [0,0]))->toBeFalse();
    $history[1]['result'][2][1] = [4,1,1000];
    expect(redisHistoryIsLinearizable($history, [0,1]))->toBeTrue();
});

test('concurrent Redis resets, reads and weighted debits have a valid linearization', function (): void {
    $endpoint = getenv('REDIS_ENDPOINT');
    if ($endpoint === false || $endpoint === '' || !function_exists('pcntl_fork')) {
        test()->markTestSkipped('Requires Redis and pcntl.');
    }
    $atomic = getenv('REDIS_ATOMIC') === '1';
    $random = new Random\Randomizer(new Random\Engine\Mt19937(567001));
    $policyA = new FixedWindowPolicy(3, 1000);
    $policyB = new FixedWindowPolicy(4, 1000);
    $a = BucketKey::from('linearization', 'a');
    $b = BucketKey::from('linearization', 'b');

    for ($round = 0; $round < 12; ++$round) {
        $space = new RedisKeyspace('linearization:' . bin2hex(random_bytes(12)), 'history');
        // One fixed authoritative instant for all participants, so the oracle
        // does not need to guess a request's Redis-side timestamp.
        $clock = new TestClock();
        $clock->ms = (int) (microtime(true) * 1000) + 600000;
        $children = [];
        try {
            for ($worker = 0; $worker < 3; ++$worker) {
                // Force reset/inspect contention in each round. Randomize
                // the other operation and weighted costs independently.
                $op = ['reset-a', 'reset-b', 'inspect-a'][$worker];
                $debit = $atomic ? ['batch','consume-a','consume-b'][$worker] : ['consume-a','consume-b','consume-a'][$worker];
                $choices = $atomic
                    ? ['batch','consume-a','consume-b','inspect-a','inspect-b','reset-a','reset-b']
                    : ['consume-a','consume-b','inspect-a','inspect-b','reset-a','reset-b'];
                $ops = [
                    [$op,1],
                    [$debit,$random->getInt(1,3)],
                    [$choices[$random->getInt(0,count($choices)-1)],$random->getInt(1,3)],
                ];
                $ops = $random->shuffleArray($ops);
                $pair = stream_socket_pair(STREAM_PF_UNIX, STREAM_SOCK_STREAM, STREAM_IPPROTO_IP);
                if ($pair === false) {
                    throw new RuntimeException('Cannot open history result channel.');
                }
                [$parent,$child] = $pair;
                $pid = pcntl_fork();
                if ($pid === -1) {
                    fclose($parent);
                    fclose($child);
                    throw new RuntimeException('Cannot fork history worker.');
                }
                if ($pid === 0) {
                    fclose($parent);
                    foreach ($children as $prior) {
                        fclose($prior);
                    }
                    try {
                        $backend = new RedisAtomicBackend(new ControlledRedisClock(new RedisSocketExecutor($endpoint),$clock),$space);
                        fwrite($child, 'R');
                        if (fread($child, 1) !== 'G') {
                            throw new RuntimeException('History worker barrier failed.');
                        }
                        $history = [];
                        foreach ($ops as [$operation,$cost]) {
                            $start = hrtime(true);
                            switch ($operation) {
                                case 'reset-a':
                                    $backend->reset($a,$policyA);
                                    $result = null;
                                    break;
                                case 'reset-b':
                                    $backend->reset($b,$policyB);
                                    $result = null;
                                    break;
                                case 'inspect-a':
                                    $result = redisHistorySnapshot($backend->inspect($a,$policyA));
                                    break;
                                case 'inspect-b':
                                    $result = redisHistorySnapshot($backend->inspect($b,$policyB));
                                    break;
                                case 'consume-a':
                                case 'consume-b':
                                    $decision = $operation === 'consume-a' ? $backend->consume($a,$policyA,$cost) : $backend->consume($b,$policyB,$cost);
                                    $result = [$decision->accepted,$decision->retryAfterMilliseconds,redisHistorySnapshot($decision->snapshot)];
                                    break;
                                case 'batch':
                                    $decision = $backend->consumeMany(new RateLimitBatch(new RateLimitCharge($a,$policyA,$cost),new RateLimitCharge($b,$policyB,$cost)));
                                    $result = [$decision->accepted,$decision->retryAfterMilliseconds,array_map(redisHistorySnapshot(...),$decision->snapshots)];
                                    break;
                                default:
                                    throw new LogicException('Unknown worker operation.');
                            }
                            $history[] = ['op'=>$operation,'cost'=>$cost,'start'=>$start,'end'=>hrtime(true),'result'=>$result];
                        }
                        $payload = json_encode($history, JSON_THROW_ON_ERROR);
                        if (fwrite($child,$payload) !== strlen($payload)) {
                            throw new RuntimeException('Incomplete history report.');
                        }
                        fclose($child);
                        exit(0);
                    } catch (Throwable $e) {
                        fwrite(STDERR,$e::class . ': ' . $e->getMessage() . PHP_EOL);
                        fclose($child);
                        exit(1);
                    }
                }
                fclose($child);
                $children[$pid] = $parent;
            }

            foreach ($children as $pipe) {
                stream_set_timeout($pipe,5);
                expect(fread($pipe,1))->toBe('R');
            }
            foreach ($children as $pipe) {
                expect(fwrite($pipe,'G'))->toBe(1);
            }
            $history = [];
            foreach ($children as $pid=>$pipe) {
                $payload = stream_get_contents($pipe);
                fclose($pipe);
                unset($children[$pid]);
                pcntl_waitpid($pid,$status);
                expect(pcntl_wifexited($status) && pcntl_wexitstatus($status) === 0)->toBeTrue();
                $history = [...$history,...json_decode($payload,true,512,JSON_THROW_ON_ERROR)];
            }

            expect(count($history))->toBe(9);
            $backend = new RedisAtomicBackend(new ControlledRedisClock(new RedisSocketExecutor($endpoint),$clock),$space);
            $final = [$backend->inspect($a,$policyA)->remaining,$backend->inspect($b,$policyB)->remaining];
            expect(redisHistoryIsLinearizable($history,$final))->toBeTrue();
        } finally {
            foreach ($children as $pid=>$pipe) {
                fclose($pipe);
                pcntl_waitpid($pid,$status);
            }
            $cleanup = new RedisAtomicBackend(new ControlledRedisClock(new RedisSocketExecutor($endpoint),$clock),$space);
            $cleanup->reset($a,$policyA);
            $cleanup->reset($b,$policyB);
        }
    }
});
