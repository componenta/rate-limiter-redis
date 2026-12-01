<?php

declare(strict_types=1);

require __DIR__ . '/../vendor/autoload.php';

use Componenta\RateLimiter\{BucketKey,RateLimitBatch,RateLimitCharge};
use Componenta\RateLimiter\Policy\FixedWindowPolicy;
use Componenta\RateLimiter\Redis\{RedisAtomicBackend,RedisBackend,RedisKeyspace};
use Componenta\RateLimiter\Redis\Transport\RedisSocketExecutor;

if (!function_exists('pcntl_fork')) {
    throw new RuntimeException('Stress test requires pcntl.');
}
$endpoint=getenv('REDIS_ENDPOINT');
if ($endpoint===false || $endpoint==='' || getenv('REDIS_ATOMIC')!=='1') {
    throw new RuntimeException('Use a disposable Redis 8.4+ with REDIS_ENDPOINT and REDIS_ATOMIC=1.');
}
$workers=8;
$iterations=2000;
$capacity=4000;
$window=60000;
$space=new RedisKeyspace('stress:' . bin2hex(random_bytes(12)),'stress');
$a=BucketKey::from('stress','shared-a');
$b=BucketKey::from('stress','shared-b');
$policyA=new FixedWindowPolicy($capacity,$window);
$policyB=new FixedWindowPolicy(48000,$window);
$children=[];
$started=hrtime(true);
try {
    for ($worker=0;$worker<$workers;++$worker) {
        $pair=stream_socket_pair(STREAM_PF_UNIX,STREAM_SOCK_STREAM,STREAM_IPPROTO_IP);
        if ($pair===false) {
            throw new RuntimeException('Cannot open worker result channel.');
        }
        [$parent,$child]=$pair;
        $pid=pcntl_fork();
        if ($pid===-1) {
            fclose($parent);
            fclose($child);
            throw new RuntimeException('Cannot start stress worker.');
        }
        if ($pid===0) {
            fclose($parent);
            foreach ($children as $previous) {
                fclose($previous);
            }
            try {
                // Both adapters share the same Redis state and transport.
                $executor=new RedisSocketExecutor($endpoint);
                $single=new RedisBackend($executor,$space);
                $atomic=new RedisAtomicBackend($executor,$space);
                $batches=[];
                for ($cost=1;$cost<=3;++$cost) {
                    $batches[$cost]=new RateLimitBatch(new RateLimitCharge($a,$policyA,$cost),new RateLimitCharge($b,$policyB,$cost));
                }
                $accepted=$denied=$debit=$batchDebit=0;
                for ($i=0;$i<$iterations;++$i) {
                    $cost=1+(($i+$worker)%3);
                    $batch=(($i+$worker)%2===0);
                    $result=$batch ? $atomic->consumeMany($batches[$cost]) : $single->consume($a,$policyA,$cost);
                    if ($result->accepted) {
                        ++$accepted;
                        $debit+=$cost;
                        if ($batch) {
                            $batchDebit+=$cost;
                        }
                    } else {
                        ++$denied;
                    }
                }
                fwrite($child,json_encode([$accepted,$denied,$debit,$batchDebit],JSON_THROW_ON_ERROR));
                fclose($child);
                exit(0);
            } catch (Throwable $e) {
                fwrite(STDERR,$e::class . ': ' . $e->getMessage() . PHP_EOL);
                fclose($child);
                exit(1);
            }
        }
        fclose($child);
        $children[$pid]=$parent;
    }
    $accepted=$denied=$debit=$batchDebit=0;
    $failed=false;
    foreach ($children as $pid=>$pipe) {
        $result=stream_get_contents($pipe);
        fclose($pipe);
        unset($children[$pid]);
        pcntl_waitpid($pid,$status);
        if (!pcntl_wifexited($status) || pcntl_wexitstatus($status)!==0 || $result===false || $result==='') {
            $failed=true;
            continue;
        }
        [$ok,$no,$spent,$batchSpent]=json_decode($result,true,512,JSON_THROW_ON_ERROR);
        $accepted+=$ok;
        $denied+=$no;
        $debit+=$spent;
        $batchDebit+=$batchSpent;
    }
    $elapsed=(hrtime(true)-$started)/1e9;
    if ($failed || $elapsed>=$window/1000 || $accepted+$denied!==$workers*$iterations || $debit!==$capacity) {
        throw new RuntimeException('Concurrent workload did not meet its invariants within one window.');
    }
    $backend=new RedisBackend(new RedisSocketExecutor($endpoint),$space);
    $actualA=$backend->inspect($a,$policyA)->remaining;
    $actualB=$backend->inspect($b,$policyB)->remaining;
    if ($actualA!==0 || $actualB!==$policyB->capacity-$batchDebit) {
        throw new RuntimeException('Overspend or partial batch debit detected.');
    }
    printf("Stress: %d workers, %d operations, %d accepted, %d denied, %d shared units and %d batch units debited, %.2fs, %.0f ops/s\n",
        $workers,$accepted+$denied,$accepted,$denied,$debit,$batchDebit,$elapsed,($accepted+$denied)/$elapsed);
} finally {
    foreach ($children as $pid=>$pipe) {
        fclose($pipe);
        pcntl_waitpid($pid,$status);
    }
    $cleanup=new RedisBackend(new RedisSocketExecutor($endpoint),$space);
    $cleanup->reset($a,$policyA);
    $cleanup->reset($b,$policyB);
}
