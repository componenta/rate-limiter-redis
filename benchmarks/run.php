<?php

declare(strict_types=1);

require __DIR__ . '/../vendor/autoload.php';

use Componenta\RateLimiter\{BucketKey,RateLimitBatch,RateLimitCharge};
use Componenta\RateLimiter\Policy\{FixedWindowPolicy,SlidingWindowLogPolicy,TokenBucketPolicy,GcraPolicy,SlidingWindowCounterPolicy};
use Componenta\RateLimiter\Redis\RedisAtomicBackend;
use Componenta\Redis\RedisKeyspace;
use Componenta\Redis\Transport\RedisSocketExecutor;

$endpoint=getenv('REDIS_ENDPOINT') ?: '127.0.0.1:6379';
$iterations=filter_var(getenv('BENCH_ITERATIONS') ?: '2000',FILTER_VALIDATE_INT,['options'=>['min_range'=>100,'max_range'=>10000]]);
if ($iterations===false) { throw new InvalidArgumentException('BENCH_ITERATIONS must be 100..10000.'); }
$space=new RedisKeyspace('bench:' . bin2hex(random_bytes(8)), 'bench');
$backend=new RedisAtomicBackend(new RedisSocketExecutor($endpoint),$space);

/** Report observed end-to-end single-client latency, not server-only latency. */
function measure(string $name,int $iterations,callable $call): void {
    $samples=[];
    $begin=hrtime(true);
    for ($i=0;$i<$iterations;++$i) {
        $start=hrtime(true);
        $call();
        $samples[]=(hrtime(true)-$start)/1000;
    }
    $seconds=(hrtime(true)-$begin)/1e9;
    sort($samples,SORT_NUMERIC);
    $percentile=static fn(float $p):float=>$samples[(int)ceil($p*count($samples))-1];
    printf("%-24s %7d ops %9.0f ops/s  p50=%8.1f us  p95=%8.1f us  p99=%8.1f us\n",$name,$iterations,$iterations/$seconds,$percentile(.5),$percentile(.95),$percentile(.99));
}

foreach ([
    'fixed'=>new FixedWindowPolicy(100000,60000),
    'counter'=>new SlidingWindowCounterPolicy(100000,60000),
    'token'=>new TokenBucketPolicy(100000,1000,1000),
    'gcra'=>new GcraPolicy(100000,1000,1000),
] as $name=>$policy) {
    $key=BucketKey::from('bench',$name);
    try {
        $backend->consume($key,$policy,1);
        measure($name . ' accept',$iterations,static function()use($backend,$key,$policy):void {
            if (!$backend->consume($key,$policy,1)->accepted) { throw new RuntimeException('Unexpected benchmark denial.'); }
        });
        measure($name . ' inspect',$iterations,static fn()=> $backend->inspect($key,$policy));
    } finally { $backend->reset($key,$policy); }
}
$key=BucketKey::from('bench','full-log');
$log=new SlidingWindowLogPolicy(1024,60000);
try {
    for ($i=0;$i<1024;++$i) {
        if (!$backend->consume($key,$log,1)->accepted) { throw new RuntimeException('Unexpected log seed denial.'); }
        usleep(1500);
    }
    measure('1024-entry log deny',$iterations,static function()use($backend,$key,$log):void {
        if ($backend->consume($key,$log,1)->accepted) { throw new RuntimeException('Benchmark log expired.'); }
    });
    measure('1024-entry log inspect',$iterations,static fn()=> $backend->inspect($key,$log));
} finally { $backend->reset($key,$log); }

if (getenv('REDIS_ATOMIC')==='1') {
    $charges=[];
    for ($i=0;$i<16;++$i) { $charges[]=RateLimitCharge::from('bench','batch-' . $i,new FixedWindowPolicy(100000,60000)); }
    $batch=new RateLimitBatch(...$charges);
    try {
        $backend->consumeMany($batch);
        measure('16-bucket batch accept',$iterations,static function()use($backend,$batch):void {
            if (!$backend->consumeMany($batch)->accepted) { throw new RuntimeException('Unexpected batch denial.'); }
        });
    } finally {
        foreach ($charges as $charge) { $backend->reset($charge->key,$charge->policy); }
    }
}
