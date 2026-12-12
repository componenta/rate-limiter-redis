<?php

declare(strict_types=1);

require_once __DIR__ . '/Support/ScriptFixture.php';

use Componenta\Redis\Transport\RedisSocketExecutor;

test('Lua integer parsing and division are exact across the full supported range', function (): void {
    $endpoint = getenv('REDIS_ENDPOINT');
    if ($endpoint === false || $endpoint === '') {
        test()->markTestSkipped('Requires real Redis Lua.');
    }
    $source = file_get_contents(__DIR__ . '/../resources/lua/transition.lua');
    if ($source === false) {
        throw new LogicException('Missing production Lua script.');
    }
    $end = strpos($source, 'local op = ARGV[1]');
    if ($end === false) {
        throw new LogicException('Missing numeric helper boundary.');
    }
    // Exercise the exact production helpers inside the real Redis Lua VM.
    // No writes; output stays within the transport response bound.
    $script = substr($source, 0, $end) . <<<'LUA'
local results={}
for i=1,#ARGV,2 do
    local a,b=number(ARGV[i]),number(ARGV[i+1])
    if a==nil or b==nil or b==0 then
        results[#results+1]="invalid"
    else
        results[#results+1]=dec(a)
        results[#results+1]=dec(floorDiv(a,b))
        results[#results+1]=dec(ceilDiv(a,b))
    end
end
return results
LUA;
    $executor = new RedisSocketExecutor($endpoint);
    $random = new Random\Randomizer(new Random\Engine\Mt19937(617784));
    $m = 4503599627370495;
    $args = [];
    $expected = [];
    $key = ['numeric:' . bin2hex(random_bytes(8))];
    $flush = static function () use ($executor,$script,$key,&$args,&$expected): void {
        if ($args !== []) {
            expect(executeFixtureScript($executor, $script,$key,$args,false))->toBe($expected);
            $args = $expected = [];
        }
    };
    $add = static function (int $a,int $b) use (&$args,&$expected,$flush): void {
        array_push($args,(string)$a,(string)$b);
        array_push($expected,(string)$a,(string)intdiv($a,$b),(string)(intdiv($a,$b)+(int)($a%$b!==0)));
        if (count($args)===160) { $flush(); }
    };
    foreach ([1,2,3,7,10,1023,1024,65535,65536,1000000007,$m-1,$m] as $b) {
        foreach ([0,1,$b-1,$b,min($b+1,$m),$m-1,$m] as $a) {
            $add($a,$b);
        }
    }
    for ($i=0;$i<5000;++$i) {
        $add($random->getInt(0,$m),$random->getInt(1,$m));
        // Near a large exact multiple, quotient and ceiling differ by one.
        $b=$random->getInt(1,1000000000);
        $q=$random->getInt(0,intdiv($m,$b));
        $multiple=$q*$b;
        foreach ([-1,0,1] as $delta) {
            $a=$multiple+$delta;
            if ($a>=0 && $a<=$m) { $add($a,$b); }
        }
    }
    $flush();
    foreach (['','00','01','-1','+1','1.0','1e2',' 1','1 ','4503599627370496','99999999999999999'] as $bad) {
        expect(executeFixtureScript($executor, $script,$key,[$bad,'1'],false))->toBe(['invalid']);
    }
});


test('Lua Euclidean remainder and gcd agree with PHP exact integer arithmetic at the supported ceiling', function (): void {
    $endpoint = getenv('REDIS_ENDPOINT');
    if ($endpoint === false || $endpoint === '') {
        test()->markTestSkipped('Requires real Redis Lua.');
    }
    $source = file_get_contents(__DIR__ . '/../resources/lua/transition.lua');
    if ($source === false || ($end = strpos($source,'local op = ARGV[1]')) === false) {
        throw new LogicException('Missing production Lua helper boundary.');
    }
    $script = substr($source,0,$end) . <<<'LUA'
local results={}
for i=1,#ARGV,2 do
    local a,b=number(ARGV[i]),number(ARGV[i+1])
    results[#results+1]=dec(remainder(a,b))
    results[#results+1]=dec(gcd(a,b))
end
return results
LUA;
    $executor = new RedisSocketExecutor($endpoint);
    $random = new Random\Randomizer(new Random\Engine\Mt19937(617785));
    $m = 4503599627370495;
    $arguments = $expected = [];
    $key = ['gcd-test:' . bin2hex(random_bytes(8))];
    $flush = static function () use ($executor,$script,$key,&$arguments,&$expected): void {
        if ($arguments !== []) {
            expect(executeFixtureScript($executor, $script,$key,$arguments,false))->toBe($expected);
            $arguments = $expected = [];
        }
    };
    $add = static function (int $a,int $b) use (&$arguments,&$expected,$flush): void {
        array_push($arguments,(string)$a,(string)$b);
        $r = $a%$b;
        $x=$a;
        $y=$b;
        while ($y !== 0) {
            [$x,$y]=[$y,$x%$y];
        }
        array_push($expected,(string)$r,(string)$x);
        if (count($arguments)===200) { $flush(); }
    };
    foreach ([1,2,3,7,65536,1000000007,$m-2,$m-1,$m] as $b) {
        foreach ([0,1,$b-1,$b,min($b+1,$m),$m-1,$m] as $a) {
            $add($a,$b);
        }
    }
    // Consecutive Fibonacci values exercise the long Euclidean path.
    $a=1;
    $b=1;
    while ($a+$b <= $m) {
        $add($b,$a);
        [$a,$b]=[$b,$a+$b];
    }
    for ($i=0;$i<4000;++$i) {
        $add($random->getInt(0,$m),$random->getInt(1,$m));
        $factor=$random->getInt(1,1000000000);
        $a=$random->getInt(1,intdiv($m,$factor))*$factor;
        $b=$random->getInt(1,intdiv($m,$factor))*$factor;
        $add($a,$b);
    }
    $flush();
});
