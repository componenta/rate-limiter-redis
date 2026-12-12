<?php

declare(strict_types=1);

require __DIR__ . '/../vendor/autoload.php';

use Componenta\Redis\RedisHashSlot;

// Compare the previous strategy (compute a CRC independently for each
// key) with the actual current batch resolver on the same PHP process.
function individualSlots(array $keys): ?int
{
    $slot = RedisHashSlot::of($keys[0]);
    for ($i = 1, $count = count($keys); $i < $count; ++$i) {
        if (RedisHashSlot::of($keys[$i]) !== $slot) {
            return null;
        }
    }
    return $slot;
}

foreach ([1, 8, 32, 128] as $count) {
    foreach ([4, 32, 128] as $length) {
        $tag = str_repeat('a', $length);
        $keys = array_map(static fn (int $i): string => 'componenta:{' . $tag . '}:' . str_pad((string) $i, 64, '0'), range(1, $count));
        $iterations = max(100, intdiv(15000, $count));
        $samples = ['individual' => [], 'common' => []];
        $expected = individualSlots($keys);
        for ($round = 0; $round < 5; ++$round) {
            foreach ($round % 2 === 0 ? ['individual', 'common'] : ['common', 'individual'] as $name) {
                $resolve = $name === 'individual' ? individualSlots(...) : static fn (array $keys): ?int => RedisHashSlot::common(...$keys);
                $start = hrtime(true);
                for ($i = 0; $i < $iterations; ++$i) {
                    $result = $resolve($keys);
                }
                $samples[$name][] = (hrtime(true) - $start) / $iterations / 1000;
                if ($result !== $expected) {
                    throw new RuntimeException('Unexpected slot result.');
                }
            }
        }
        sort($samples['individual'], SORT_NUMERIC);
        sort($samples['common'], SORT_NUMERIC);
        $before = $samples['individual'][2];
        $after = $samples['common'][2];
        printf("%3d keys, %3d tag bytes: individual %.3f us, common %.3f us, %.3fx\n", $count, $length, $before, $after, $before / $after);
    }
}
