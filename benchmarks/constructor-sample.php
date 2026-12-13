<?php

declare(strict_types=1);

use Componenta\RateLimiter\BucketKey;
use Componenta\RateLimiter\Policy\FixedWindowPolicy;
use Componenta\RateLimiter\Redis\RedisAtomicBackend;
use Componenta\RateLimiter\Redis\RedisBackend;
use Componenta\RateLimiter\Redis\RedisBackendOptions;
use Componenta\Redis\RedisKeyspace;
use Componenta\Redis\RedisOperationEffect;
use Componenta\Redis\RedisScript;
use Componenta\Redis\RedisScriptExecutorInterface;

if (count($argv) < 4 || count($argv) > 6) {
    throw new InvalidArgumentException('Expected source root, Composer autoload file, mode, count and optional first-kind index.');
}
[, $sourceRoot, $autoload, $mode] = $argv;
$sourceRoot = realpath($sourceRoot);
$autoload = realpath($autoload);
$count = $argv[4] ?? '5000';
if ($sourceRoot === false || $autoload === false || !is_file($autoload)
    || !is_file($sourceRoot . '/src/RedisBackend.php')
    || !is_file($sourceRoot . '/resources/lua/transition.lua')
    || !in_array($mode, ['timing', 'memory', 'smoke'], true)
    || !ctype_digit($count)
    || ($mode === 'timing' && ((int) $count < 100 || (int) $count > 20000))
    || ($mode === 'memory' && ((int) $count < 1 || (int) $count > 1024))) {
    throw new InvalidArgumentException('Use an existing package source and bounded constructor sample.');
}
require $autoload;
$prefix = 'Componenta\\RateLimiter\\Redis\\';
foreach (array_merge(get_declared_classes(), get_declared_interfaces(), get_declared_traits()) as $declared) {
    if (strncasecmp($declared, $prefix, strlen($prefix)) === 0) {
        throw new LogicException('Adapter source was loaded before the benchmark selected its revision.');
    }
}
$src = $sourceRoot . '/src';
$map = [];
foreach (new RecursiveIteratorIterator(new RecursiveDirectoryIterator($src, FilesystemIterator::SKIP_DOTS)) as $file) {
    if ($file->isFile() && $file->getExtension() === 'php') {
        $class = $prefix . str_replace(DIRECTORY_SEPARATOR, '\\', substr($file->getPathname(), strlen($src) + 1, -4));
        $map[$class] = $file->getPathname();
    }
}
// Select only this package's source; an incomplete revision must not silently
// fall back to another adapter revision in Composer's optimized class map.
spl_autoload_register(static function (string $class) use ($prefix, $map): void {
    if (strncasecmp($class, $prefix, strlen($prefix)) !== 0) {
        return;
    }
    if (!isset($map[$class])) {
        throw new LogicException('Selected adapter source is incomplete for ' . $class . '.');
    }
    require $map[$class];
}, prepend: true);

// Preparse definitions to measure construction, excluding class loading. No
// Engine is instantiated here and no packaged Lua source is read by this step.
foreach ([
    RedisBackend::class, RedisAtomicBackend::class, RedisBackendOptions::class,
    RedisKeyspace::class, RedisScript::class,
    Componenta\RateLimiter\Redis\Internal\Engine::class,
    Componenta\RateLimiter\Redis\Internal\ScriptSource::class,
] as $class) {
    if (!class_exists($class)) {
        throw new LogicException('Unable to load the pinned benchmark class.');
    }
}

$executor = new class implements RedisScriptExecutorInterface {
    public bool $allowInspection = false;
    public array $requests = [];

    public function executeScript(RedisScript $script, array $keys, array $arguments, RedisOperationEffect $effect): string|int|array|null
    {
        if (!$this->allowInspection) {
            throw new LogicException('Constructor unexpectedly reached the external execution boundary.');
        }
        $this->requests[] = [
            'source_sha256' => hash('sha256', $script->source),
            'source_bytes' => strlen($script->source),
            'reserves_transport_errors' => $script->reservesTransportErrors,
            'keys' => $keys,
            'arguments' => $arguments,
            'effect' => $effect->name,
        ];
        return ['ok', '4', '500'];
    }
};

$contexts = [];
for ($i = 0; $i < 16; ++$i) {
    $contexts[] = [
        new RedisKeyspace('diag:constructor:scope' . $i, $i % 2 === 0 ? null : 'tenant' . $i),
        new RedisBackendOptions(
            maxLogEntries: 128 + 16 * $i,
            maxRecordBytes: 8192 + 1024 * $i,
            maxBatchSize: 1 + $i,
            maxBatchBytes: 131072 + 2048 * $i,
            maxRecoveryHorizonMilliseconds: 5000 + 1000 * $i,
            maxBatchLogEntries: 1024 + 64 * $i,
        ),
    ];
}

$runtime = [
    'php' => PHP_VERSION,
    'sapi' => PHP_SAPI,
    'opcache_loaded' => extension_loaded('Zend OPcache'),
    'opcache_enable_cli' => ini_get('opcache.enable_cli'),
    'jit' => ini_get('opcache.jit'),
    'pcov_enabled' => ini_get('pcov.enabled'),
    'xdebug_mode' => ini_get('xdebug.mode'),
    'memory_limit' => ini_get('memory_limit'),
];

if ($mode === 'timing') {
    $iterations = (int) $count;
    $firstClass = ((int) ($argv[5] ?? 0)) % 2 === 0 ? RedisBackend::class : RedisAtomicBackend::class;
    $start = hrtime(true);
    $first = new $firstClass($executor, ...$contexts[0]);
    $firstNanoseconds = hrtime(true) - $start;
    unset($first);

    $results = [];
    foreach (['prepared inputs', 'default inputs'] as $profile) {
        foreach ([RedisBackend::class, RedisAtomicBackend::class] as $class) {
            for ($i = 0; $i < 100; ++$i) {
                $instance = new $class($executor, ...($profile === 'default inputs' ? [] : $contexts[$i % 16]));
            }
            unset($instance);
            $start = hrtime(true);
            for ($i = 0; $i < $iterations; ++$i) {
                $instance = new $class($executor, ...($profile === 'default inputs' ? [] : $contexts[$i % 16]));
            }
            $elapsed = hrtime(true) - $start;
            unset($instance);
            $results[$profile][$class] = ['iterations' => $iterations, 'elapsed_ns' => $elapsed, 'ns_per_instance' => $elapsed / $iterations];
        }
    }
    $result = ['first_class' => $firstClass, 'first_construction_ns' => $firstNanoseconds, 'warm' => $results];
} elseif ($mode === 'memory') {
    $count = (int) $count;
    if (!in_array($count, [1, 64, 256, 512], true)) {
        throw new InvalidArgumentException('Memory sample outside its bounded fixture sizes.');
    }
    $initial = memory_get_usage(false);
    $warmup = new RedisBackend($executor, ...$contexts[0]);
    unset($warmup);
    gc_collect_cycles();
    $before = memory_get_usage(false);
    $instances = [];
    for ($i = 0; $i < $count; ++$i) {
        $class = $i % 2 === 0 ? RedisBackend::class : RedisAtomicBackend::class;
        $instances[] = new $class($executor, ...$contexts[$i % 16]);
    }
    $after = memory_get_usage(false);
    $instances = [];
    gc_collect_cycles();
    $released = memory_get_usage(false);
    $result = [
        'retained_backends' => $count,
        'warmup_retained_bytes' => $before - $initial,
        'retained_increment_bytes' => $after - $before,
        'after_release_increment_bytes' => $released - $before,
        'memory_metric' => 'memory_get_usage(false); not RSS',
    ];
} else {
    $backends = [];
    foreach ([0, 1, 2, 15] as $i) {
        $backends[] = [new RedisBackend($executor, ...$contexts[$i]), $i];
        $backends[] = [new RedisAtomicBackend($executor, ...$contexts[$i]), $i];
    }
    // Constructor timing and memory modes never enable this external boundary.
    $executor->allowInspection = true;
    $key = BucketKey::from('constructor-benchmark', 'subject');
    $policy = new FixedWindowPolicy(5, 1000);
    foreach ($backends as [$backend, $i]) {
        $snapshot = $backend->inspect($key, $policy);
        if ($snapshot->limit !== 5 || $snapshot->remaining !== 4 || $snapshot->resetAfterMilliseconds !== 500) {
            throw new LogicException('Unexpected public inspection result.');
        }
        $request = $executor->requests[array_key_last($executor->requests)];
        $expectedKey = 'diag:constructor:scope' . $i . ':' . ($i % 2 === 0 ? '' : '{tenant' . $i . '}:') . $key->digest;
        $expectedOptions = ['inspect', (string) (128 + 16 * $i), (string) (8192 + 1024 * $i), (string) (131072 + 2048 * $i), (string) (5000 + 1000 * $i), (string) (1024 + 64 * $i)];
        if ($request['keys'] !== [$expectedKey] || array_slice($request['arguments'], 0, 6) !== $expectedOptions || $request['effect'] !== 'ReadOnly') {
            throw new LogicException('Per-backend public request context changed.');
        }
    }
    $result = ['requests' => $executor->requests];
}

echo json_encode(['source' => $sourceRoot, 'mode' => $mode, 'runtime' => $runtime, 'result' => $result], JSON_THROW_ON_ERROR | JSON_UNESCAPED_SLASHES), "\n";
