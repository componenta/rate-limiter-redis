<?php

declare(strict_types=1);

use Componenta\RateLimiter\BucketKey;
use Componenta\RateLimiter\CompositeRateLimitResult;
use Componenta\RateLimiter\Policy\FixedWindowPolicy;
use Componenta\RateLimiter\RateLimitBatch;
use Componenta\RateLimiter\RateLimitCharge;
use Componenta\RateLimiter\Redis\RedisAtomicBackend;
use Componenta\RateLimiter\Redis\RedisBackendOptions;
use Componenta\Redis\RedisKeyspace;
use Componenta\Redis\RedisOperationEffect;
use Componenta\Redis\RedisScript;
use Componenta\Redis\RedisScriptExecutorInterface;

// One process selects a complete adapter source tree and one bounded profile.
$options = getopt('', ['source-root:', 'autoload:', 'profile:']);
if (PHP_SAPI !== 'cli' || PHP_MAJOR_VERSION !== 8 || PHP_MINOR_VERSION !== 5 || $options === false) {
    throw new InvalidArgumentException('Use PHP 8.5 CLI with --source-root, --autoload and --profile.');
}
foreach (['source-root', 'autoload', 'profile'] as $name) {
    if (!isset($options[$name]) || !is_string($options[$name])) {
        throw new InvalidArgumentException('Provide one string value for --' . $name . '.');
    }
}
$profiles = ['batch1' => [1, 5000], 'batch16' => [16, 1000], 'batch128' => [128, 250]];
$profile = $options['profile'];
if (!isset($profiles[$profile])) {
    throw new InvalidArgumentException('Unsupported bounded batch profile.');
}
[$batchSize, $iterations] = $profiles[$profile];
$sourceRoot = realpath($options['source-root']);
$autoload = realpath($options['autoload']);
if ($sourceRoot === false || !is_dir($sourceRoot) || $autoload === false || !is_file($autoload)) {
    throw new InvalidArgumentException('Select an existing complete adapter root and Composer autoload file.');
}
$hashFile = static function (string $file): string {
    $hash = hash_file('sha256', $file);
    if ($hash === false) {
        throw new RuntimeException('Unable to hash selected source file ' . $file . '.');
    }

    return $hash;
};
$sourceHashes = static function (string $root) use ($hashFile): array {
    $hashes = [];
    foreach (['src', 'resources'] as $directory) {
        $path = $root . '/' . $directory;
        if (!is_dir($path)) {
            throw new LogicException('Selected adapter source tree is incomplete.');
        }
        $files = new RecursiveIteratorIterator(new RecursiveDirectoryIterator($path, FilesystemIterator::SKIP_DOTS));
        foreach ($files as $file) {
            if ($file->isFile()) {
                $physical = realpath($file->getPathname());
                if ($physical === false || !str_starts_with($physical, $root . '/')) {
                    throw new LogicException('Adapter source file escapes its selected root.');
                }
                $hashes[substr($physical, strlen($root) + 1)] = $hashFile($physical);
            }
        }
    }
    ksort($hashes, SORT_STRING);

    return $hashes;
};
$sourceHashesBefore = $sourceHashes($sourceRoot);
$expectedSourceFiles = [
    'resources/lua/transition.lua',
    'src/Internal/CounterClockPhase.php',
    'src/Internal/Engine.php',
    'src/Internal/ScriptSource.php',
    'src/RedisAtomicBackend.php',
    'src/RedisBackend.php',
    'src/RedisBackendOptions.php',
];
if (array_keys($sourceHashesBefore) !== $expectedSourceFiles) {
    throw new LogicException('Select the complete six-class adapter and its packaged Lua resource.');
}
$fileHashesBefore = [$autoload => $hashFile($autoload), __FILE__ => $hashFile(__FILE__)];
foreach ($sourceHashesBefore as $relative => $hash) {
    $fileHashesBefore[$sourceRoot . '/' . $relative] = $hash;
}
$adapterPrefix = 'Componenta\\RateLimiter\\Redis\\';
$assertNoAdapter = static function () use ($adapterPrefix): void {
    foreach (array_merge(get_declared_classes(), get_declared_interfaces(), get_declared_traits()) as $class) {
        if (str_starts_with(strtolower($class), strtolower($adapterPrefix))) {
            throw new LogicException('An adapter definition was loaded before explicit source selection.');
        }
    }
};
$assertNoAdapter();
// Isolate any variables introduced by the selected Composer bootstrap.
(static function (string $file): void {
    require $file;
})($autoload);
$assertNoAdapter();

spl_autoload_register(static function (string $class) use ($adapterPrefix, $sourceRoot, $sourceHashesBefore): void {
    if (!str_starts_with(strtolower($class), strtolower($adapterPrefix))) {
        return;
    }
    $relative = 'src/' . str_replace('\\', '/', substr($class, strlen($adapterPrefix))) . '.php';
    if (!isset($sourceHashesBefore[$relative])) {
        throw new LogicException('Selected adapter source has no file for ' . $class . '.');
    }
    $selected = $sourceRoot . '/' . $relative;
    require_once $selected;
    if (!class_exists($class, false) && !interface_exists($class, false) && !trait_exists($class, false)) {
        throw new LogicException('Selected file did not declare the requested adapter definition.');
    }
    $file = (new ReflectionClass($class))->getFileName();
    if ($file === false || realpath($file) !== $selected) {
        throw new LogicException('Adapter definition did not originate from its selected physical file.');
    }
}, prepend: true);

$definitions = [];
foreach ([
    Componenta\RateLimiter\Redis\Internal\CounterClockPhase::class,
    Componenta\RateLimiter\Redis\Internal\Engine::class,
    Componenta\RateLimiter\Redis\Internal\ScriptSource::class,
    RedisAtomicBackend::class,
    Componenta\RateLimiter\Redis\RedisBackend::class,
    RedisBackendOptions::class,
    BucketKey::class,
    RateLimitBatch::class,
    RateLimitCharge::class,
    FixedWindowPolicy::class,
    CompositeRateLimitResult::class,
    Componenta\RateLimiter\RateLimitSnapshot::class,
    Componenta\RateLimiter\Internal\Limits::class,
    Componenta\RateLimiter\RateLimitBackendInterface::class,
    Componenta\RateLimiter\AtomicMultiBucketBackendInterface::class,
    RedisKeyspace::class,
    RedisScript::class,
    RedisScriptExecutorInterface::class,
    RedisOperationEffect::class,
] as $class) {
    if (!class_exists($class) && !interface_exists($class)) {
        throw new LogicException('Unable to load real owned definition ' . $class . '.');
    }
    $file = (new ReflectionClass($class))->getFileName();
    $path = $file === false ? false : realpath($file);
    if ($path === false) {
        throw new LogicException('Owned definition has no physical source file.');
    }
    $fileHashesBefore[$path] = $hashFile($path);
    $definitions[$class] = ['file' => $path, 'sha256' => $fileHashesBefore[$path]];
}

$ini = [];
foreach ([
    'opcache.enable_cli', 'opcache.jit', 'opcache.jit_buffer_size',
    'pcov.enabled', 'xdebug.mode', 'memory_limit', 'auto_prepend_file', 'auto_append_file',
] as $name) {
    $ini[$name] = ini_get($name);
}
$isOff = static fn (string|false $value): bool => in_array(strtolower((string) $value), ['', '0', 'off', 'disable'], true);
foreach (['opcache.enable_cli', 'opcache.jit', 'opcache.jit_buffer_size', 'pcov.enabled', 'xdebug.mode'] as $name) {
    if (!$isOff($ini[$name])) {
        throw new LogicException('Benchmark requires disabled ' . $name . '.');
    }
}
if (PHP_INT_SIZE !== 8 || getenv('XDEBUG_MODE') !== 'off'
    || $ini['auto_prepend_file'] !== '' || $ini['auto_append_file'] !== '') {
    throw new LogicException('Use 64-bit PHP with XDEBUG_MODE=off and no automatic prepend/append scripts.');
}
$extensions = [];
foreach (get_loaded_extensions() as $extension) {
    $extensions[$extension] = phpversion($extension);
}
ksort($extensions, SORT_STRING);
$runtime = [
    'php' => PHP_VERSION, 'php_binary' => PHP_BINARY, 'sapi' => PHP_SAPI,
    'integer_bytes' => PHP_INT_SIZE, 'zts' => PHP_ZTS,
    'ini' => $ini, 'ini_loaded_file' => php_ini_loaded_file(),
    'ini_scanned_files' => php_ini_scanned_files(),
    'xdebug_mode_environment' => getenv('XDEBUG_MODE'),
    'extensions' => $extensions, 'gc_enabled' => gc_enabled(),
];

// Ordinary fixed-window denials: every remaining quota is strictly below its
// requested cost. Distinct values also exercise the public input/output order.
$policy = new FixedWindowPolicy(100, 1000);
$keyspace = new RedisKeyspace('benchmark:rate:v1', 'bench');
$backendOptions = new RedisBackendOptions();
$expectedFingerprint = hash('sha256', 'v1|fixed-window|100|1000');
$expectedKeys = [];
$expectedArguments = ['consume', '1024', '65536', '1048576', '86400000', '4096'];
$expectedSnapshots = [];
$reply = ['ok', '0', '1000'];
$charges = [];
$namespace = 'distinct-batch-benchmark';
for ($index = 0; $index < $batchSize; ++$index) {
    $subject = 'bucket-' . str_pad((string) $index, 3, '0', STR_PAD_LEFT);
    $remaining = $index % 3;
    $cost = $remaining + 1;
    $digest = hash('sha256', "componenta/rl-key/v1\0" . pack('N', strlen($namespace)) . $namespace
        . pack('N', strlen($subject)) . $subject);
    $expectedKeys[] = 'benchmark:rate:v1:{bench}:' . $digest;
    array_push($expectedArguments, 'fixed', $expectedFingerprint, '100', '1000', '0', (string) $cost);
    $expectedSnapshots[] = ['limit' => 100, 'remaining' => $remaining, 'reset_after_ms' => 1000];
    array_push($reply, (string) $remaining, '1000');
    $charges[] = new RateLimitCharge(BucketKey::from($namespace, $subject), $policy, $cost);
}
$batch = new RateLimitBatch(...$charges);
$scriptSource = file_get_contents($sourceRoot . '/resources/lua/transition.lua');
if ($scriptSource === false || $scriptSource === '') {
    throw new LogicException('Packaged Lua resource is unavailable.');
}
$jsonFlags = JSON_THROW_ON_ERROR | JSON_UNESCAPED_SLASHES;
$expectedValues = ['accepted' => false, 'retry_after_ms' => 1000, 'snapshots' => $expectedSnapshots];
$expectedRequest = [
    'keys' => $expectedKeys,
    'arguments' => $expectedArguments,
    'effect' => 'MayMutate',
    'script_sha256' => hash('sha256', $scriptSource),
    'reserves_transport_errors' => true,
];
$expectedPublicChecksum = hash('sha256', json_encode($expectedValues, $jsonFlags));
$expectedRequestChecksum = hash('sha256', json_encode($expectedRequest, $jsonFlags));
$executor = new class ($reply) implements RedisScriptExecutorInterface {
    public ?array $lastRequest = null;

    public function __construct(public readonly array $reply)
    {
    }

    public function executeScript(
        RedisScript $script,
        array $keys,
        array $arguments,
        RedisOperationEffect $effect,
    ): string|int|array|null {
        // Retain only the last boundary call; no per-call validation or log.
        $this->lastRequest = [$script, $keys, $arguments, $effect];

        return $this->reply;
    }
};
$backend = new RedisAtomicBackend($executor, $keyspace, $backendOptions);
$verify = static function (CompositeRateLimitResult $result) use (
    $executor,
    $expectedValues,
    $expectedKeys,
    $expectedArguments,
    $scriptSource,
    $expectedRequest,
    $expectedPublicChecksum,
    $expectedRequestChecksum,
    $jsonFlags,
): array {
    $snapshots = [];
    foreach ($result->snapshots as $snapshot) {
        $snapshots[] = [
            'limit' => $snapshot->limit,
            'remaining' => $snapshot->remaining,
            'reset_after_ms' => $snapshot->resetAfterMilliseconds,
        ];
    }
    $values = [
        'accepted' => $result->accepted,
        'retry_after_ms' => $result->retryAfterMilliseconds,
        'snapshots' => $snapshots,
    ];
    if ($values !== $expectedValues || $executor->lastRequest === null) {
        throw new LogicException('Public quota result differs from the independent expected fixture.');
    }
    [$script, $keys, $arguments, $effect] = $executor->lastRequest;
    if ($keys !== $expectedKeys || $arguments !== $expectedArguments || $effect !== RedisOperationEffect::MayMutate
        || $script->source !== $scriptSource || $script->reservesTransportErrors !== true) {
        throw new LogicException('Public script-execution request differs from the independent expected fixture.');
    }
    $request = [
        'keys' => $keys,
        'arguments' => $arguments,
        'effect' => $effect->name,
        'script_sha256' => hash('sha256', $script->source),
        'reserves_transport_errors' => $script->reservesTransportErrors,
    ];
    $publicChecksum = hash('sha256', json_encode($values, $jsonFlags));
    $requestChecksum = hash('sha256', json_encode($request, $jsonFlags));
    if ($request !== $expectedRequest || $publicChecksum !== $expectedPublicChecksum
        || $requestChecksum !== $expectedRequestChecksum) {
        throw new LogicException('Public result or request checksum does not match the independent expected checksum.');
    }

    return ['public' => $publicChecksum, 'request' => $requestChecksum];
};
$result = $backend->consumeMany($batch);
$initialChecksums = $verify($result);
for ($index = 0; $index < 100; ++$index) {
    $result = $backend->consumeMany($batch);
}
$warmupChecksums = $verify($result);
$samples = [];
for ($sample = 0; $sample < 3; ++$sample) {
    $beforeChecksums = $verify($result);
    unset($result);
    $started = hrtime(true);
    for ($index = 0; $index < $iterations; ++$index) {
        $result = $backend->consumeMany($batch);
    }
    $elapsed = hrtime(true) - $started;
    $afterChecksums = $verify($result);
    $samples[] = [
        'sample' => $sample + 1, 'iterations' => $iterations, 'elapsed_ns' => $elapsed,
        'ns_per_call' => $elapsed / $iterations,
        'before_checksums' => $beforeChecksums, 'after_checksums' => $afterChecksums,
        'public_values_verified' => true, 'request_verified' => true,
    ];
}
$finalChecksums = $verify($result);
unset($result);
$sourceHashesAfter = $sourceHashes($sourceRoot);
if ($sourceHashesAfter !== $sourceHashesBefore) {
    throw new LogicException('Selected adapter src/resources changed during the worker.');
}
$fileHashesAfter = [];
foreach ($fileHashesBefore as $file => $hash) {
    $fileHashesAfter[$file] = $hashFile($file);
    if ($fileHashesAfter[$file] !== $hash) {
        throw new LogicException('Selected runtime, harness or real owned definition changed during measurement.');
    }
}
if ($executor->reply !== $reply) {
    throw new LogicException('Fixed external reply fixture changed.');
}

echo json_encode([
    'schema_version' => 1, 'profile' => $profile, 'pid' => getmypid(),
    'parameters' => [
        'batch_size' => $batchSize, 'iterations_per_sample' => $iterations,
        'samples' => 3, 'warmup' => 100,
        'policy' => ['algorithm' => 'fixed', 'capacity' => 100, 'window_ms' => 1000],
        'remaining_pattern' => 'index modulo 3', 'cost_pattern' => 'remaining plus 1',
    ],
    'source' => ['root' => $sourceRoot, 'hashes_before' => $sourceHashesBefore, 'hashes_after' => $sourceHashesAfter],
    'autoload' => ['file' => $autoload, 'sha256_before' => $fileHashesBefore[$autoload], 'sha256_after' => $fileHashesAfter[$autoload]],
    'harness' => ['file' => __FILE__, 'sha256_before' => $fileHashesBefore[__FILE__], 'sha256_after' => $fileHashesAfter[__FILE__]],
    'runtime' => $runtime, 'loaded_definitions' => $definitions,
    'file_hashes_before' => $fileHashesBefore, 'file_hashes_after' => $fileHashesAfter,
    'fixture' => [
        'keys' => $expectedKeys, 'arguments' => $expectedArguments, 'reply' => $reply,
        'expected_public_values' => $expectedValues,
        'expected_public_values_checksum' => $expectedPublicChecksum,
        'expected_request_checksum' => $expectedRequestChecksum,
        'script_sha256' => hash('sha256', $scriptSource),
        'reserves_transport_errors' => true, 'effect' => 'MayMutate',
    ],
    'validation' => [
        'initial_checksums' => $initialChecksums, 'after_warmup_checksums' => $warmupChecksums,
        'final_checksums' => $finalChecksums, 'public_values_verified' => true, 'request_verified' => true,
    ],
    'samples' => $samples,
], $jsonFlags), "\n";
