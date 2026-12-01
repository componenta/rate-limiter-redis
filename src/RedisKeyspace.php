<?php

declare(strict_types=1);

namespace Componenta\RateLimiter\Redis;

use Componenta\RateLimiter\BucketKey;

final readonly class RedisKeyspace
{
    public function __construct(
        public string $prefix = 'componenta:rl:v1',
        public ?string $hashTag = null,
    ) {
        if (preg_match('/\A[A-Za-z0-9:_-]{1,128}\z/', $prefix) !== 1
            || ($hashTag !== null && preg_match('/\A[A-Za-z0-9:_-]{1,128}\z/', $hashTag) !== 1)) {
            throw new \InvalidArgumentException('Invalid Redis rate limiter keyspace.');
        }
    }

    public function key(BucketKey $bucket): string
    {
        return $this->prefix . ':' . ($this->hashTag === null ? '' : '{' . $this->hashTag . '}:') . $bucket->digest;
    }

    /** @return array{prefix: string, hashTag: ?string} */
    public function __serialize(): array
    {
        return ['prefix' => $this->prefix, 'hashTag' => $this->hashTag];
    }

    /** @param array<array-key, mixed> $data */
    public function __unserialize(array $data): void
    {
        if (count($data) !== 2 || !is_string($data['prefix'] ?? null)
            || !array_key_exists('hashTag', $data)
            || ($data['hashTag'] !== null && !is_string($data['hashTag']))) {
            throw new \InvalidArgumentException('Invalid serialized Redis keyspace.');
        }
        $this->__construct($data['prefix'], $data['hashTag']);
    }
}
