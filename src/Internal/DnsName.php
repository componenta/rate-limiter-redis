<?php

declare(strict_types=1);

namespace Componenta\RateLimiter\Redis\Internal;

/** @internal Reference DNS identities must not be interpreted as legacy numeric IPs by the socket resolver. */
final class DnsName
{
    public static function isUnambiguous(string $name): bool
    {
        if (strlen($name) > 253 || filter_var($name, FILTER_VALIDATE_DOMAIN, FILTER_FLAG_HOSTNAME) === false) {
            return false;
        }

        // inet_pton accepts canonical IPv4/IPv6 only. Socket resolvers may
        // also accept inet_aton forms (one to four decimal/octal/hexadecimal
        // components). Do not authenticate those addresses as DNS SANs.
        // A trailing root dot does not make an all-numeric address a safe
        // DNS identity; ordinary names containing numeric labels remain valid.
        return preg_match('/\A(?:[0-9]+|0[xX][0-9A-Fa-f]+)(?:\.(?:[0-9]+|0[xX][0-9A-Fa-f]+)){0,3}\.?\z/', $name) !== 1;
    }
}
