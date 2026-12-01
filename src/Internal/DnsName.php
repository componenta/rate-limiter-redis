<?php

declare(strict_types=1);

namespace Componenta\RateLimiter\Redis\Internal;

/** @internal Reference DNS identities must not be interpreted as legacy numeric IPs by the socket resolver. */
final class DnsName
{
    public static function isUnambiguous(string $name): bool
    {
        // Every label has 1..63 ASCII characters and starts and ends
        // with an alphanumeric character. PHP's FILTER_VALIDATE_DOMAIN
        // can accept a final label ending in a hyphen before the root dot.
        // The optional presentation-format root dot is not an extra DNS
        // label. A 253-byte name plus that dot is still a valid FQDN.
        if (strlen($name) > (str_ends_with($name, '.') ? 254 : 253)
            || preg_match('/\A[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?(?:\.[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?)*\.?\z/', $name) !== 1) {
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
