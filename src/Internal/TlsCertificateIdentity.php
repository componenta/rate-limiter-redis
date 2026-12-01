<?php

declare(strict_types=1);

namespace Componenta\RateLimiter\Redis\Internal;

/**
 * @internal Supplemental typed SAN identity check (RFC 9525).
 *
 * PHP/OpenSSL still verifies the chain, validity and peer name. Some PHP
 * versions fall back to Common Name even after a mismatching SAN. Never
 * use that fallback as sufficient identity for an authenticated Redis peer.
 * Parse only the DER fields necessary to locate subjectAltName, not a
 * printable SAN list (which is ambiguous when a name contains separators).
 */
final class TlsCertificateIdentity
{
    private const int MAX_CERTIFICATE_BYTES = 1048576;

    public static function matches(\OpenSSLCertificate $certificate, string $host): bool
    {
        $pem = '';
        if (!openssl_x509_export($certificate, $pem)
            || !is_string($pem)
            || strlen($pem) > 2 * self::MAX_CERTIFICATE_BYTES
            || preg_match('/\A-----BEGIN CERTIFICATE-----\r?\n([A-Za-z0-9+\/=\r\n]+)-----END CERTIFICATE-----\r?\n?\z/', $pem, $parts) !== 1) {
            return false;
        }
        $der = base64_decode($parts[1], true);
        return $der !== false && self::matchesDer($der, $host);
    }

    /** The DER certificate is already verified by OpenSSL on the TLS stream. */
    public static function matchesDer(string $der, string $host): bool
    {
        if (strlen($der) > self::MAX_CERTIFICATE_BYTES || $host === '' || str_contains($host, "\0")) {
            return false;
        }
        try {
            $offset = 0;
            [, $outer] = self::read($der, $offset, 0x30);
            self::end($der, $offset);
            $offset = 0;
            [, $tbs] = self::read($outer, $offset, 0x30);
            self::read($outer, $offset, 0x30); // signatureAlgorithm
            self::read($outer, $offset, 0x03); // signatureValue
            self::end($outer, $offset);

            $offset = 0;
            if (($tbs[$offset] ?? '') === "\xa0") {
                self::read($tbs, $offset, 0xa0); // explicit version
            }
            self::read($tbs, $offset, 0x02); // serialNumber
            for ($i = 0; $i < 5; ++$i) {
                // signature, issuer, validity, subject, subjectPublicKeyInfo
                self::read($tbs, $offset, 0x30);
            }
            foreach ([0x81, 0x82] as $tag) {
                if (($tbs[$offset] ?? '') === chr($tag)) {
                    self::read($tbs, $offset, $tag); // optional unique IDs
                }
            }
            if ($offset === strlen($tbs)) {
                return false; // no extensions, therefore no SAN
            }
            [, $explicit] = self::read($tbs, $offset, 0xa3);
            self::end($tbs, $offset);
            $offset = 0;
            [, $extensions] = self::read($explicit, $offset, 0x30);
            self::end($explicit, $offset);

            $offset = 0;
            $san = null;
            while ($offset < strlen($extensions)) {
                [, $extension] = self::read($extensions, $offset, 0x30);
                $at = 0;
                [, $oid] = self::read($extension, $at, 0x06);
                if (($extension[$at] ?? '') === "\x01") {
                    [, $critical] = self::read($extension, $at, 0x01);
                    if ($critical !== "\xff" && $critical !== "\0") {
                        return false;
                    }
                }
                [, $value] = self::read($extension, $at, 0x04);
                self::end($extension, $at);
                if ($oid === "\x55\x1d\x11") {
                    if ($san !== null) {
                        return false; // duplicate extension is invalid
                    }
                    $san = $value;
                }
            }
            if ($san === null) {
                return false;
            }
            return self::matchesNames($san, $host);
        } catch (\UnexpectedValueException) {
            return false;
        }
    }

    private static function matchesNames(string $san, string $host): bool
    {
        $offset = 0;
        [, $names] = self::read($san, $offset, 0x30);
        self::end($san, $offset);
        $ip = inet_pton($host);
        if ($ip === false && !DnsName::isUnambiguous($host)) {
            return false;
        }
        $matched = false;
        $offset = 0;
        while ($offset < strlen($names)) {
            [$tag, $name] = self::read($names, $offset);
            if ($tag === 0x87) { // iPAddress, raw 4 or 16 octets
                if (strlen($name) !== 4 && strlen($name) !== 16) {
                    return false;
                }
                $matched = $matched || ($ip !== false && $name === $ip);
            } elseif ($tag === 0x82 && $ip === false) { // dNSName, IA5String
                $matched = $matched || self::matchesDns($name, $host);
            }
            // Other GeneralName types are never DNS or IP identities.
        }
        return $matched;
    }

    private static function matchesDns(string $name, string $host): bool
    {
        // ASCII A-labels only (as required by the endpoint configuration).
        // A wildcard must constitute the complete left-most label.
        $dns = str_starts_with($name, '*.') ? substr($name, 2) : $name;
        if (!DnsName::isUnambiguous($dns)) {
            return false;
        }
        $name = strtolower($name);
        $host = strtolower($host);
        if (str_ends_with($name, '.')) {
            $name = substr($name, 0, -1);
        }
        if (str_ends_with($host, '.')) {
            $host = substr($host, 0, -1);
        }
        if (!str_starts_with($name, '*.')) {
            return $name === $host;
        }
        $dot = strpos($host, '.');
        return $dot !== false && $dot > 0 && substr($host, $dot + 1) === substr($name, 2);
    }

    /** Read one definite-length DER TLV, never outside the enclosing value.
     * @return array{int, string}
     */
    private static function read(string $der, int &$offset, ?int $expected = null): array
    {
        $end = strlen($der);
        if ($end - $offset < 2) {
            throw new \UnexpectedValueException('Truncated certificate field.');
        }
        $tag = ord($der[$offset++]);
        if (($tag & 0x1f) === 0x1f || ($expected !== null && $tag !== $expected)) {
            throw new \UnexpectedValueException('Unexpected certificate field.');
        }
        $length = ord($der[$offset++]);
        if ($length >= 128) {
            $bytes = $length & 0x7f;
            // A certificate is bounded to 1 MiB; no valid field can use
            // more than three length octets or an indefinite length.
            if ($bytes === 0 || $bytes > 3 || $bytes > $end - $offset || $der[$offset] === "\0") {
                throw new \UnexpectedValueException('Invalid certificate length.');
            }
            $length = 0;
            for ($i = 0; $i < $bytes; ++$i) {
                $length = ($length << 8) | ord($der[$offset++]);
            }
            if ($length < 128) {
                throw new \UnexpectedValueException('Noncanonical certificate length.');
            }
        }
        if ($length > $end - $offset) {
            throw new \UnexpectedValueException('Truncated certificate value.');
        }
        $value = substr($der, $offset, $length);
        $offset += $length;
        return [$tag, $value];
    }

    private static function end(string $der, int $offset): void
    {
        if ($offset !== strlen($der)) {
            throw new \UnexpectedValueException('Unexpected certificate trailing data.');
        }
    }
}
