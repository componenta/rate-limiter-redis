<?php

declare(strict_types=1);

use Componenta\RateLimiter\Redis\Internal\TlsCertificateIdentity;

/** A structural fixture only: never used as a trusted or signed certificate. */
function tlsDerField(int $tag, string $value): string
{
    $length = strlen($value);
    if ($length < 128) {
        return chr($tag) . chr($length) . $value;
    }
    $encoded = ltrim(pack('N', $length), "\0");
    return chr($tag) . chr(0x80 | strlen($encoded)) . $encoded . $value;
}

function tlsDerExtension(string $oid, string $value, ?string $critical = null): string
{
    return tlsDerField(0x30, tlsDerField(0x06,$oid)
        . ($critical === null ? '' : tlsDerField(0x01,$critical))
        . tlsDerField(0x04,$value));
}

function tlsDerCertificate(?string $extensions, bool $uniqueIds = false): string
{
    $tbs = tlsDerField(0xa0,tlsDerField(0x02,"\x02"))
        . tlsDerField(0x02,"\x01")
        . str_repeat(tlsDerField(0x30,''),5);
    if ($uniqueIds) {
        $tbs .= tlsDerField(0x81,"\0\x01") . tlsDerField(0x82,"\0\x02");
    }
    if ($extensions !== null) {
        $tbs .= tlsDerField(0xa3,tlsDerField(0x30,$extensions));
    }
    return tlsDerField(0x30,tlsDerField(0x30,$tbs) . tlsDerField(0x30,'') . tlsDerField(0x03,"\0"));
}

function tlsDerSan(string $names, ?string $critical = null): string
{
    return tlsDerExtension("\x55\x1d\x11",tlsDerField(0x30,$names),$critical);
}

test('typed certificate SAN identity distinguishes DNS names, raw IP addresses and other GeneralName entries', function (): void {
    $names = tlsDerField(0x82,'Redis.Example')
        . tlsDerField(0x82,'*.cache.example')
        . tlsDerField(0x87,inet_pton('127.0.0.1'))
        . tlsDerField(0x87,inet_pton('2001:db8::1'))
        . tlsDerField(0x86,'https://example.invalid/, IP Address:127.0.0.2, DNS:wrong.example')
        . tlsDerField(0x82,'127.0.0.2')
        . tlsDerField(0x82,"redis.invalid\0")
        . tlsDerField(0x82,'r*.partial.example')
        . tlsDerField(0x82,'*.*.double.example');
    $der = tlsDerCertificate(tlsDerExtension("\x55\x1d\x0e",str_repeat('x',200)) . tlsDerSan($names,"\xff"),true);
    foreach (['redis.example','REDIS.EXAMPLE.','node.cache.example','127.0.0.1','2001:0db8:0:0:0:0:0:1'] as $host) {
        expect(TlsCertificateIdentity::matchesDer($der,$host))->toBeTrue();
    }
    foreach (['cache.example','two.node.cache.example','wrong.example','127.0.0.2','::ffff:127.0.0.1','2001:db8::2',
        'redis.invalid','redis.partial.example','a.b.double.example',''] as $host) {
        expect(TlsCertificateIdentity::matchesDer($der,$host))->toBeFalse();
    }
    expect(TlsCertificateIdentity::matchesDer(tlsDerCertificate(tlsDerSan(tlsDerField(0x82,'redis.example.'))),'redis.example'))->toBeTrue();
    expect(TlsCertificateIdentity::matchesDer(tlsDerCertificate(tlsDerSan(tlsDerField(0x82,'*.cache.example'))),'.cache.example'))->toBeFalse();
});

test('missing duplicated truncated or noncanonical certificate SAN data fails closed', function (): void {
    $san = tlsDerSan(tlsDerField(0x87,inet_pton('127.0.0.1')));
    $valid = tlsDerCertificate($san);
    expect(TlsCertificateIdentity::matchesDer($valid,'127.0.0.1'))->toBeTrue();
    $invalid = [
        tlsDerCertificate(null),
        tlsDerCertificate(tlsDerExtension("\x55\x1d\x0e",'not SAN')),
        tlsDerCertificate($san . $san),
        tlsDerCertificate(tlsDerSan(tlsDerField(0x87,"\x7f\x00\x00"))),
        tlsDerCertificate(tlsDerSan(tlsDerField(0x87,inet_pton('127.0.0.1')) . tlsDerField(0x87,'bad'))),
        tlsDerCertificate(tlsDerSan('',"\x01")),
        tlsDerCertificate(tlsDerExtension("\x55\x1d\x11",tlsDerField(0x30,'') . "\0")),
        tlsDerCertificate(tlsDerExtension("\x55\x1d\x11",tlsDerField(0x04,'wrong tag'))),
        tlsDerCertificate(tlsDerSan('')),
        $valid . "\0",
        "\x30\x80",
        "\x30\x84\x00\x00\x00\x01\x00",
        "\x30\x82\x00\x80" . str_repeat('x',128),
        "\x30\x81\x01\x00",
        "\x30\x83\x01",
        "\x3f\x00",
        str_repeat('x',1048577),
    ];
    foreach ($invalid as $der) {
        expect(TlsCertificateIdentity::matchesDer($der,'127.0.0.1'))->toBeFalse();
    }
    for ($i=0;$i<strlen($valid);++$i) {
        expect(TlsCertificateIdentity::matchesDer(substr($valid,0,$i),'127.0.0.1'))->toBeFalse();
    }
});


test('legacy numeric addresses and invalid DNS identifiers never match a DNS SAN', function (string $host): void {
    $der = tlsDerCertificate(tlsDerSan(tlsDerField(0x82, $host)));
    expect(TlsCertificateIdentity::matchesDer($der,$host))->toBeFalse();
})->with([
    '127.1','127.000.0.1','2130706433','0x7f000001','017700000001',
    '127.0.0.1.','127.0.0.1','redis..example','-redis.example','redis-.example',
    "127.0.0.1\0junk", "redis\0.example",
    str_repeat('a',64) . '.example',
]);

test('unambiguous DNS labels containing digits and a trailing root dot still match', function (): void {
    $der = tlsDerCertificate(tlsDerSan(
        tlsDerField(0x82,'123.example') . tlsDerField(0x82,'*.cache.example.')
        . tlsDerField(0x82,'redis-2.example')
    ));
    foreach (['123.example','REDIS-2.EXAMPLE.','42.cache.example','node.cache.example.'] as $name) {
        expect(TlsCertificateIdentity::matchesDer($der,$name))->toBeTrue();
    }
});
