<?php

declare(strict_types=1);

namespace Semitexa\Ledger\Tests\Integration;

use Semitexa\Ledger\Application\Service\Nats\NatsClient;
use Semitexa\Ledger\Domain\Model\ClusterConfig;

/**
 * Which NATS server the tests of this process run against. Looked for once: where no name `nats` is known, a resolver
 * takes five seconds to say so, whatever the timeout of the connection is, and each of 51 tests waited for that.
 *
 * A class of its own: what a trait keeps, each class that uses it keeps apart.
 */
final class NatsProbe
{
    private static ?self $found = null;

    /** @param list<string> $tried */
    private function __construct(
        public readonly ?string $url,
        public readonly array $tried,
    ) {}

    /** A server that goes away after this fails the tests that need it: it was there. */
    public static function result(): self
    {
        return self::$found ??= self::look();
    }

    private static function look(): self
    {
        // First reachable wins. The dev .env points NATS_URL at 127.0.0.1 for
        // the host, while inside the compose network the server is `nats`.
        $candidates = array_values(array_unique(array_filter([
            (string) getenv('LEDGER_TEST_NATS_URL'),
            (string) getenv('NATS_PRIMARY_URL'),
            'nats://nats:4222',
            (string) getenv('NATS_URL'),
        ])));
        foreach ($candidates as $candidate) {
            // Reachable AND running JetStream: a plain NATS server accepts the
            // connection and then fails every stream call in the test body.
            $parts = parse_url($candidate);
            $socket = @fsockopen($parts['host'] ?? 'localhost', $parts['port'] ?? 4222, $errno, $errstr, 1.0);
            if ($socket === false) {
                continue;
            }
            fclose($socket);
            if (self::hasJetStream($candidate)) {
                return new self($candidate, $candidates);
            }
        }

        return new self(null, $candidates);
    }

    private static function hasJetStream(string $url): bool
    {
        try {
            return (new NatsClient(new ClusterConfig(id: 'probe', url: $url)))->hasJetStream();
        } catch (\Throwable) {
            return false;
        }
    }
}
