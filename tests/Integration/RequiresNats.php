<?php

declare(strict_types=1);

namespace Semitexa\Ledger\Tests\Integration;

/**
 * Finds a NATS server with JetStream to run against, or skips the test.
 */
trait RequiresNats
{
    private static function reachableNatsUrl(): string
    {
        $nats = NatsProbe::result();

        return $nats->url ?? self::markTestSkipped('No reachable NATS with JetStream (tried ' . implode(', ', $nats->tried) . '); set LEDGER_TEST_NATS_URL.');
    }

    /** A stream or a subject of this class in this run alone: two runs at once on one server took each other's away. */
    private static function ofThisRun(string $name): string
    {
        static $run = null;
        $run ??= bin2hex(random_bytes(4));

        return "{$name}-{$run}";
    }
}
