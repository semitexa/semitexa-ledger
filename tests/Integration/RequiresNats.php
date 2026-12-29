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
}
