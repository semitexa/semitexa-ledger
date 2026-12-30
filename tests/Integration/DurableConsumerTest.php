<?php

declare(strict_types=1);

namespace Semitexa\Ledger\Tests\Integration;

use PHPUnit\Framework\Attributes\Test;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;
use Semitexa\Ledger\Application\Service\Nats\NatsClient;
use Semitexa\Ledger\Application\Service\Nats\PulledMessage;
use Semitexa\Ledger\Domain\Model\ClusterConfig;

/** A replayer that starts anew reads from the sequence it had reached. */
final class DurableConsumerTest extends TestCase
{
    use RequiresNats;


    /** @param list<string> $read */
    #[Test]
    #[TestWith([0, ['one', 'two', 'three']])]
    #[TestWith([2, ['two', 'three']])]
    public function it_begins_at_the_sequence_it_is_told(int $from, array $read): void
    {
        $client = new NatsClient(new ClusterConfig(id: 'reader', url: self::reachableNatsUrl()));
        $client->deleteStream(self::ofThisRun('TEST_DURABLE_CONSUMER'));
        try {
            $client->ensureStream(self::ofThisRun('TEST_DURABLE_CONSUMER'), ['subjects' => [self::ofThisRun('test.durable-consumer') . '.>'], 'storage' => 'memory']);
            foreach (['one', 'two', 'three'] as $event) {
                $client->jetStreamPublish(self::ofThisRun('test.durable-consumer') . '.event', $event);
            }
            $client->ensurePullConsumer(self::ofThisRun('TEST_DURABLE_CONSUMER'), 'reader', self::ofThisRun('test.durable-consumer') . '.>', $from);

            self::assertSame($read, array_map(static fn (PulledMessage $message): string => $message->body, $client->pullMessages(self::ofThisRun('TEST_DURABLE_CONSUMER'), 'reader', 3)));
        } finally {
            $client->deleteStream(self::ofThisRun('TEST_DURABLE_CONSUMER'));
        }
    }
}
