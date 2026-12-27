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

    private const STREAM = 'TEST_DURABLE_CONSUMER';

    /** @param list<string> $read */
    #[Test]
    #[TestWith([0, ['one', 'two', 'three']])]
    #[TestWith([2, ['two', 'three']])]
    public function it_begins_at_the_sequence_it_is_told(int $from, array $read): void
    {
        $client = new NatsClient(new ClusterConfig(id: 'reader', url: self::reachableNatsUrl()));
        $client->deleteStream(self::STREAM);
        try {
            $client->ensureStream(self::STREAM, ['subjects' => ['test.durable-consumer.>'], 'storage' => 'memory']);
            foreach (['one', 'two', 'three'] as $event) {
                $client->jetStreamPublish('test.durable-consumer.event', $event);
            }
            $client->ensurePullConsumer(self::STREAM, 'reader', 'test.durable-consumer.>', $from);

            self::assertSame($read, array_map(static fn (PulledMessage $message): string => $message->body, $client->pullMessages(self::STREAM, 'reader', 3)));
        } finally {
            $client->deleteStream(self::STREAM);
        }
    }
}
