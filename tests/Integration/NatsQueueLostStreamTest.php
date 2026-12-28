<?php

declare(strict_types=1);

namespace Semitexa\Ledger\Tests\Integration;

use PHPUnit\Framework\Attributes\Test;
use PHPUnit\Framework\TestCase;
use Semitexa\Core\Log\LoggerInterface;
use Semitexa\Core\Log\StaticLoggerBridge;
use Semitexa\Ledger\Application\Service\Nats\ClusterRegistry;
use Semitexa\Ledger\Application\Service\Nats\NatsClient;
use Semitexa\Ledger\Application\Service\Queue\NatsTransport;
use Semitexa\Ledger\Domain\Model\ClusterConfig;

/** NATS keeps a stream where its container keeps its data: made anew without a volume, it has none of them. */
final class NatsQueueLostStreamTest extends TestCase
{
    use RequiresNats;

    private const STREAM = 'TEST_LOST_STREAM';

    private NatsClient $nats;

    /** @var list<string> */
    private array $done = [];

    protected function setUp(): void
    {
        $this->nats = new NatsClient($this->primary());
        $this->nats->deleteStream(self::STREAM);
        $log = $this->createMock(LoggerInterface::class);
        $log->expects(self::once())->method('warning')->with(
            self::stringContains('is gone and is made again'),
            self::callback(static fn (array $context): bool => $context['queue'] === 'mail' && is_string($context['error']) && str_contains($context['error'], self::STREAM)),
        );
        StaticLoggerBridge::set($log);
    }

    protected function tearDown(): void
    {
        StaticLoggerBridge::reset();
        $this->nats->deleteStream(self::STREAM);
    }

    #[Test]
    public function the_next_job_makes_the_lost_stream_and_the_worker_reads_it(): void
    {
        [$web, $worker] = [$this->queue(), $this->queue()];
        $web->publish('mail', 'before');
        $took = [$this->batch($worker)];

        $this->nats->deleteStream(self::STREAM);
        $web->publish('mail', 'after');
        $took[] = $this->batch($worker);
        $took[] = $this->batch($worker);

        self::assertSame([1, 0, 1], $took, 'the second finds its consumer gone, the third has one again');
        self::assertSame(['before', 'after'], $this->done);
    }

    #[Test]
    public function a_worker_that_finds_no_stream_makes_it_for_the_next_job(): void
    {
        [$web, $worker] = [$this->queue(), $this->queue()];
        $web->publish('mail', 'before');
        $took = [$this->batch($worker)];

        $this->nats->deleteStream(self::STREAM);
        $took[] = $this->batch($worker);
        $took[] = $this->batch($worker);
        $began = microtime(true);
        $web->publish('mail', 'after');
        $waited = microtime(true) - $began;
        $took[] = $this->batch($worker);

        self::assertSame([1, 0, 0, 1], $took);
        self::assertSame(['before', 'after'], $this->done);
        self::assertLessThan(2.0, $waited, 'the stream was there again: nobody had to find out that it is not');
    }

    private function batch(NatsTransport $queue): int
    {
        return $queue->consumeBatch('mail', function (string $job): void {
            $this->done[] = $job;
        });
    }

    private function queue(): NatsTransport
    {
        $clusters = new ClusterRegistry();
        $clusters->add($this->primary());

        return new NatsTransport($clusters, stream: self::STREAM, subjectPrefix: 'test.lost-stream.');
    }

    private function primary(): ClusterConfig
    {
        return new ClusterConfig(id: 'primary', url: self::reachableNatsUrl());
    }
}
