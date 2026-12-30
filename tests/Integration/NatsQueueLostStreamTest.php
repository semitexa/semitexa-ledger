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

    /** Of this run alone: two at once on one server took each other's stream away. */
    private static string $stream;
    private static string $prefix;

    private NatsClient $nats;

    /** @var list<string> */
    private array $done = [];

    /** @var list<string> the queue and the warning */
    private array $warned = [];

    /** @var list<array{string, mixed, mixed}> the message, the subject and the number in the stream */
    private array $errors = [];

    private ?LoggerInterface $loggerBefore = null;

    public static function setUpBeforeClass(): void
    {
        $run = bin2hex(random_bytes(4));
        self::$stream = 'TEST_LOST_STREAM_' . strtoupper($run);
        self::$prefix = "test.lost-stream-{$run}.";
    }

    protected function setUp(): void
    {
        $this->nats = new NatsClient($this->primary());
        $this->nats->deleteStream(self::$stream);
        $logger = (new \ReflectionProperty(StaticLoggerBridge::class, 'logger'))->getValue();
        $this->loggerBefore = $logger instanceof LoggerInterface ? $logger : null;
        $log = $this->createStub(LoggerInterface::class);
        $log->method('warning')->willReturnCallback(function (string $message, array $context): void {
            $this->warned[] = json_encode([$context['queue'] ?? null, $message, $context['error'] ?? $context['subject'] ?? null], JSON_THROW_ON_ERROR | JSON_UNESCAPED_SLASHES);
        });
        $log->method('error')->willReturnCallback(function (string $message, array $context): void {
            $this->errors[] = [$message, $context['subject'] ?? null, $context['stream_sequence'] ?? null];
        });
        StaticLoggerBridge::set($log);
    }

    protected function tearDown(): void
    {
        $this->loggerBefore === null ? StaticLoggerBridge::reset() : StaticLoggerBridge::set($this->loggerBefore);
        $this->nats->deleteStream(self::$stream);
    }

    #[Test]
    public function the_next_job_makes_the_lost_stream_and_the_worker_reads_it(): void
    {
        [$web, $worker] = [$this->queue(), $this->queue()];
        $web->publish('mail', 'before');
        $took = [$this->batch($worker)];

        $this->nats->deleteStream(self::$stream);
        $web->publish('mail', 'after');
        $took[] = $this->batch($worker);
        $took[] = $this->batch($worker);

        self::assertSame([1, 0, 1], $took, 'the second finds its consumer gone, the third has one again');
        self::assertSame(['mail: before', 'mail: after'], $this->done);
        $this->assertSaidOnce('mail');
    }

    #[Test]
    public function a_worker_that_finds_no_stream_makes_it_for_the_next_job(): void
    {
        [$web, $worker] = [$this->queue(), $this->queue()];
        $web->publish('mail', 'before');
        $took = [$this->batch($worker)];

        $this->nats->deleteStream(self::$stream);
        $took[] = $this->batch($worker);
        $took[] = $this->batch($worker);
        $began = microtime(true);
        $web->publish('mail', 'after');
        $waited = microtime(true) - $began;
        $took[] = $this->batch($worker);

        self::assertSame([1, 0, 0, 1], $took);
        self::assertSame(['mail: before', 'mail: after'], $this->done);
        self::assertLessThan(2.0, $waited, 'the stream was there again: nobody had to find out that it is not');
        $this->assertSaidOnce('mail');
    }

    /** "Mail" and "mail" map to one consumer name: after the loss it goes to whichever worker asks first. */
    #[Test]
    public function a_worker_whose_consumer_another_queue_made_again_does_not_run_that_queues_jobs(): void
    {
        [$capital, $small] = [$this->queue(), $this->queue()];
        $capital->publish('Mail', 'Mail 1');
        $capital->publish('mail', 'mail 1');
        $took = [$this->batch($capital, 'Mail'), $this->batch($small, 'mail')];

        $this->nats->deleteStream(self::$stream);
        $took[] = $this->batch($small, 'mail');
        $took[] = $this->batch($small, 'mail');
        $capital->publish('Mail', 'Mail 2');
        $capital->publish('mail', 'mail 2');
        $took[] = $this->batch($capital, 'Mail');
        self::assertSame(['Mail: Mail 1', 'mail: mail 1'], $this->done, 'it got the job of the other queue and gave it back');
        $took[] = $this->batch($capital, 'Mail');
        $took[] = $this->batch($small, 'mail');

        self::assertSame([1, 1, 0, 0, 0, 1, 1], $took);
        self::assertSame(['Mail: Mail 1', 'mail: mail 1', 'Mail: Mail 2', 'mail: mail 2'], $this->done);
        self::assertCount(2, $this->warned);
        self::assertStringContainsString('its consumer is another queue', $this->warned[1]);
        self::assertStringContainsString(self::$prefix . 'mail', $this->warned[1]);
    }

    /** The other queue's worker tells of it as of any job that ends: the stream still holds it under that number. */
    #[Test]
    public function a_job_that_ends_with_another_queues_worker_is_named_in_the_log(): void
    {
        [$capital, $small] = [$this->queue(), $this->queue()];
        $capital->publish('Mail', 'Mail 1');
        $this->batch($capital, 'Mail');
        $this->nats->deleteStream(self::$stream);
        $this->batch($small, 'mail');
        $capital->publish('mail', 'fails four times');
        $deliveries = 0;
        for ($i = 0; $i < 4; $i++) {
            $deliveries += $small->consumeBatch('mail', static function (): void {
                throw new \RuntimeException('not now');
            });
        }

        $took = [$this->batch($capital, 'Mail'), $this->batch($small, 'mail')];

        self::assertSame(4, $deliveries);
        self::assertSame([0, 0], $took);
        self::assertSame(['Mail: Mail 1'], $this->done);
        self::assertSame(['NATS queue job dropped after 5 attempts, the last one given to another queue\'s worker', self::$prefix . 'mail', 1], $this->errors[4] ?? null, 'after its four failures');
    }

    /** Review, ledger#35: the mark named a letter by its number, and in the new stream that number is another letter's. */
    #[Test]
    public function what_is_said_of_a_dead_letter_makes_no_stream(): void
    {
        $web = $this->queue();
        $web->publish('mail.failed', 'a letter');
        $this->nats->deleteStream(self::$stream);

        $kept = true;
        try {
            (new \ReflectionMethod($web, 'markHandled'))->invoke($web, 'mail', 1);
        } catch (\Throwable) {
            $kept = false;
        }

        self::assertFalse($kept, 'there is no stream to keep it');
        $web->publish('mail.failed', 'another letter');
        self::assertCount(1, $web->deadLetters('mail'));
    }

    private function assertSaidOnce(string $queue): void
    {
        self::assertCount(1, $this->warned);
        self::assertStringStartsWith('["' . $queue . '","NATS queue: what it reads from is gone and is made again"', $this->warned[0]);
        self::assertStringContainsString(self::$stream, $this->warned[0]);
    }

    private function batch(NatsTransport $worker, string $queue = 'mail'): int
    {
        return $worker->consumeBatch($queue, function (string $job) use ($queue): void {
            $this->done[] = "{$queue}: {$job}";
        });
    }

    private function queue(): NatsTransport
    {
        $clusters = new ClusterRegistry();
        $clusters->add($this->primary());

        return new NatsTransport($clusters, retryDelaySeconds: 0.0, stream: self::$stream, subjectPrefix: self::$prefix);
    }

    private function primary(): ClusterConfig
    {
        return new ClusterConfig(id: 'primary', url: self::reachableNatsUrl());
    }
}
