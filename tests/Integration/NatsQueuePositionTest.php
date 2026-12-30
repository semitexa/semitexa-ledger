<?php

declare(strict_types=1);

namespace Semitexa\Ledger\Tests\Integration;

use PHPUnit\Framework\Attributes\Test;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;
use Semitexa\Core\Log\LoggerInterface;
use Semitexa\Core\Log\StaticLoggerBridge;
use Semitexa\Ledger\Application\Service\Nats\ClusterRegistry;
use Semitexa\Ledger\Application\Service\Nats\NatsClient;
use Semitexa\Ledger\Application\Service\Queue\NatsTransport;
use Semitexa\Ledger\Domain\Model\ClusterConfig;

/**
 * tk-queue-replays-kept-jobs-when-only-its-consumer-is-lost: the stream keeps every job for two weeks, and only the
 * consumer knew which of them were done. Deleted by hand, it was made again from the first job on.
 */
final class NatsQueuePositionTest extends TestCase
{
    use RequiresNats;

    private const STREAM = 'TEST_QUEUE_POSITION';
    private const PREFIX = 'test.position.';

    private NatsClient $nats;

    /** @var list<string> */
    private array $done = [];

    /** @var list<array{string, int, int}> the level, after which job the queue goes on, and how many are left */
    private array $told = [];

    private ?LoggerInterface $loggerBefore = null;

    protected function setUp(): void
    {
        $this->nats = new NatsClient($this->primary());
        $this->nats->deleteStream(self::STREAM);
        $logger = (new \ReflectionProperty(StaticLoggerBridge::class, 'logger'))->getValue();
        $this->loggerBefore = $logger instanceof LoggerInterface ? $logger : null;
        $log = $this->createStub(LoggerInterface::class);
        foreach (['info', 'warning'] as $level) {
            $log->method($level)->willReturnCallback(function (string $message, array $context) use ($level): void {
                if (is_int($context['after'] ?? null) && is_int($context['jobs'] ?? null)) {
                    $this->told[] = [$level, $context['after'], $context['jobs']];
                }
            });
        }
        StaticLoggerBridge::set($log);
    }

    protected function tearDown(): void
    {
        $this->loggerBefore === null ? StaticLoggerBridge::reset() : StaticLoggerBridge::set($this->loggerBefore);
        $this->nats->deleteStream(self::STREAM);
    }

    #[Test]
    #[TestWith([false])] // another worker, started later
    #[TestWith([true])] // the worker that was reading
    public function a_queue_goes_on_after_the_last_job_it_finished(bool $same): void
    {
        $worker = $this->queue();
        $this->publish('mail', 'one', 'two', 'three');
        $this->batch($worker);
        $this->batch($worker);
        $this->publish('mail', 'four');
        $this->loseConsumerOf('mail');

        $next = $same ? $worker : $this->queue();
        $took = [$this->batch($next), $this->batch($next)];

        self::assertSame(1, array_sum($took), 'the worker that was reading learns of the loss in a batch of its own');
        self::assertSame(['one', 'two', 'three', 'four'], $this->done);
        self::assertSame([['warning', 3, 1]], array_slice($this->told, 1), 'one job after the third');
    }

    /** The consumer that was made in the middle of the stream is met by workers that did not make it, and may be lost again. */
    #[Test]
    public function the_consumer_made_again_serves_every_worker_and_its_loss_costs_no_more(): void
    {
        $this->work('mail', 'one', 'two');
        $this->loseConsumerOf('mail');
        $this->work('mail', 'three');
        $this->work('mail', 'four');
        $this->loseConsumerOf('mail');
        $this->work('mail', 'five');

        self::assertSame(['one', 'two', 'three', 'four', 'five'], $this->done);
    }

    /** A job that waits for its next try is not finished, and holds the place: what was done after it runs again. */
    #[Test]
    public function a_job_that_is_not_finished_is_not_passed_over(): void
    {
        $this->publish('mail', 'one', 'fails', 'three');
        $worker = $this->queue();
        $worker->consume('mail', function (string $job) use ($worker): void {
            $this->done[] = $job;
            if ($job === 'fails') {
                throw new \RuntimeException('not now');
            }
            if ($job === 'three') {
                $worker->stop();
            }
        });
        $this->loseConsumerOf('mail');
        $this->batch($this->queue());

        self::assertSame(['one', 'fails', 'three', 'fails', 'three'], $this->done);
        self::assertSame([['warning', 1, 2]], array_slice($this->told, 1), 'the log names both');
    }

    /** Noted every ten seconds, and not for each job. */
    #[Test]
    public function what_was_finished_since_the_last_note_runs_again_and_a_worker_that_stops_notes_the_rest(): void
    {
        $worker = $this->queue();
        $this->publish('mail', 'one');
        $this->batch($worker);
        $this->batch($worker);
        $this->publish('mail', 'two');
        $this->batch($worker);
        $this->batch($worker);
        self::assertSame(['1'], $this->notes('mail'));
        $this->loseConsumerOf('mail');
        $this->work('mail');
        $this->loseConsumerOf('mail');
        $this->batch($this->queue());

        self::assertSame(['one', 'two', 'two'], $this->done);
    }

    /** One left over from before positions were kept, or the first worker of a queue that has had jobs already: nobody can tell. */
    #[Test]
    public function without_a_note_every_kept_job_runs_and_the_log_says_so(): void
    {
        $this->publish('mail', 'one', 'two');
        $this->batch($this->queue());
        $this->batch($this->queue(), 'empty');

        self::assertSame(['one', 'two'], $this->done);
        self::assertSame([['info', 0, 2]], $this->told, 'and nothing of a queue that has none');
    }

    /** A note is stored after the job it names: one that names a later job is of a stream that is gone. */
    #[Test]
    #[TestWith(['2'])] // its own place
    #[TestWith(['900'])] // a stream made again meanwhile
    #[TestWith(['-1'])]
    #[TestWith([''])]
    public function a_note_that_cannot_be_true_is_not_believed(string $note): void
    {
        $this->publish('mail', 'one');
        $this->publish('mail.position', $note);
        $this->batch($this->queue());

        self::assertSame(['one'], $this->done);
    }

    /** "Mail" and "mail" map to one consumer name, and each has its own place. */
    #[Test]
    public function queues_that_change_places_after_a_loss_run_nothing_twice(): void
    {
        $this->work('Mail', 'Mail 1');
        $this->work('mail', 'mail 1');
        $this->lose(NatsTransport::consumerName('mail'), NatsTransport::ownConsumerName('mail'));
        $this->work('mail', 'mail 2');
        $this->work('Mail', 'Mail 2');

        self::assertSame(['Mail 1', 'mail 1', 'mail 2', 'Mail 2'], $this->done);
        self::assertSame(self::PREFIX . 'mail', $this->nats->consumerState(self::STREAM, NatsTransport::consumerName('Mail'))['filterSubject'] ?? null, 'they did change places');
    }

    private function publish(string $queue, string ...$jobs): void
    {
        foreach ($jobs as $job) {
            $this->queue()->publish($queue, $job);
        }
    }

    /** A worker of its own that takes these jobs, or the next one there is, and stops: in an ordinary stop it notes how far it came. */
    private function work(string $queue, string ...$jobs): void
    {
        $this->publish($queue, ...$jobs);
        $worker = $this->queue();
        $last = count($this->done) + max(1, count($jobs));
        $worker->consume($queue, function (string $job) use ($worker, $last): void {
            $this->done[] = $job;
            if (count($this->done) >= $last) {
                $worker->stop();
            }
        });
    }

    private function loseConsumerOf(string $queue): void
    {
        $this->lose(NatsTransport::consumerName($queue));
    }

    private function lose(string ...$consumers): void
    {
        foreach ($consumers as $consumer) {
            // A client of its own: the library remembers which consumers there were.
            (new NatsClient($this->primary()))->deleteConsumer(self::STREAM, $consumer);
            self::assertNull($this->nats->consumerState(self::STREAM, $consumer));
        }
    }

    /** @return list<string> */
    private function notes(string $queue): array
    {
        $notes = [];
        for ($seq = 1; ($note = $this->nats->streamMessage(self::STREAM, $seq, self::PREFIX . $queue . '.position')) !== null; $seq = $note['seq'] + 1) {
            $notes[] = $note['data'];
        }

        return $notes;
    }

    private function batch(NatsTransport $worker, string $queue = 'mail'): int
    {
        return $worker->consumeBatch($queue, function (string $job): void {
            $this->done[] = $job;
        });
    }

    private function queue(): NatsTransport
    {
        $clusters = new ClusterRegistry();
        $clusters->add($this->primary());

        return new NatsTransport($clusters, retryDelaySeconds: 0.0, stream: self::STREAM, subjectPrefix: self::PREFIX);
    }

    private function primary(): ClusterConfig
    {
        return new ClusterConfig(id: 'primary', url: self::reachableNatsUrl());
    }
}
