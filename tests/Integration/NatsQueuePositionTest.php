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
use Semitexa\Ledger\Application\Service\Queue\QueueConsumers;
use Semitexa\Ledger\Application\Service\Queue\QueuePosition;
use Semitexa\Ledger\Domain\Model\ClusterConfig;

/**
 * tk-queue-replays-kept-jobs-when-only-its-consumer-is-lost: the stream keeps every job for two weeks, and only the
 * consumer knew which of them were done. Deleted by hand, it was made again from the first job on.
 */
final class NatsQueuePositionTest extends TestCase
{
    use RequiresNats;

    /** Of this run alone: two at once on one server took each other's stream away. */
    private static string $stream;
    private static string $prefix;

    private NatsClient $nats;

    /** @var list<string> */
    private array $done = [];

    /** @var list<array{string, int, int}> the level, after which job the queue goes on, and how many are left */
    private array $told = [];

    /** Warnings of a note that could not be written. */
    private int $notNoted = 0;

    private ?LoggerInterface $loggerBefore = null;

    public static function setUpBeforeClass(): void
    {
        $run = bin2hex(random_bytes(4));
        self::$stream = 'TEST_QUEUE_POSITION_' . strtoupper($run);
        self::$prefix = "test.position-{$run}.";
    }

    protected function setUp(): void
    {
        $this->nats = new NatsClient($this->primary());
        $this->nats->deleteStream(self::$stream);
        $logger = (new \ReflectionProperty(StaticLoggerBridge::class, 'logger'))->getValue();
        $this->loggerBefore = $logger instanceof LoggerInterface ? $logger : null;
        $log = $this->createStub(LoggerInterface::class);
        foreach (['info', 'warning'] as $level) {
            $log->method($level)->willReturnCallback(function (string $message, array $context) use ($level): void {
                if (is_int($context['after'] ?? null) && is_int($context['jobs'] ?? null)) {
                    $this->told[] = [$level, $context['after'], $context['jobs']];
                }
                $this->notNoted += str_contains($message, 'could not be noted') ? 1 : 0;
            });
        }
        StaticLoggerBridge::set($log);
    }

    protected function tearDown(): void
    {
        $this->loggerBefore === null ? StaticLoggerBridge::reset() : StaticLoggerBridge::set($this->loggerBefore);
        $this->nats->deleteStream(self::$stream);
    }

    #[Test]
    #[TestWith([false])] // another worker, started later
    #[TestWith([true])] // the worker that was reading
    public function a_queue_goes_on_after_the_last_job_it_finished(bool $same): void
    {
        $this->work('mail', 'one', 'two');
        $worker = $this->queue();
        $this->publish('mail', 'three');
        $this->batch($worker);
        $this->batch($worker);
        $this->publish('mail', 'four');
        $this->loseConsumerOf('mail');

        $next = $same ? $worker : $this->queue();
        $took = [$this->batch($next), $this->batch($next)];

        self::assertSame(1, array_sum($took), 'the worker that was reading learns of the loss in a batch of its own');
        self::assertSame(['one', 'two', 'three', 'four'], $this->done);
        self::assertCount(2, $this->told);
        [$level, $after, $left] = $this->told[1];
        self::assertSame(['warning', 'three', 1], [$level, $this->nats->streamMessage(self::$stream, $after)['data'] ?? null, $left]);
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

    /** One note covers the jobs before the one that failed, and not that one because a later one is done. */
    #[Test]
    public function what_failed_after_finished_jobs_is_not_passed_over(): void
    {
        $this->publish('mail', 'one', 'two', 'fails', 'four');
        $worker = $this->queue();
        $worker->consume('mail', function (string $job) use ($worker): void {
            $this->done[] = $job;
            if ($job === 'four') {
                $worker->stop();
            }
            if ($job === 'fails') {
                throw new \RuntimeException('not now');
            }
        });
        self::assertSame(2, array_slice($this->notes('mail'), -1)[0] ?? null);
        $this->loseConsumerOf('mail');
        $this->batch($this->queue());

        self::assertSame(['one', 'two', 'fails', 'four', 'fails', 'four'], $this->done);
    }

    /** A note is not worth a job that runs twice: where it cannot be written, the jobs of the batch are finished all the same. */
    #[Test]
    public function a_note_that_fails_takes_no_ack_with_it(): void
    {
        $this->publish('mail', 'one', 'two', 'three');
        $worker = $this->queue();
        $consumers = (new \ReflectionProperty($worker, 'consumers'))->getValue($worker);
        (new \ReflectionProperty($consumers, 'notes'))->setValue($consumers, new NatsClient(new ClusterConfig(id: 'away', url: 'nats://127.0.0.1:1')));
        $this->batch($worker);

        self::assertSame(1, $this->notNoted, 'it did try');
        self::assertSame([], $this->notes('mail'));
        $floor = fn (): ?int => $this->nats->consumerState(self::$stream, NatsTransport::consumerName('mail'))['ackFloor'] ?? null;
        for ($until = hrtime(true) + 3e9; $floor() !== 3 && hrtime(true) < $until;) {
            usleep(20_000); // an ack is a message like any other
        }
        self::assertSame(3, $floor());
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
        self::assertSame([1], $this->notes('mail'));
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

    /** Ten long jobs may come in one batch: the worker that is killed at the last of them has noted the others. */
    #[Test]
    public function it_is_noted_between_the_jobs_of_a_batch(): void
    {
        $this->publish('mail', 'one', 'two', 'three');
        $noted = [];
        $took = $this->queue()->consumeBatch('mail', function (string $job) use (&$noted): void {
            if ($job === 'two') {
                usleep(1_100_000); // the first ack may not have been counted yet: it asks again after a second
            }
            $noted[$job] = $this->notes('mail') !== [];
        });

        self::assertSame(3, $took);
        self::assertTrue($noted['three']);
    }

    /** What a note says is so of the stream it was written of, and of no other. */
    #[Test]
    #[TestWith(['{"after":1,"stream":"2026-12-29T10:00:00.123456789Z"}'])] // one that was made again meanwhile
    #[TestWith(['{"after":1}'])]
    #[TestWith(['{"after":0,"stream":"%s"}'])]
    #[TestWith(['{"after":900,"stream":"%s"}'])]
    #[TestWith(['{"after":3,"stream":"%s"}'])] // its own place, with a job after it
    #[TestWith(['{"after":9223372036854775807,"stream":"%s"}'])]
    #[TestWith(['1'])]
    #[TestWith([''])]
    public function a_note_that_cannot_be_true_is_not_believed(string $note): void
    {
        $this->publish('mail', 'one', 'two');
        $this->nats->jetStreamPublish(self::$prefix . '$position.mail', sprintf($note, (new QueuePosition(self::$stream, self::$prefix))->madeAt($this->nats)));
        $this->publish('mail', 'three');
        $this->batch($this->queue());

        self::assertSame(['one', 'two', 'three'], $this->done);
    }

    /** The place is read and the consumer made in two requests: of a stream made again in between not one job is passed over. */
    #[Test]
    public function a_consumer_made_with_the_place_of_the_stream_before_gets_every_job(): void
    {
        $this->work('mail', 'one', 'two');
        $known = (new QueuePosition(self::$stream, self::$prefix))->known($this->nats, 'mail');
        self::assertSame(2, $known['after'] ?? null);

        $this->nats->deleteStream(self::$stream);
        $this->publish('mail', 'new one', 'new two', 'new three');
        self::assertTrue($this->nats->createPullConsumerIfAbsent(self::$stream, NatsTransport::consumerName('mail'), self::$prefix . 'mail', 30.0, 5, startSequence: $known['after'] + 1, description: QueuePosition::inscription($known, 'a worker that ended there')));
        $this->batch($this->queue());

        self::assertSame(['one', 'two', 'new one', 'new two', 'new three'], $this->done);
    }

    /** The same, met by a worker on its way to make the consumer: it asked for it, there was none, and now there is that one. */
    #[Test]
    public function a_worker_that_finds_such_a_consumer_as_it_makes_its_own_makes_another(): void
    {
        $this->work('mail', 'one', 'two');
        $known = (new QueuePosition(self::$stream, self::$prefix))->known($this->nats, 'mail');
        $this->nats->deleteStream(self::$stream);
        $this->publish('mail', 'new one');
        $consumer = NatsTransport::consumerName('mail');
        self::assertTrue($this->nats->createPullConsumerIfAbsent(self::$stream, $consumer, self::$prefix . 'mail', 30.0, 5, startSequence: ($known['after'] ?? 0) + 1, description: QueuePosition::inscription($known, 'a worker that ended there')));

        self::assertTrue((new \ReflectionMethod(QueueConsumers::class, 'make'))->invoke(new QueueConsumers(new ClusterRegistry(), self::$stream, self::$prefix, 30.0, 5), $this->nats, 'mail', $consumer, self::$prefix . 'mail'));

        self::assertSame(0, $this->nats->consumerSetting(self::$stream, $consumer, 'opt_start_seq'), 'none: from the first job of this stream');
        $this->batch($this->queue());
        self::assertSame(['one', 'two', 'new one'], $this->done, 'and it brings the job that was there before it');
    }

    /**
     * By its number and not by its time: NATS finds a time among its messages by the server's clock, and where that one
     * was set back between two jobs, it found a later message and passed the jobs before it over.
     */
    #[Test]
    public function a_consumer_made_again_starts_at_the_number_after_the_last_finished_job(): void
    {
        $this->work('mail', 'one', 'two', 'three');
        $this->loseConsumerOf('mail');
        $this->work('mail', 'four');

        self::assertSame(['one', 'two', 'three', 'four'], $this->done);
        self::assertSame(4, $this->nats->consumerSetting(self::$stream, NatsTransport::consumerName('mail'), 'opt_start_seq'));
    }

    /** Two workers that start together both find none. It is made once, and an operator reads of one loss, not of two. */
    #[Test]
    public function of_two_workers_that_start_together_one_says_that_it_made_the_consumer(): void
    {
        $this->publish('mail', 'one');
        $make = new \ReflectionMethod(QueueConsumers::class, 'make');
        foreach (['first', 'second'] as $worker) {
            $consumers = new QueueConsumers(new ClusterRegistry(), self::$stream, self::$prefix, 30.0, 5);
            self::assertTrue($make->invoke($consumers, $this->nats, 'mail', NatsTransport::consumerName('mail'), self::$prefix . 'mail'), "the {$worker} reads through it");
        }

        self::assertSame([['info', 0, 1]], $this->told);
    }

    /** The stream is made again under it, and its consumer by another worker, so nothing tells this one. */
    #[Test]
    public function a_worker_that_outlives_the_stream_notes_how_far_the_new_one_has_come(): void
    {
        $worker = $this->queue();
        $this->publish('mail', 'one', 'two', 'three');
        $this->batch($worker);
        $this->batch($worker);
        self::assertNotSame([], $this->notes('mail'));

        $this->nats->deleteStream(self::$stream);
        $this->publish('mail', 'new one');
        self::assertTrue($this->nats->createPullConsumerIfAbsent(self::$stream, NatsTransport::consumerName('mail'), self::$prefix . 'mail', 30.0, 5));
        $worker->consume('mail', static fn () => $worker->stop());

        self::assertSame([1], $this->notes('mail'));
    }

    /** The other one took the name while a job of this one ran: how far that one came is not how far this one did. */
    #[Test]
    public function the_place_of_the_queue_that_took_its_consumer_is_not_noted_as_its_own(): void
    {
        $this->publish('Mail', 'Mail 1');
        $worker = $this->queue();
        $worker->consume('Mail', function (string $job) use ($worker): void {
            $this->done[] = $job;
            $this->publish('Mail', 'Mail 2');
            $this->loseConsumerOf('Mail');
            $this->work('mail', 'mail 1');
            $worker->stop();
        });
        self::assertSame([], $this->notes('Mail'));
        $this->batch($this->queue(), 'Mail');

        self::assertSame(['Mail 1', 'mail 1', 'Mail 1', 'Mail 2'], $this->done);
    }

    /** Names with dots are good names, and none of them is where the places are kept. */
    #[Test]
    public function no_queue_reads_the_notes_and_no_job_is_read_as_one(): void
    {
        $this->publish('mail', 'one');
        foreach (['mail.position', 'position.mail'] as $like) {
            $this->publish($like, '{"after":1,"stream":"' . (new QueuePosition(self::$stream, self::$prefix))->madeAt($this->nats) . '"}');
        }
        $this->work('mail');
        foreach (['mail.position', 'position.mail'] as $like) {
            self::assertSame(1, $this->batch($this->queue(), $like), 'its own job, and no note');
        }
        self::assertSame('one', $this->done[0]);

        foreach (['publish', 'consumeBatch'] as $asks) {
            try {
                $this->queue()->{$asks}('$position.mail', $asks === 'publish' ? '1' : static fn () => null);
                self::fail("{$asks} took a name that is kept for the notes");
            } catch (\InvalidArgumentException $e) {
                self::assertStringContainsString('$position.', $e->getMessage());
            }
        }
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
        self::assertSame(self::$prefix . 'mail', $this->nats->consumerState(self::$stream, NatsTransport::consumerName('Mail'))['filterSubject'] ?? null, 'they did change places');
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
            (new NatsClient($this->primary()))->deleteConsumer(self::$stream, $consumer);
            self::assertNull($this->nats->consumerState(self::$stream, $consumer));
        }
    }

    /** @return list<mixed> after which jobs */
    private function notes(string $queue): array
    {
        $notes = [];
        for ($seq = 1; ($note = $this->nats->streamMessage(self::$stream, $seq, self::$prefix . '$position.' . $queue)) !== null; $seq = $note['seq'] + 1) {
            $said = json_decode($note['data'], true);
            $notes[] = is_array($said) ? $said['after'] ?? null : null;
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

        return new NatsTransport($clusters, retryDelaySeconds: 0.0, stream: self::$stream, subjectPrefix: self::$prefix);
    }

    private function primary(): ClusterConfig
    {
        return new ClusterConfig(id: 'primary', url: self::reachableNatsUrl());
    }
}
