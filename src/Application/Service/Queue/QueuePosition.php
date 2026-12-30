<?php

declare(strict_types=1);

namespace Semitexa\Ledger\Application\Service\Queue;

use Semitexa\Core\Log\StaticLoggerBridge;
use Semitexa\Ledger\Application\Service\Nats\NatsClient;

/**
 * How far a queue has been worked off, kept in its stream beside its jobs. Only the consumer knew that: when it was
 * deleted and the stream stayed, the one made again began at the first job kept, and up to two weeks of jobs ran once
 * more.
 *
 * What is kept is the consumer's ack floor: the last job that is finished together with every one before it. Jobs
 * finished after it are not told from those that are not, so they run again: a job is not lost for it.
 *
 * In the stream and nowhere else: a stream made again counts from 1, and what was said of the old one is gone with it.
 */
final class QueuePosition
{
    /** Seconds between two notes of one worker on one queue: the jobs of as many may run again. */
    private const INTERVAL = 10.0;

    /** An ack is a message like any other: the consumer may not have counted the last one yet when it is asked. */
    private const ASK_AGAIN = 1.0;
    private const PATIENCE_AT_THE_END = 0.5;

    /** @var array<string, int> by queue: the last job this worker finished that no note covers yet */
    private array $finished = [];

    /** @var array<string, int> by queue: what this worker noted last */
    private array $noted = [];

    /** @var array<string, float> by queue: when it notes next */
    private array $next = [];

    public function __construct(
        private readonly string $stream,
        private readonly string $subjectPrefix,
    ) {}

    public function finished(string $queueName, int $sequence): void
    {
        $this->finished[$queueName] = max($sequence, $this->finished[$queueName] ?? 0);
    }

    /** What this worker knew of the queue is of a consumer that is gone. */
    public function forget(string $queueName): void
    {
        unset($this->finished[$queueName], $this->noted[$queueName], $this->next[$queueName]);
    }

    /** Note how far the consumer has come, if this worker finished something since and it is time. A worker that stops does not wait. */
    public function note(NatsClient $client, string $queueName, string $consumerName, bool $atOnce = false): void
    {
        $now = hrtime(true) / 1e9;
        if (!isset($this->finished[$queueName]) || (!$atOnce && $now < ($this->next[$queueName] ?? 0.0))) {
            return;
        }
        $this->next[$queueName] = $now + self::INTERVAL;

        try {
            $floor = $client->consumerState($this->stream, $consumerName)['ackFloor'] ?? 0;
            while ($atOnce && $floor < $this->finished[$queueName] && hrtime(true) / 1e9 < $now + self::PATIENCE_AT_THE_END) {
                usleep(20_000);
                $floor = $client->consumerState($this->stream, $consumerName)['ackFloor'] ?? 0;
            }
            if ($floor > ($this->noted[$queueName] ?? 0)) {
                // Two workers that note the same: the stream keeps one.
                $client->jetStreamPublish($this->subject($queueName), (string) $floor, ['Nats-Msg-Id' => "position-{$queueName}-{$floor}"]);
                $this->noted[$queueName] = $floor;
            }
            if ($floor >= $this->finished[$queueName]) {
                unset($this->finished[$queueName]);
            } else {
                // Not counted yet, or an earlier job still runs or waits for its next try.
                $this->next[$queueName] = $now + self::ASK_AGAIN;
            }
        } catch (\Throwable $e) {
            StaticLoggerBridge::warning('queue', 'NATS queue: how far it has been worked off could not be noted; it is tried again', ['queue' => $queueName, 'error' => $e->getMessage()]);
        }
    }

    /** The last job known to be finished with every one before it; 0 when nothing says so. */
    public function known(NatsClient $client, string $queueName): int
    {
        $note = $client->streamMessage($this->stream, 0, lastBySubject: $this->subject($queueName));

        // A note is stored after the job it names. One that names a later job was written of a stream that was made again meanwhile.
        return $note !== null && ctype_digit($note['data']) && (int) $note['data'] < $note['seq'] ? (int) $note['data'] : 0;
    }

    /** What the log says of a consumer that was made: how many jobs it goes over, and what is not known of them. */
    public function tell(NatsClient $client, string $queueName, string $consumerName, int $known): void
    {
        $jobs = $client->consumerBacklog($this->stream, $consumerName)['pending'] ?? 0;
        $context = ['queue' => $queueName, 'consumer' => $consumerName, 'after' => $known, 'jobs' => $jobs];
        if ($known > 0) {
            StaticLoggerBridge::warning('queue', 'NATS queue: its consumer was gone and is made again after the last job known to be finished; a job after that one runs, also if it was finished', $context);
        } elseif ($jobs > 0) {
            StaticLoggerBridge::info('queue', 'NATS queue: a new consumer, and nothing says how far the queue has been worked off: every job the stream keeps for it runs', $context);
        }
    }

    private function subject(string $queueName): string
    {
        return $this->subjectPrefix . $queueName . '.position';
    }
}
