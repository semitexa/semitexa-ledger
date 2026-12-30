<?php

declare(strict_types=1);

namespace Semitexa\Ledger\Application\Service\Queue;

use Basis\Nats\Api;
use Basis\Nats\Message\Payload;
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
 * It may be made again between any two questions asked here, so a note says of which one it is, and so does a consumer
 * that starts after a noted job.
 */
final class QueuePosition
{
    /** Before the name of the queue, after the prefix of the jobs: no queue may have a name that begins so. */
    private const NAMESPACE = '$position.';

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

    /** @var array<string, string> by queue: which stream the above is of */
    private array $madeAt = [];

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
        unset($this->finished[$queueName], $this->noted[$queueName], $this->next[$queueName], $this->madeAt[$queueName]);
    }

    /** Or a note would run as a job, and a job be read as a note. */
    public static function refuseItsOwnName(string $queueName): void
    {
        if (str_starts_with($queueName, self::NAMESPACE)) {
            throw new \InvalidArgumentException("No queue can be called '{$queueName}': under '" . self::NAMESPACE . "' the stream keeps how far each queue has been worked off.");
        }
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
            // Asked before the floor: of a stream made again in between, the note bears the name of the one before, and nobody goes by it.
            $madeAt = $this->madeAt($client);
            if ($madeAt !== ($this->madeAt[$queueName] ?? $madeAt)) {
                // Its numbers begin anew, and which one of them this worker finished is not known.
                $this->noted[$queueName] = 0;
                $this->finished[$queueName] = 1;
            }
            $this->madeAt[$queueName] = $madeAt;
            $floor = $this->floor($client, $queueName, $consumerName);
            while ($atOnce && $floor < $this->finished[$queueName] && hrtime(true) / 1e9 < $now + self::PATIENCE_AT_THE_END) {
                usleep(20_000);
                $floor = $this->floor($client, $queueName, $consumerName);
            }
            if ($floor > ($this->noted[$queueName] ?? 0)) {
                // Two workers that note the same: the stream keeps one.
                $client->jetStreamPublish(
                    $this->subject($queueName),
                    json_encode(['after' => $floor, 'stream' => $madeAt], \JSON_THROW_ON_ERROR),
                    ['Nats-Msg-Id' => "position-{$queueName}-{$floor}-{$madeAt}"],
                );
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

    /**
     * The last job known to be finished with every one before it, and the stream it is of; null when nothing says so.
     *
     * @return array{after: int, stream: string}|null
     */
    public function known(NatsClient $client, string $queueName): ?array
    {
        $message = $client->streamMessage($this->stream, 0, lastBySubject: $this->subject($queueName));
        $note = json_decode($message['data'] ?? '', true);
        // Written after the job it names: one that names itself or a later one was not written by a worker.
        if ($message === null || !is_array($note) || !is_int($note['after'] ?? null) || $note['after'] < 1 || $note['after'] >= $message['seq']) {
            return null;
        }
        $madeAt = $this->madeAt($client);

        return $madeAt === ($note['stream'] ?? null) ? ['after' => $note['after'], 'stream' => $madeAt] : null;
    }

    /**
     * What a consumer that starts after a noted job says of itself: which stream that job is of, and who made it.
     *
     * @param array{after: int, stream: string}|null $known
     */
    public static function inscription(?array $known, string $maker): string
    {
        return json_encode(['after' => $known['after'] ?? 0, 'stream' => $known['stream'] ?? '', 'by' => $maker], \JSON_THROW_ON_ERROR);
    }

    /**
     * Whether a consumer starts at a number of the stream that was there before this one: the jobs up to it would never
     * come. The stream was made again between the question how far the queue has come and the making of the consumer.
     */
    public function isOfAnotherStream(NatsClient $client, string $inscription): bool
    {
        $said = json_decode($inscription, true);

        return is_array($said) && is_string($said['stream'] ?? null) && $said['stream'] !== '' && $said['stream'] !== $this->madeAt($client);
    }

    public static function isBy(string $maker, string $inscription): bool
    {
        $said = json_decode($inscription, true);

        return is_array($said) && ($said['by'] ?? null) === $maker;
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

    /** When the stream was made, as the server writes it: one made again under its name has another. */
    public function madeAt(NatsClient $client): string
    {
        $info = $client->jetStream(fn (Api $api): mixed => $api->getStream($this->stream)->info());
        $madeAt = $info instanceof Payload ? $info->getValue('created') : null;

        return is_string($madeAt) ? $madeAt : throw new \RuntimeException("NATS did not say when the stream '{$this->stream}' was made.");
    }

    /** 0 of a consumer that is gone, or is another queue's by now: how far that one came says nothing of this queue. */
    private function floor(NatsClient $client, string $queueName, string $consumerName): int
    {
        $state = $client->consumerState($this->stream, $consumerName);

        return ($state['filterSubject'] ?? null) === $this->subjectPrefix . $queueName ? $state['ackFloor'] : 0;
    }

    private function subject(string $queueName): string
    {
        return $this->subjectPrefix . self::NAMESPACE . $queueName;
    }
}
