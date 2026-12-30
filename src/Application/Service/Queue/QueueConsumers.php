<?php

declare(strict_types=1);

namespace Semitexa\Ledger\Application\Service\Queue;

use Semitexa\Core\Log\StaticLoggerBridge;
use Semitexa\Ledger\Application\Service\Nats\ClusterRegistry;
use Semitexa\Ledger\Application\Service\Nats\NatsClient;

/** Which durable consumer each queue is read through, as one worker knows it. */
final class QueueConsumers
{
    /** @var array<string, string> consumer by queue */
    private array $names = [];

    private readonly QueuePosition $position;

    /** A connection for notes alone: one that is not answered is hung up, and the acks of the batch's other jobs went with it. */
    private ?NatsClient $notes = null;

    public function __construct(
        private readonly ClusterRegistry $clusters,
        private readonly string $stream,
        string $subjectPrefix,
        private readonly float $ackWaitSeconds,
        private readonly int $maxDeliver,
    ) {
        $this->position = new QueuePosition($stream, $subjectPrefix);
    }

    /** This worker finished a job of the queue. */
    public function finished(string $queueName, int $sequence): void
    {
        $this->position->finished($queueName, $sequence);
    }

    /** Now and then, and when the worker stops: keep how far the queue has been worked off, for a consumer made again. */
    public function note(string $queueName, bool $atOnce = false): void
    {
        if (isset($this->names[$queueName])) {
            $this->notes ??= new NatsClient($this->clusters->getOrderedByPriority()[0]['config']);
            $this->position->note($this->notes, $queueName, $this->names[$queueName], $atOnce);
        }
    }

    /** The queue's consumer is gone, or is another queue's now: the next {@see nameFor()} looks again. */
    public function forget(string $queueName): void
    {
        unset($this->names[$queueName]);
        $this->position->forget($queueName);
    }

    /**
     * The consumer this queue is read through. A consumer keeps the subject it
     * was made with, so when the mapped name holds another queue's subject,
     * reading through it took that queue's jobs and left this one's unread:
     * the queue then uses its own name instead. A consumer that is this
     * queue's own keeps its name and its place, whatever other queues do, and
     * nothing is ever moved or deleted here. A name that is free is created
     * only if it still is ({@see NatsClient::createPullConsumerIfAbsent()}), so
     * two queues' workers that reach it at once cannot share it.
     *
     * The choice holds as long as the consumers do: delete the one under the
     * mapped name, and the next queue to start takes it, while the queue that
     * had it moves to its own name. Either goes on after the last job it is
     * known to have finished ({@see QueuePosition}).
     */
    public function nameFor(NatsClient $client, string $queueName, string $subject): string
    {
        if (isset($this->names[$queueName])) {
            return $this->names[$queueName];
        }

        foreach ([NatsTransport::consumerName($queueName), NatsTransport::ownConsumerName($queueName)] as $candidate) {
            $state = $client->consumerState($this->stream, $candidate);
            if ($state !== null && $state['filterSubject'] !== $subject) {
                continue;
            }
            if ($state === null || $this->startsInAStreamThatIsGone($client, $candidate, $state['description'])) {
                if (!$this->make($client, $queueName, $candidate, $subject)) {
                    continue;
                }
            } else {
                // Ours already: same subject, so this only brings its settings up to date.
                $client->ensurePullConsumer(
                    streamName:     $this->stream,
                    consumerName:   $candidate,
                    filterSubject:  $subject,
                    ackWaitSeconds: $this->ackWaitSeconds,
                    maxDeliver:     $this->maxDeliver,
                );
            }
            if ($candidate !== NatsTransport::consumerName($queueName)) {
                StaticLoggerBridge::info('queue', 'NATS queue reads through a consumer of its own: its mapped name belongs to another queue', [
                    'queue'    => $queueName,
                    'consumer' => $candidate,
                ]);
            }

            return $this->names[$queueName] = $candidate;
        }

        throw new \RuntimeException(sprintf(
            "NATS consumers '%s' and '%s' both read another subject than '%s': delete or rename the one that is not a queue's.",
            NatsTransport::consumerName($queueName),
            NatsTransport::ownConsumerName($queueName),
            $subject,
        ));
    }

    /** False when another queue took the name meanwhile. */
    private function make(NatsClient $client, string $queueName, string $consumer, string $subject): bool
    {
        $maker = bin2hex(random_bytes(6));
        $inscription = '';
        // Of a stream made again between the two questions nothing is worked off yet: once more, from its first job.
        foreach ([$this->position->known($client, $queueName), null] as $known) {
            $ours = $client->createPullConsumerIfAbsent(
                $this->stream,
                $consumer,
                $subject,
                $this->ackWaitSeconds,
                $this->maxDeliver,
                startSequence: $known === null ? null : $known['after'] + 1,
                description: QueuePosition::inscription($known, $maker),
            );
            if (!$ours) {
                return false;
            }
            $inscription = $client->consumerState($this->stream, $consumer)['description'] ?? '';
            if (!$this->startsInAStreamThatIsGone($client, $consumer, $inscription)) {
                break;
            }
        }
        // Of workers that start together one makes it, and one says so.
        if (QueuePosition::isBy($maker, $inscription)) {
            $this->position->tell($client, $queueName, $consumer, $known['after'] ?? 0);
        }

        return true;
    }

    /** Whether it did, and is taken away: every job of the stream that is there now has yet to be run. */
    private function startsInAStreamThatIsGone(NatsClient $client, string $consumer, string $inscription): bool
    {
        if (!$this->position->isOfAnotherStream($client, $inscription)) {
            return false;
        }
        $client->deleteConsumer($this->stream, $consumer);

        return true;
    }
}
