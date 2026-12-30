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
            if ($state === null) {
                $known = $this->position->known($client, $queueName);
                if (!$client->createPullConsumerIfAbsent($this->stream, $candidate, $subject, $this->ackWaitSeconds, $this->maxDeliver, $known['since'] ?? null)) {
                    continue;
                }
                $this->position->tell($client, $queueName, $candidate, $known['after'] ?? 0);
            } elseif ($state['filterSubject'] !== $subject) {
                continue;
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
}
