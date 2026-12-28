<?php

declare(strict_types=1);

namespace Semitexa\Ledger\Application\Service\Nats;

use Basis\Nats\Client;
use Basis\Nats\Consumer\DeliverPolicy;
use Basis\Nats\Message\Payload;
use Semitexa\Core\Log\StaticLoggerBridge;

/**
 * How a durable pull consumer comes to be, and to the settings its caller needs.
 *
 * @internal
 */
final class DurableConsumer
{
    /** The server's error codes: no such consumer, no such stream. */
    private const GONE = [10014, 10059];

    /** Seconds to wait for word of a consumer: as long as {@see PingProbe} gives a busy server. */
    private const PATIENCE = 3.0;

    /**
     * Create or resume a durable pull consumer on an existing stream.
     *
     * An existing durable consumer keeps the configuration it was created
     * with; these settings apply on first creation only.
     *
     * @param int        $startSequence   JetStream sequence to start from (0 = from beginning).
     * @param float|null $ackWaitSeconds  How long a delivery may stay unacked before redelivery.
     * @param int|null   $maxDeliver      Deliveries after which JetStream stops redelivering.
     */
    public static function resume(
        Client $client,
        string $streamName,
        string $consumerName,
        string $filterSubject,
        int $startSequence = 0,
        ?float $ackWaitSeconds = null,
        ?int $maxDeliver = null,
    ): void {
        $api      = $client->getApi();
        $stream   = $api->getStream($streamName);
        $consumer = $stream->getConsumer($consumerName);

        $cfg = $consumer->getConfiguration();
        $cfg->setSubjectFilter($filterSubject);
        $cfg->setAckPolicy('explicit');

        if ($ackWaitSeconds !== null) {
            $cfg->setAckWait((int) ($ackWaitSeconds * 1_000_000_000));
        }
        if ($maxDeliver !== null) {
            $cfg->setMaxDeliver($maxDeliver);
        }

        if ($startSequence > 0) {
            $cfg->setDeliverPolicy(DeliverPolicy::BY_START_SEQUENCE);
            $cfg->setStartSequence($startSequence);
        } else {
            $cfg->setDeliverPolicy(DeliverPolicy::ALL);
        }

        $consumer->create();

        if ($ackWaitSeconds !== null || $maxDeliver !== null) {
            self::reconcile(
                $client,
                $streamName,
                $consumerName,
                $ackWaitSeconds !== null ? (int) ($ackWaitSeconds * 1_000_000_000) : null,
                $maxDeliver,
            );
        }
    }

    /**
     * Not the library's api(): it waits 1 s. An answer later than that would come during the next pull and end it, and
     * what the server had sent there would stay unacknowledged until ack_wait. One that does not come at all is a
     * failure: the caller drops the connection, and a late answer with it.
     *
     * @throws ConsumerGoneException when the server says that there is no such consumer, or no such stream
     */
    public static function mustBeThere(Client $client, string $streamName, string $consumerName): void
    {
        $answer = json_decode(Question::ask($client, "\$JS.API.CONSUMER.INFO.{$streamName}.{$consumerName}", '{}', self::PATIENCE), true);
        $error = is_array($answer) ? $answer['error'] ?? null : [];
        if ($error === null) {
            return;
        }
        $code = is_array($error) ? $error['err_code'] ?? null : null;
        $says = is_array($error) && is_string($error['description'] ?? null) ? $error['description'] : 'no word of why';

        throw in_array($code, self::GONE, true)
            ? new ConsumerGoneException("NATS has no consumer '{$consumerName}' on the stream '{$streamName}' any more: {$says}")
            : new \RuntimeException("NATS did not say whether it has the consumer '{$consumerName}' on the stream '{$streamName}': {$says}");
    }

    /**
     * Bring an EXISTING durable consumer's redelivery settings to what the
     * caller needs. create() leaves an existing consumer as it is, and the
     * legacy DURABLE.CREATE call answers "ok" on one without changing it — so
     * a queue consumer made before acks moved after the handler kept the
     * default 30 s ack_wait, and every job running longer than that was
     * delivered a second time while the first was still working.
     *
     * Uses CONSUMER.CREATE with action=update (NATS 2.10+), which changes the
     * editable fields in place. On an older server the consumer is left as it
     * is and the mismatch is logged.
     */
    private static function reconcile(Client $client, string $streamName, string $consumerName, ?int $ackWaitNanos, ?int $maxDeliver): void
    {
        $info   = $client->api("CONSUMER.INFO.{$streamName}.{$consumerName}");
        $config = $info instanceof Payload ? json_decode((string) json_encode($info->getValue('config')), true) : null;
        if (!is_array($config)) {
            return;
        }

        $wanted = array_filter(['ack_wait' => $ackWaitNanos, 'max_deliver' => $maxDeliver], static fn (?int $v): bool => $v !== null);
        $stale  = array_filter($wanted, static fn (int $v, string $key): bool => ($config[$key] ?? null) !== $v, ARRAY_FILTER_USE_BOTH);
        if ($stale === []) {
            return;
        }

        try {
            $client->api("CONSUMER.CREATE.{$streamName}.{$consumerName}", [
                'stream_name' => $streamName,
                'config'      => array_replace($config, $stale),
                'action'      => 'update',
            ]);
            StaticLoggerBridge::info('ledger', 'NATS consumer settings updated', ['consumer' => $consumerName, 'settings' => $stale]);
        } catch (\Throwable $e) {
            StaticLoggerBridge::warning('ledger', 'NATS consumer keeps outdated settings (server could not update it)', [
                'consumer' => $consumerName,
                'wanted'   => $stale,
                'error'    => $e->getMessage(),
            ]);
        }
    }
}
