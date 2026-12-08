<?php

declare(strict_types=1);

namespace Semitexa\Ledger\Application\Service\Nats;

use Basis\Nats\Client;
use Basis\Nats\Configuration;

/**
 * An in-progress ack (+WPI) for one JetStream delivery: its ack wait starts over.
 *
 * On a connection opened for this one ack and closed after it, never the
 * worker's. The caller is a timer coroutine or a SIGALRM handler that runs
 * between two opcodes of a job, and the job publishes on the worker's
 * connection: the library writes a frame in several fwrite() calls, so an ack
 * written there could land inside the job's frame and break the protocol
 * stream for everything after it. A connection kept open for the next ack is
 * no better: nothing would answer the server's PINGs on it for a third of the
 * ack wait, the server would close it, and the first write into a closed
 * socket succeeds, so an ack would vanish unnoticed.
 *
 * The PONG is the receipt: the server handles a connection's frames in order,
 * so it has taken the ack when it answers the PING sent after it.
 */
final class InProgressAck
{
    /**
     * @param array<string, mixed> $options the worker connection's own (host, port, credentials, TLS)
     * @return \Closure(): void throws when the server could not be reached or did not answer
     */
    public static function sender(array $options, string $replyTo): \Closure
    {
        return static function () use ($options, $replyTo): void {
            // 'tls' is an array of stream-context options, which Configuration
            // accepts at runtime though its docblock types only scalars.
            /** @phpstan-ignore argument.type */
            $client = new Client(new Configuration($options));
            try {
                $client->publish($replyTo, '+WPI');
                if (!PingProbe::answered($client)) {
                    throw new \RuntimeException('NATS did not confirm an in-progress ack.');
                }
            } finally {
                try {
                    $client->disconnect();
                } catch (\Throwable) {
                    // Dropped either way.
                }
            }
        };
    }
}
