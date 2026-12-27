<?php

declare(strict_types=1);

namespace Semitexa\Ledger\Application\Service\Nats;

use Basis\Nats\Client;
use Basis\Nats\Configuration;
use Basis\Nats\Message\Payload;

/**
 * One question to NATS and its answer, waited for as long as the caller says.
 *
 * The library waits otherwise. Its request() reads once, for the configuration's timeout (1 s unless it is set here): a
 * caller that gave 5 s got one. Its dispatch() goes on after that read, but looks for the answer without a pause: a
 * worker whose NATS was slow to answer did nothing else until the time was up.
 *
 * @internal
 */
final class Question
{
    public static function ask(Client $client, string $subject, Payload|string $question, float $timeoutSeconds): string
    {
        $until = microtime(true) + $timeoutSeconds;
        $answers = [];
        $usual = $client->configuration->timeout;
        // Opened here if need be: a connection keeps the timeout it was opened with.
        $client->setTimeout($usual);
        if (($left = $until - microtime(true)) <= 0) {
            throw self::late($subject, $timeoutSeconds); // not asked: a command would be done, and the caller told that it was not
        }
        try {
            $client->configuration->timeout = $left;
            // The library passes the answer as a Payload, not a string.
            $client->request($subject, $question, static function (Payload|string $answer) use (&$answers): void {
                $answers[] = $answer instanceof Payload ? $answer->body : $answer;
            });
            // That read can end with something else: a message for a subscription, news of the cluster.
            while ($answers === [] && ($left = $until - microtime(true)) > 0) {
                $client->process($left);
            }
        } finally {
            $client->configuration->timeout = $usual;
        }

        return $answers[0] ?? throw self::late($subject, $timeoutSeconds);
    }

    private static function late(string $subject, float $timeoutSeconds): \RuntimeException
    {
        return new \RuntimeException("NATS request to '{$subject}' timed out after {$timeoutSeconds}s");
    }

    /**
     * On a connection opened for this one question and closed after it: who answers takes its time (a command another
     * node handles), and the other coroutines of the worker have jobs and events to publish meanwhile.
     *
     * @param array<string, mixed> $options the worker connection's own (host, port, credentials, TLS)
     */
    public static function apart(array $options, string $subject, string $question, float $timeoutSeconds): string
    {
        // 'tls' is an array of stream-context options, which Configuration accepts though its docblock types only scalars.
        /** @phpstan-ignore argument.type */
        $client = new Client(new Configuration(['timeout' => $timeoutSeconds] + $options)); // a server may be slow to greet, too
        try {
            return self::ask($client, $subject, $question, $timeoutSeconds);
        } finally {
            self::hangUp($client);
        }
    }

    /**
     * Not the library's disconnect(): it takes subscriptions back first, and when that cannot be sent the socket is not
     * closed. The client and its connection hold each other, so it stayed open until PHP looked for such pairs.
     */
    public static function hangUp(Client $client): void
    {
        $connection = $client->connection;
        $client->connection = null;
        try {
            $connection?->close();
        } catch (\Throwable) {
            // It was closed already.
        }
    }
}
