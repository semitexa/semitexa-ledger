<?php

declare(strict_types=1);

namespace Semitexa\Ledger\Application\Service\Nats;

use Basis\Nats\Client;

/**
 * The NATS server's max_payload, held against a message before it is sent.
 * The server closes the connection on a bigger one ("Maximum Payload
 * Violation"), which a publisher took for a dead socket and retried.
 */
final class PayloadLimit
{
    /** The server's max_payload, from the INFO it sends on connect; a client not yet connected connects (a ping) first. */
    public static function of(Client $client): int
    {
        $connection = $client->connection ?? throw new \RuntimeException('The NATS client has no connection.');
        try {
            return $connection->getInfoMessage()->max_payload;
        } catch (\Error) {
            $client->ping();

            return $connection->getInfoMessage()->max_payload;
        }
    }

    /**
     * @param array<string, string> $headers
     * @throws MessageTooLargeException
     */
    public static function assertFits(string $subject, string $payload, array $headers, int $limit): void
    {
        $size = self::wireSize($payload, $headers);
        if ($size > $limit) {
            throw MessageTooLargeException::publishing($subject, $size, $limit);
        }
    }

    /**
     * What the server counts against max_payload: the body and, when there
     * are any, the header block as HPUB sends it.
     *
     * @param array<string, string> $headers
     */
    public static function wireSize(string $payload, array $headers): int
    {
        if ($headers === []) {
            return strlen($payload);
        }
        $size = strlen("NATS/1.0\r\n") + 2;
        foreach ($headers as $name => $value) {
            $size += strlen("{$name}: {$value}\r\n");
        }

        return $size + strlen($payload);
    }
}
