<?php

declare(strict_types=1);

namespace Semitexa\Ledger\Application\Service\Nats;

/**
 * A message bigger than the NATS server's max_payload. The server closes the
 * connection on one ("Maximum Payload Violation"); the publisher reconnected
 * and sent it again, and the failure read as a broken connection. Thrown
 * before anything is sent, so the connection stays up and nothing retries.
 */
final class MessageTooLargeException extends \RuntimeException
{
    private function __construct(string $message, public readonly int $size, public readonly int $limit)
    {
        parent::__construct($message);
    }

    /** @param string|null $what the queued message's class, when the publisher knows it */
    public static function publishing(string $subject, int $size, int $limit, ?string $what = null): self
    {
        $what = $what === null ? '' : " ({$what})";

        return new self(
            "The message to '{$subject}'{$what} is {$size} bytes; this NATS server takes at most {$limit} (max_payload). "
                . 'Store the bytes with semitexa/storage and queue a reference to them.',
            $size,
            $limit,
        );
    }

    /** The same refusal, naming what the queued job carries: its event or request class and who handles it. */
    public function forQueuedJob(string $subject, string $payload): self
    {
        $data = json_decode($payload, true);
        $data = is_array($data) ? $data : [];
        $message = $data['eventClass'] ?? $data['requestClass'] ?? null;
        $target = $data['listenerClass'] ?? $data['handlerClass'] ?? $data['handler'] ?? null;
        $message = is_string($message) && $message !== '' ? $message : null;
        $target = is_string($target) && $target !== '' ? $target : null;
        $what = $message !== null && $target !== null ? "{$message} for {$target}" : ($message ?? $target);

        return self::publishing($subject, $this->size, $this->limit, $what);
    }
}
