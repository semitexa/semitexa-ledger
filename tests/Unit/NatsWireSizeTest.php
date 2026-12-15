<?php

declare(strict_types=1);

namespace Semitexa\Ledger\Tests\Unit;

use Basis\Nats\Message\Payload;
use PHPUnit\Framework\Attributes\Test;
use PHPUnit\Framework\TestCase;
use Semitexa\Ledger\Application\Service\Nats\MessageTooLargeException;
use Semitexa\Ledger\Application\Service\Nats\PayloadLimit;

/** The size checked against max_payload is the one HPUB/PUB announces: headers and body. */
final class NatsWireSizeTest extends TestCase
{
    #[Test]
    public function the_size_is_what_the_message_announces_on_the_wire(): void
    {
        foreach ([['body', []], ['', ['Nats-Msg-Id' => 'q-1']], [str_repeat('x', 1000), ['Nats-Msg-Id' => 'q-abc', 'Semitexa-Not-Before' => '1700000000000']]] as [$body, $headers]) {
            $rendered = (new Payload($body, $headers))->render();
            // "<header bytes> <total bytes>\r\n…" with headers, "<bytes>\r\n…" without: the last number is the total.
            $sizes = explode(' ', substr($rendered, 0, (int) strpos($rendered, "\r\n")));

            self::assertSame((int) end($sizes), PayloadLimit::wireSize($body, $headers));
        }
    }

    /** CodeRabbit, ledger#33: a Payload adds the headers its JSON body carries, and those count too. */
    #[Test]
    public function the_limit_is_held_against_the_headers_the_payload_adds_from_its_body(): void
    {
        $body = (string) json_encode(['message' => ['hdrs' => base64_encode('X: ' . str_repeat('v', 200) . "\r\n")]]);
        $message = new Payload($body, ['Nats-Msg-Id' => 'q-1']);
        $rendered = $message->render();
        $announced = (int) explode(' ', substr($rendered, 0, (int) strpos($rendered, "\r\n")))[1];
        self::assertGreaterThan(200 + strlen($body), $announced, 'the body\'s header is sent');

        PayloadLimit::assertFits('q', $message, $announced);
        $this->expectException(MessageTooLargeException::class);
        $this->expectExceptionMessage("is {$announced} bytes; this NATS server takes at most " . ($announced - 1));
        PayloadLimit::assertFits('q', $message, $announced - 1);
    }

    /** CodeRabbit, ledger#33: named from the body, the refusal says what a queued job carries on any attempt. */
    #[Test]
    public function a_refusal_names_what_a_queued_job_carries(): void
    {
        $event = (string) json_encode(['listenerClass' => 'App\\L', 'eventClass' => 'App\\E']);
        $handler = (string) json_encode(['handlerClass' => 'App\\H', 'requestClass' => 'App\\R']);

        self::assertStringContainsString("'q' (App\\E for App\\L) is 9 bytes", MessageTooLargeException::publishing('q', 9, 8, $event)->getMessage());
        self::assertStringContainsString("'q' (App\\R for App\\H) is 9 bytes", MessageTooLargeException::publishing('q', 9, 8, $handler)->getMessage());
        self::assertStringContainsString("'q' is 9 bytes", MessageTooLargeException::publishing('q', 9, 8, 'not json')->getMessage());
        // A raised limit reaches a running worker on reconnect: the refusal says so where the operator reads it.
        self::assertStringContainsString('restart the workers (server:restart)', MessageTooLargeException::publishing('q', 9, 8)->getMessage());
    }
}
