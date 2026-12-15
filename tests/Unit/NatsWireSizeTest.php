<?php

declare(strict_types=1);

namespace Semitexa\Ledger\Tests\Unit;

use Basis\Nats\Message\Payload;
use PHPUnit\Framework\Attributes\Test;
use PHPUnit\Framework\TestCase;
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
}
