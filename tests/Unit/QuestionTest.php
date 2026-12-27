<?php

declare(strict_types=1);

namespace Semitexa\Ledger\Tests\Unit;

use Basis\Nats\Client;
use Basis\Nats\Connection;
use Basis\Nats\Message\Payload;
use PHPUnit\Framework\Attributes\Test;
use PHPUnit\Framework\TestCase;
use Semitexa\Ledger\Application\Service\Nats\Question;

/** A question waits as long as its caller says, and what comes after it as long as before. */
final class QuestionTest extends TestCase
{
    #[Test]
    public function the_time_of_a_question_is_its_own(): void
    {
        $client = new class extends Client {
            /** @var list<string> */
            public array $did = [];

            private ?\Closure $answered = null;

            public function setTimeout(float $value): Client
            {
                $this->did[] = "opened, {$this->configuration->timeout} s";
                usleep(300_000);

                return $this;
            }

            public function request(string $name, mixed $payload, callable $handler): Client
            {
                $this->did[] = 'asked, ' . round($this->configuration->timeout, 1) . ' s';
                $this->answered = $handler(...);

                return $this;
            }

            public function process(null|int|float $timeout = 0, bool $reply = true): mixed
            {
                $this->did[] = 'read on, ' . round((float) $timeout, 1) . ' s';
                if (count($this->did) > 3) {
                    $this->answered?->__invoke(new Payload('the answer'));
                }

                return null;
            }
        };

        self::assertSame('the answer', Question::ask($client, 'subject', 'question', 3.0));
        self::assertSame(['opened, 1 s', 'asked, 2.7 s', 'read on, 2.7 s', 'read on, 2.7 s'], $client->did, 'the opening takes its part of the 3 seconds');
        self::assertSame(1.0, $client->configuration->timeout);

        $client->did = [];
        try {
            Question::ask($client, 'subject', 'question', 0.2);
        } catch (\RuntimeException $e) {
            $client->did[] = $e->getMessage();
        }
        self::assertSame(['opened, 1 s', "NATS request to 'subject' timed out after 0.2s"], $client->did, 'its time was over before it could be asked');
    }

    /** Its socket is closed already: fclose() throws then. */
    #[Test]
    public function a_connection_that_cannot_be_closed_is_let_go(): void
    {
        $client = new Client();
        $client->connection = new class ($client) extends Connection {
            public function close(): void
            {
                throw new \TypeError('fclose(): supplied resource is not a valid stream resource');
            }
        };

        Question::hangUp($client);

        self::assertNull($client->connection);
    }
}
