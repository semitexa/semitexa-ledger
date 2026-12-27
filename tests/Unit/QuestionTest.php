<?php

declare(strict_types=1);

namespace Semitexa\Ledger\Tests\Unit;

use Basis\Nats\Client;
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

                return $this;
            }

            public function request(string $name, mixed $payload, callable $handler): Client
            {
                $this->did[] = "asked, {$this->configuration->timeout} s";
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
        self::assertSame(['opened, 1 s', 'asked, 3 s', 'read on, 3 s', 'read on, 3 s'], $client->did);
        self::assertSame(1.0, $client->configuration->timeout);
    }
}
