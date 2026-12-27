<?php

declare(strict_types=1);

namespace Semitexa\Ledger\Tests\Unit;

use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\Test;
use PHPUnit\Framework\TestCase;
use Semitexa\Ledger\Application\Service\Nats\ClusterRegistry;
use Semitexa\Ledger\Application\Service\Nats\ConnectionBusyException;
use Semitexa\Ledger\Application\Service\Nats\ConnectionTurn;
use Semitexa\Ledger\Application\Service\Nats\NatsClient;
use Semitexa\Ledger\Application\Service\Queue\NatsTransport;
use Semitexa\Ledger\Domain\Model\ClusterConfig;
use Swoole\Coroutine;
use Swoole\Coroutine\WaitGroup;

/** One coroutine at a time talks on a NATS connection: two that read one socket spin the worker. */
final class ConnectionTurnTest extends TestCase
{
    #[Test]
    public function the_coroutines_take_turns_in_the_order_they_came(): void
    {
        $said = [];
        $this->inAWorker(static function () use (&$said): void {
            $turn = new ConnectionTurn();
            $all = new WaitGroup();
            foreach (['a', 'b', 'c'] as $who) {
                $all->add();
                Coroutine::create(static function () use ($turn, $all, $who, &$said): void {
                    $turn->run(static function () use ($who, &$said): void {
                        $said[] = "{$who} begins";
                        Coroutine::sleep(0.01);
                        $said[] = "{$who} ends";
                    });
                    $all->done();
                });
            }
            $all->wait(5.0);
        });

        self::assertSame(['a begins', 'a ends', 'b begins', 'b ends', 'c begins', 'c ends'], $said);
    }

    #[Test]
    public function what_is_asked_for_inside_a_turn_does_not_end_it(): void
    {
        $said = [];
        $this->inAWorker(static function () use (&$said): void {
            $turn = new ConnectionTurn();
            $all = new WaitGroup();
            $all->add();
            $turn->run(static function () use ($turn, $all, &$said): void {
                Coroutine::create(static function () use ($turn, $all, &$said): void {
                    $turn->run(static function () use (&$said): void {
                        $said[] = 'another one';
                    });
                    $all->done();
                });
                $said[] = $turn->run(static fn (): string => 'asked inside');
                Coroutine::sleep(0.01);
                $said[] = 'still the first';
            });
            $all->wait(5.0);
        });

        self::assertSame(['asked inside', 'still the first', 'another one'], $said);
    }

    #[Test]
    public function the_next_turn_of_the_same_coroutine_is_a_turn_too(): void
    {
        $said = [];
        $this->inAWorker(static function () use (&$said): void {
            $turn = new ConnectionTurn();
            $all = new WaitGroup();
            $all->add();
            $turn->run(static fn (): bool => true);
            Coroutine::create(static function () use ($turn, $all, &$said): void {
                Coroutine::sleep(0.01);
                $turn->run(static function () use (&$said): void {
                    $said[] = 'another one';
                });
                $all->done();
            });
            $turn->run(static function () use (&$said): void {
                Coroutine::sleep(0.05);
                $said[] = 'the same one again';
            });
            $all->wait(5.0);
        });

        self::assertSame(['the same one again', 'another one'], $said);
    }

    #[Test]
    public function a_failure_ends_the_turn(): void
    {
        $said = [];
        $this->inAWorker(static function () use (&$said): void {
            $turn = new ConnectionTurn(0.05);
            Coroutine::create(static function () use ($turn, &$said): void {
                try {
                    $turn->run(static fn (): never => throw new \RuntimeException('no answer'));
                } catch (\RuntimeException $e) {
                    $said[] = $e->getMessage();
                }
            });
            $said[] = $turn->run(static fn (): string => 'the next one');
        });

        self::assertSame(['no answer', 'the next one'], $said);
    }

    #[Test]
    public function who_waited_too_long_is_told_and_costs_nobody_a_turn(): void
    {
        $said = [];
        $this->inAWorker(static function () use (&$said): void {
            $turn = new ConnectionTurn(0.05);
            Coroutine::create(static fn (): mixed => $turn->run(static fn (): mixed => Coroutine::sleep(0.2)));
            try {
                $turn->run(static fn (): never => throw new \LogicException('it had no turn'));
            } catch (ConnectionBusyException $e) {
                $said[] = $e->getMessage();
            }
            Coroutine::sleep(0.2);
            $said[] = $turn->run(static fn (): string => 'the next one');
        });

        self::assertSame(['Waited 0.1 s for the NATS connection: another coroutine of this worker is using it.', 'the next one'], $said);
    }

    #[Test]
    public function outside_a_coroutine_nobody_waits(): void
    {
        self::assertSame('at once', (new ConnectionTurn(0.0))->run(static fn (): string => 'at once'));
    }

    /** By name, so that an operation added later is asked about too. */
    #[Test]
    public function every_operation_of_the_client_waits_for_its_turn(): void
    {
        $operations = [
            'connect' => [],
            'jetStream' => [static fn (): bool => true],
            'jetStreamPublish' => ['s', 'p'],
            'publish' => ['s', 'p'],
            'ensureStream' => ['S', []],
            'ensurePullConsumer' => ['S', 'C', 's'],
            'consumerSetting' => ['S', 'C', 'ack_wait'],
            'pullMessages' => ['S', 'C'],
            'streamMessageCount' => ['S'],
            'pendingAcks' => ['S', 'C'],
            'consumerState' => ['S', 'C'],
            'createPullConsumerIfAbsent' => ['S', 'C', 's', 1.0, 1],
            'deleteConsumer' => ['S', 'C'],
            'streamMessage' => ['S', 1],
            'consumerBacklog' => ['S', 'C'],
            'deleteStream' => ['S'],
            'subscribe' => ['s', static fn (): null => null],
            'process' => [],
        ];
        // Two say nothing of a turn that did not come (no JetStream, nothing dropped); a request has a connection of its own.
        $others = ['hasJetStream' => [], 'reconnect' => [], 'request' => ['s', 'p']];
        $public = array_map(static fn (\ReflectionMethod $m): string => $m->getName(), (new \ReflectionClass(NatsClient::class))->getMethods(\ReflectionMethod::IS_PUBLIC));
        self::assertEqualsCanonicalizing(['__construct', ...array_keys($operations + $others)], $public);

        $outcome = [];
        $kept = null;
        $this->inAWorker(static function () use ($operations, $others, &$outcome, &$kept): void {
            // Nothing listens there: an operation that did not wait would fail otherwise.
            $client = new NatsClient(new ClusterConfig(id: 'nowhere', url: 'nats://127.0.0.1:1'));
            $inner = new \ReflectionProperty(NatsClient::class, 'client');
            $before = $inner->getValue($client);
            $turn = (new \ReflectionProperty(NatsClient::class, 'turn'))->getValue($client);
            assert($turn instanceof ConnectionTurn);
            (new \ReflectionProperty(ConnectionTurn::class, 'waitSeconds'))->setValue($turn, 0.05);
            $over = new Coroutine\Channel(1);
            Coroutine::create(static fn (): mixed => $turn->run(static fn (): mixed => $over->pop(10.0)));
            $all = new WaitGroup();
            foreach ($operations + $others as $name => $arguments) {
                $all->add();
                Coroutine::create(static function () use ($client, $name, $arguments, $all, &$outcome): void {
                    try {
                        $outcome[$name] = $client->{$name}(...$arguments);
                    } catch (\Throwable $e) {
                        $outcome[$name] = $e instanceof ConnectionBusyException ? 'had to wait' : 'asked at once';
                    }
                    $all->done();
                });
            }
            $all->wait(5.0);
            $kept = $inner->getValue($client) === $before;
            $over->push(true);
        });

        ksort($outcome);
        $expected = array_fill_keys(array_keys($operations), 'had to wait') + ['hasJetStream' => false, 'reconnect' => null, 'request' => 'asked at once'];
        ksort($expected);
        self::assertSame($expected, $outcome);
        self::assertTrue($kept, 'the connection is left to whoever is using it');
    }

    /**
     * A second try would wait as long again, while the worker has one more to serve.
     *
     * @param \Closure(NatsTransport): mixed $publishes
     */
    #[Test]
    #[DataProvider('publishers')]
    public function a_queue_that_had_no_turn_to_publish_does_not_try_again(\Closure $publishes): void
    {
        $said = null;
        $this->inAWorker(static function () use ($publishes, &$said): void {
            $clusters = new ClusterRegistry();
            $clusters->add(new ClusterConfig(id: 'nowhere', url: 'nats://127.0.0.1:1'));
            $turn = (new \ReflectionProperty(NatsClient::class, 'turn'))->getValue($clusters->getOrderedByPriority()[0]['client']);
            assert($turn instanceof ConnectionTurn);
            (new \ReflectionProperty(ConnectionTurn::class, 'waitSeconds'))->setValue($turn, 0.2);
            // Free again for the second try, which would be refused: nothing listens there.
            Coroutine::create(static fn (): mixed => $turn->run(static fn (): mixed => Coroutine::sleep(0.3)));
            try {
                $publishes(new NatsTransport($clusters));
            } catch (\Throwable $e) {
                $said = $e::class;
            }
        });

        self::assertSame(ConnectionBusyException::class, $said);
    }

    /** @return iterable<string, array{\Closure(NatsTransport): mixed}> */
    public static function publishers(): iterable
    {
        yield 'a job' => [static function (NatsTransport $queue): void {
            $queue->publish('mail', '{}');
        }];
        yield 'the mark on a job that failed' => [static fn (NatsTransport $queue): mixed => (new \ReflectionMethod($queue, 'markHandled'))->invoke($queue, 'mail', 1)];
    }

    /** What fails in there fails the test, not the process. */
    private function inAWorker(\Closure $does): void
    {
        $failure = null;
        Coroutine\run(static function () use ($does, &$failure): void {
            try {
                $does();
            } catch (\Throwable $e) {
                $failure = $e;
            }
        });
        if ($failure instanceof \Throwable) {
            throw $failure;
        }
    }
}
