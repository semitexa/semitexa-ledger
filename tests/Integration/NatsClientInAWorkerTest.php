<?php

declare(strict_types=1);

namespace Semitexa\Ledger\Tests\Integration;

use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\Test;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;
use Semitexa\Core\Environment;
use Semitexa\Ledger\Application\Service\Nats\ClusterRegistry;
use Semitexa\Ledger\Application\Service\Nats\ConnectionBusyException;
use Semitexa\Ledger\Application\Service\Nats\ConnectionTurn;
use Semitexa\Ledger\Application\Service\Nats\ConsumerGoneException;
use Semitexa\Ledger\Application\Service\Nats\InProgressAck;
use Semitexa\Ledger\Application\Service\Nats\NatsClient;
use Semitexa\Ledger\Application\Service\Nats\StreamMaxAge;
use Semitexa\Ledger\Application\Service\Queue\NatsTransport;
use Semitexa\Ledger\Domain\Model\ClusterConfig;
use Swoole\Coroutine;
use Swoole\Coroutine\Channel;
use Swoole\Coroutine\WaitGroup;

/**
 * The requests of a worker share one client: what one of them asks NATS must cost the others nothing. Two that asked at
 * once spun the worker without end; one whose answer was slow stopped it until the time was up.
 */
final class NatsClientInAWorkerTest extends TestCase
{
    use RequiresNats;


    private string $url;

    protected function setUp(): void
    {
        $this->url = self::reachableNatsUrl();
    }

    /** A test that failed did not get to it, and no later run knows the name. */
    protected function tearDown(): void
    {
        if (isset($this->url)) {
            $this->client()->deleteStream(self::ofThisRun('TEST_IN_A_WORKER'));
        }
    }

    #[Test]
    public function what_many_publish_at_once_is_stored_each_under_the_sequence_it_was_told(): void
    {
        $told = $stored = [];
        $this->inAWorker(function () use (&$told, &$stored): void {
            $client = $this->client();
            $client->deleteStream(self::ofThisRun('TEST_IN_A_WORKER'));
            $client->ensureStream(self::ofThisRun('TEST_IN_A_WORKER'), ['subjects' => [self::ofThisRun('test.in-a-worker') . '.>'], 'storage' => 'memory']);
            $all = new WaitGroup();
            foreach (range(1, 20) as $number) {
                $all->add();
                Coroutine::create(static function () use ($client, $all, $number, &$told): void {
                    try {
                        $told[$number] = $client->jetStreamPublish(self::ofThisRun('test.in-a-worker') . '.many', "event {$number}");
                    } catch (\Throwable $e) {
                        $told[$number] = $e->getMessage();
                    }
                    $all->done();
                });
            }
            $all->wait(10.0);
            foreach ($told as $number => $sequence) {
                $stored[$number] = is_int($sequence) ? $client->streamMessage(self::ofThisRun('TEST_IN_A_WORKER'), $sequence)['data'] ?? null : $sequence;
            }
            $client->deleteStream(self::ofThisRun('TEST_IN_A_WORKER'));
        });

        ksort($stored);
        self::assertSame(array_combine(range(1, 20), array_map(static fn (int $number): string => "event {$number}", range(1, 20))), $stored);
        self::assertCount(20, array_unique($told));
    }

    #[Test]
    public function an_answer_that_takes_two_seconds_stops_nobody_else(): void
    {
        $sequence = null;
        $longestPause = 0.0;
        $this->inAWorker(function () use (&$sequence, &$longestPause): void {
            $over = new Channel(1);
            Coroutine::create(function () use ($over): void {
                $answers = $this->client();
                $answers->subscribe(self::ofThisRun('test.in-a-worker') . '-slow', static function (): string {
                    Coroutine::sleep(2.0);

                    return '{"seq":7}';
                });
                while ($over->isEmpty()) {
                    $answers->process(0.1);
                }
            });
            Coroutine::create(static function () use ($over, &$longestPause): void {
                $last = microtime(true);
                while ($over->isEmpty()) {
                    Coroutine::sleep(0.01);
                    $longestPause = max($longestPause, microtime(true) - $last);
                    $last = microtime(true);
                }
            });
            Coroutine::sleep(0.2);
            try {
                $sequence = $this->client()->jetStreamPublish(self::ofThisRun('test.in-a-worker') . '-slow', 'x', timeoutSeconds: 4.0);
            } finally {
                $over->push(true);
            }
        });

        self::assertSame(7, $sequence);
        self::assertLessThan(0.5, $longestPause);
    }

    #[Test]
    public function an_answer_that_comes_too_late_is_nobodys(): void
    {
        $said = [];
        $took = 0.0;
        $this->inAWorker(function () use (&$said, &$took): void {
            $over = new Channel(1);
            Coroutine::create(function () use ($over): void {
                $late = $this->client();
                $late->subscribe(self::ofThisRun('test.in-a-worker') . '-late', static function (): string {
                    Coroutine::sleep(0.8);

                    return '{"seq":77}';
                });
                while ($over->isEmpty()) {
                    $late->process(0.1);
                }
            });
            Coroutine::sleep(0.2);
            $client = $this->client();
            $client->deleteStream(self::ofThisRun('TEST_IN_A_WORKER'));
            $client->ensureStream(self::ofThisRun('TEST_IN_A_WORKER'), ['subjects' => [self::ofThisRun('test.in-a-worker') . '.>'], 'storage' => 'memory']);
            $all = new WaitGroup();
            foreach (['late' => self::ofThisRun('test.in-a-worker') . '-late', 'meanwhile' => self::ofThisRun('test.in-a-worker') . '.one'] as $what => $subject) {
                $all->add();
                Coroutine::create(static function () use ($client, $all, $what, $subject, &$said, &$took): void {
                    $began = microtime(true);
                    try {
                        $said[$what] = $client->jetStreamPublish($subject, 'x', timeoutSeconds: 0.5);
                    } catch (\Throwable $e) {
                        $took = microtime(true) - $began;
                        $said[$what] = $e::class . ': ' . $e->getMessage();
                    }
                    $all->done();
                });
            }
            $all->wait(8.0);
            Coroutine::sleep(0.5);
            $said['afterwards'] = $client->jetStreamPublish(self::ofThisRun('test.in-a-worker') . '.one', 'x');
            $client->deleteStream(self::ofThisRun('TEST_IN_A_WORKER'));
            $over->push(true);
        });

        self::assertSame([
            'late' => "RuntimeException: NATS request to '" . self::ofThisRun('test.in-a-worker') . "-late' timed out after 0.5s",
            'meanwhile' => 1,
            'afterwards' => 2,
        ], $said);
        self::assertLessThan(0.9, $took, 'half a second was asked for, not the second of the connection');
    }

    #[Test]
    public function a_message_for_a_subscription_does_not_take_the_place_of_the_answer(): void
    {
        $said = [];
        $this->inAWorker(function () use (&$said): void {
            $over = new Channel(1);
            Coroutine::create(function () use ($over): void {
                $answers = $this->client();
                $answers->subscribe(self::ofThisRun('test.in-a-worker') . '-question', static function () use ($answers): string {
                    $answers->publish(self::ofThisRun('test.in-a-worker') . '-news', 'first');

                    return '{"seq":5}';
                });
                while ($over->isEmpty()) {
                    $answers->process(0.1);
                }
            });
            Coroutine::sleep(0.2);
            $client = $this->client();
            $client->subscribe(self::ofThisRun('test.in-a-worker') . '-news', static function (string $news) use (&$said): null {
                $said[] = $news;

                return null;
            });
            $said[] = $client->jetStreamPublish(self::ofThisRun('test.in-a-worker') . '-question', '?', timeoutSeconds: 2.0);
            $over->push(true);
        });

        self::assertSame(['first', 5], $said);
    }

    #[Test]
    public function what_another_node_takes_its_time_to_answer_holds_up_nobody(): void
    {
        $said = [];
        $took = 0.0;
        $this->inAWorker(function () use (&$said, &$took): void {
            $over = new Channel(1);
            Coroutine::create(function () use ($over): void {
                $handler = $this->client();
                $handler->subscribe(self::ofThisRun('test.in-a-worker') . '-command', static function (string $command): string {
                    Coroutine::sleep(1.0);

                    return "did {$command}";
                });
                while ($over->isEmpty()) {
                    $handler->process(0.1);
                }
            });
            Coroutine::sleep(0.2);
            $client = $this->client();
            $client->deleteStream(self::ofThisRun('TEST_IN_A_WORKER'));
            $client->ensureStream(self::ofThisRun('TEST_IN_A_WORKER'), ['subjects' => [self::ofThisRun('test.in-a-worker') . '.>'], 'storage' => 'memory']);
            $open = self::openSockets();
            $all = new WaitGroup();
            $all->add();
            Coroutine::create(static function () use ($client, $all, &$said): void {
                $said['command'] = $client->request(self::ofThisRun('test.in-a-worker') . '-command', 'it', 3.0);
                $all->done();
            });
            Coroutine::sleep(0.1);
            $began = microtime(true);
            $said['meanwhile'] = $client->jetStreamPublish(self::ofThisRun('test.in-a-worker') . '.one', 'x');
            $took = microtime(true) - $began;
            $all->wait(5.0);
            // Swoole closes a socket on its next round.
            Coroutine::sleep(0.05);
            $said['left open'] = array_values(array_diff(self::openSockets(), $open));
            $client->deleteStream(self::ofThisRun('TEST_IN_A_WORKER'));
            $over->push(true);
        });

        self::assertSame(['meanwhile' => 1, 'command' => 'did it', 'left open' => []], $said);
        self::assertLessThan(0.5, $took);
    }

    #[Test]
    public function a_server_slow_to_greet_is_waited_for_as_long_as_the_caller_says(): void
    {
        $said = '';
        $this->inAWorker(function () use (&$said): void {
            $over = new Channel(1);
            $door = $this->door(static function (mixed $came, mixed $nats) use ($over): void {
                Coroutine::sleep(1.3);
                self::passOn($came, $nats, $over, static fn (): bool => true);
            });
            $said = (new NatsClient(new ClusterConfig(id: 'worker', url: $door)))->request('$JS.API.INFO', '', 5.0);
            $over->push(true);
        });

        self::assertStringContainsString('io.nats.jetstream.api.v1.account_info_response', $said);
    }

    /** An idle consumer says that it has nothing (408). When that word is lost, the consumer is asked for: it is there. */
    #[Test]
    #[TestWith([false, []])]
    #[TestWith([true, 'the connection failed'])]
    public function a_pull_that_hears_nothing_asks_whether_its_consumer_is_there(bool $hangsUp, mixed $brings): void
    {
        $brought = null;
        $this->inAWorker(function () use ($hangsUp, &$brought): void {
            $over = new Channel(1);
            $client = $this->client();
            $client->deleteStream(self::ofThisRun('TEST_IN_A_WORKER'));
            $client->ensureStream(self::ofThisRun('TEST_IN_A_WORKER'), ['subjects' => [self::ofThisRun('test.in-a-worker') . '.>'], 'storage' => 'memory']);
            $client->createPullConsumerIfAbsent(self::ofThisRun('TEST_IN_A_WORKER'), 'one', self::ofThisRun('test.in-a-worker') . '.>', 30.0, 5);
            $door = $this->door(static function (mixed $came, mixed $nats) use ($over, $hangsUp): void {
                self::passOn($came, $nats, $over, static fn (string $said): ?bool => match (true) {
                    str_contains($said, 'NATS/1.0 408') => false,
                    $hangsUp && str_contains($said, 'CONSUMER.INFO') => null,
                    default => true,
                });
            });
            try {
                $brought = (new NatsClient(new ClusterConfig(id: 'worker', url: $door)))->pullMessages(self::ofThisRun('TEST_IN_A_WORKER'), 'one', waitSeconds: 0.1);
            } catch (ConsumerGoneException) {
                $brought = 'it is gone';
            } catch (\Throwable) {
                $brought = 'the connection failed';
            }
            $over->push(true);
            $client->deleteStream(self::ofThisRun('TEST_IN_A_WORKER'));
        });

        self::assertSame($brings, $brought);
    }

    /** @param \Closure(string): mixed $does */
    #[Test]
    #[DataProvider('whatFails')]
    public function a_connection_the_other_side_gave_up_is_closed_here_too(\Closure $does): void
    {
        $said = [];
        $this->inAWorker(function () use ($does, &$said): void {
            $door = $this->door(static function (mixed $came, mixed $nats): void {
                fwrite($came, (string) fread($nats, 65_536)); // the greeting
                stream_socket_shutdown($came, STREAM_SHUT_RDWR);
            });
            $open = self::openSockets();
            try {
                $does($door);
            } catch (\Throwable $e) {
                $said['failed'] = $e->getMessage();
            }
            Coroutine::sleep(0.05);
            $said['left open'] = array_values(array_diff(self::openSockets(), $open));
        });

        self::assertSame(['failed' => 'Error sending data', 'left open' => []], $said);
    }

    /** @return iterable<string, array{\Closure(string): mixed}> */
    public static function whatFails(): iterable
    {
        $client = static fn (string $url): NatsClient => new NatsClient(new ClusterConfig(id: 'worker', url: $url));
        yield 'a question on a connection of its own' => [static fn (string $url): string => $client($url)->request('test.nobody', 'x', 0.5)];
        yield 'a message on the connection of the worker' => [static fn (string $url): int => $client($url)->jetStreamPublish('test.nobody', 'x')];
        yield 'a word that a job goes on' => [static function (string $url): void {
            InProgressAck::sender(['host' => '127.0.0.1', 'port' => (int) parse_url($url, PHP_URL_PORT), 'reconnect' => false], 'test.nobody')();
        }];
    }

    #[Test]
    public function an_acknowledgement_waits_for_its_turn_too(): void
    {
        $said = [];
        $this->inAWorker(function () use (&$said): void {
            $client = $this->client();
            $client->deleteStream(self::ofThisRun('TEST_IN_A_WORKER'));
            $client->ensureStream(self::ofThisRun('TEST_IN_A_WORKER'), ['subjects' => [self::ofThisRun('test.in-a-worker') . '.>'], 'storage' => 'memory']);
            $client->createPullConsumerIfAbsent(self::ofThisRun('TEST_IN_A_WORKER'), 'one', self::ofThisRun('test.in-a-worker') . '.>', 30.0, 5);
            $client->jetStreamPublish(self::ofThisRun('test.in-a-worker') . '.job', 'x');
            $message = $client->pullMessages(self::ofThisRun('TEST_IN_A_WORKER'), 'one')[0];
            $turn = (new \ReflectionProperty(NatsClient::class, 'turn'))->getValue($client);
            assert($turn instanceof ConnectionTurn);
            $wait = new \ReflectionProperty(ConnectionTurn::class, 'waitSeconds');
            $wait->setValue($turn, 0.05);
            Coroutine::create(static fn (): mixed => $turn->run(static fn (): mixed => Coroutine::sleep(0.3)));
            foreach (['ack' => static fn () => $message->ack(), 'nak' => static fn () => $message->nak(0.0)] as $what => $settles) {
                try {
                    $settles();
                } catch (\Throwable $e) {
                    $said[$what] = $e::class;
                }
            }
            $said['JetStream'] = $client->hasJetStream();
            $wait->setValue($turn, 5.0);
            $said['still to come'] = $client->pendingAcks(self::ofThisRun('TEST_IN_A_WORKER'), 'one');
            $message->ack();
            // The server says nothing to an ack, and counts it when it gets to it.
            $until = microtime(true) + 3.0;
            while (($said['settled'] = $client->pendingAcks(self::ofThisRun('TEST_IN_A_WORKER'), 'one')) !== 0 && microtime(true) < $until) {
                Coroutine::sleep(0.02);
            }
            $client->deleteStream(self::ofThisRun('TEST_IN_A_WORKER'));
        });

        self::assertSame(['ack' => ConnectionBusyException::class, 'nak' => ConnectionBusyException::class, 'JetStream' => false, 'still to come' => 1, 'settled' => 0], $said);
    }

    /** Once per worker the queue looks at the age of its stream: taken for done without a turn, it was never set. */
    #[Test]
    public function a_queue_that_had_no_turn_to_set_its_age_sets_it_with_the_next_job(): void
    {
        $said = [];
        $this->inAWorker(function () use (&$said): void {
            $client = $this->client();
            $client->deleteStream(self::ofThisRun('TEST_IN_A_WORKER'));
            // As a queue was made before it had an age.
            $client->ensureStream(self::ofThisRun('TEST_IN_A_WORKER'), ['subjects' => [self::ofThisRun('test.in-a-worker') . '.>']]);
            $clusters = new ClusterRegistry();
            $clusters->add(new ClusterConfig(id: 'worker', url: $this->url));
            $queue = new NatsTransport($clusters, stream: self::ofThisRun('TEST_IN_A_WORKER'), subjectPrefix: self::ofThisRun('test.in-a-worker') . '.');
            $turn = (new \ReflectionProperty(NatsClient::class, 'turn'))->getValue($clusters->getOrderedByPriority()[0]['client']);
            assert($turn instanceof ConnectionTurn);
            (new \ReflectionProperty(ConnectionTurn::class, 'waitSeconds'))->setValue($turn, 0.2);
            // The job is the first in line, one that keeps the turn for long the second: it comes between the look for the
            // stream and the look at its age.
            $turn->run(static function () use ($queue, $turn, &$said): void {
                Coroutine::create(static function () use ($queue, &$said): void {
                    try {
                        $queue->publish('mail', '{}');
                    } catch (\Throwable $e) {
                        $said[] = $e::class;
                    }
                });
                Coroutine::sleep(0.05);
                Coroutine::create(static fn (): mixed => $turn->run(static fn (): mixed => Coroutine::sleep(0.4)));
                Coroutine::sleep(0.05);
            });
            Coroutine::sleep(0.5);
            $queue->publish('mail', '{}');
            $age = NatsTransport::maxAgeNanoSeconds(Environment::getEnvValue('NATS_QUEUE_MAX_AGE_DAYS'));
            $said[] = StreamMaxAge::ensure($client, self::ofThisRun('TEST_IN_A_WORKER'), $age) ? 'it had no age' : 'it has its age';
            $client->deleteStream(self::ofThisRun('TEST_IN_A_WORKER'));
        });

        self::assertSame([ConnectionBusyException::class, 'it has its age'], $said);
    }

    /** @return non-empty-list<string> */
    private static function openSockets(): array
    {
        $links = array_map(static fn (string $fd): string => is_link($fd) ? (string) readlink($fd) : '', glob('/proc/self/fd/*') ?: []);
        $sockets = array_values(array_filter($links, static fn (string $link): bool => str_starts_with($link, 'socket:')));

        return $sockets !== [] ? $sockets : throw new \LogicException('Not one socket: this system does not list them in /proc/self/fd.');
    }

    /** @param \Closure(resource, resource): void $does with the one who came and the real NATS; both are closed after it */
    private function door(\Closure $does): string
    {
        $listens = stream_socket_server('tcp://127.0.0.1:0');
        // Here, not in the coroutine: the first look for a name leaves Swoole's own sockets open.
        $nats = stream_socket_client(str_replace('nats://', 'tcp://', $this->url), timeout: 2.0);
        assert($listens !== false && $nats !== false);
        Coroutine::create(static function () use ($listens, $nats, $does): void {
            $came = stream_socket_accept($listens, 5.0);
            assert($came !== false);
            $does($came, $nats);
            array_map(fclose(...), [$came, $nats, $listens]);
        });

        return 'nats://' . stream_socket_get_name($listens, false);
    }

    /**
     * @param resource $came
     * @param resource $nats
     * @param \Closure(string): ?bool $lets false = what was said is lost, null = the door is shut
     */
    private static function passOn(mixed $came, mixed $nats, Channel $over, \Closure $lets): void
    {
        while ($over->isEmpty()) {
            $read = [$came, $nats];
            $write = $except = null;
            if ((int) stream_select($read, $write, $except, 0, 100_000) > 0) {
                foreach ($read as $from) {
                    $said = (string) fread($from, 65_536);
                    $passes = $lets($said);
                    if ($passes === null || $said === '') {
                        return;
                    }
                    if ($passes) {
                        fwrite($from === $came ? $nats : $came, $said);
                    }
                }
            }
        }
    }

    private function client(): NatsClient
    {
        return new NatsClient(new ClusterConfig(id: 'worker', url: $this->url));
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
