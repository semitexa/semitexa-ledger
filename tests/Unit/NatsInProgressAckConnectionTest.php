<?php

declare(strict_types=1);

namespace Semitexa\Ledger\Tests\Unit;

use PHPUnit\Framework\Attributes\Test;
use PHPUnit\Framework\TestCase;
use Semitexa\Ledger\Application\Service\Nats\InProgressAck;
use Semitexa\Ledger\Application\Service\Nats\NatsClient;
use Semitexa\Ledger\Domain\Model\ClusterConfig;
use Swoole\Coroutine;
use Swoole\Coroutine\Socket;

/**
 * REGRESSION (tk-queue-lease-not-renewed-while-job-runs). An in-progress ack
 * is sent from a timer or a signal handler while the job runs, and the job
 * publishes on the worker's connection in several writes per frame: an ack
 * written there could land inside a frame. So it never goes there. Against a
 * NATS server played by this test, which keeps what each connection sent.
 */
final class NatsInProgressAckConnectionTest extends TestCase
{
    private const REPLY_TO = '$JS.ACK.QUEUE.queue-jobs.1.7.7.1765180000000000000.0';

    #[Test]
    public function an_in_progress_ack_goes_on_a_connection_of_its_own_and_is_confirmed(): void
    {
        /** @var array<int, string> $received per connection, in the order they were opened */
        $received = [];
        $failure = null;
        $hooks = \Swoole\Runtime::getHookFlags();
        \Swoole\Runtime::enableCoroutine(SWOOLE_HOOK_ALL);

        try {
            Coroutine\run(function () use (&$received, &$failure): void {
                $server = new Socket(AF_INET, SOCK_STREAM, 0);
                $server->bind('127.0.0.1', 0);
                $server->listen();
                $address = $server->getsockname();
                self::assertIsArray($address);
                $port = $address['port'] ?? null;
                self::assertIsInt($port);
                Coroutine::create(static function () use ($server, &$received): void {
                    while (($connection = $server->accept()) instanceof Socket) {
                        $index = count($received);
                        $received[$index] = '';
                        Coroutine::create(static function () use ($connection, $index, &$received): void {
                            $connection->send('INFO {"server_id":"test","version":"2.10.0","proto":1,"headers":true,"max_payload":1048576}' . "\r\n");
                            // Counted over all that arrived: a PING split across
                            // two reads is still answered (CodeRabbit).
                            $answered = 0;
                            while (is_string($data = $connection->recv()) && $data !== '') {
                                $received[$index] .= $data;
                                $pings = substr_count($received[$index], "PING\r\n");
                                $connection->send(str_repeat("PONG\r\n", $pings - $answered));
                                $answered = $pings;
                            }
                            $connection->close();
                        });
                    }
                });

                try {
                    $client = new NatsClient(new ClusterConfig(id: 'primary', url: 'nats://127.0.0.1:' . $port));
                    $client->connect();
                    $send = InProgressAck::sender(['host' => '127.0.0.1', 'port' => $port, 'reconnect' => false], self::REPLY_TO);
                    $send();
                    $send();
                    $client->connect();
                    $client->reconnect();
                } catch (\Throwable $e) {
                    $failure = $e;
                } finally {
                    Coroutine::sleep(0.05);
                    $server->close();
                }
            });
        } finally {
            \Swoole\Runtime::setHookFlags($hooks);
        }

        if ($failure !== null) {
            throw $failure;
        }

        $frame = 'PUB ' . self::REPLY_TO . " 4\r\n+WPI\r\n";
        self::assertCount(3, $received, 'the worker connection, and one for each in-progress ack');
        self::assertSame(2, substr_count($received[0], "PING\r\n"), 'the worker connection stayed in use');
        self::assertStringNotContainsString('+WPI', $received[0], 'nothing of an in-progress ack on the connection the job publishes on');
        foreach ([1, 2] as $index) {
            self::assertStringContainsString($frame . "PING\r\n", $received[$index], 'the ack, then the PING that asks the server for a receipt');
        }
    }

    #[Test]
    public function an_in_progress_ack_the_server_did_not_take_throws(): void
    {
        $server = stream_socket_server('tcp://127.0.0.1:0');
        self::assertIsResource($server);
        $port = (int) substr(strrchr((string) stream_socket_get_name($server, false), ':') ?: ':0', 1);
        fclose($server);

        $this->expectException(\Throwable::class);
        InProgressAck::sender(['host' => '127.0.0.1', 'port' => $port, 'reconnect' => false], self::REPLY_TO)();
    }
}
