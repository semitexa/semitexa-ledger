<?php

declare(strict_types=1);

namespace Semitexa\Ledger\Tests\Unit;

use PHPUnit\Framework\Attributes\Test;
use PHPUnit\Framework\TestCase;
use Semitexa\Ledger\Application\Service\Nats\ClusterRegistry;
use Semitexa\Ledger\Application\Service\Nats\PulledMessage;
use Semitexa\Ledger\Application\Service\Queue\NatsTransport;
use Swoole\Coroutine;

/**
 * REGRESSION (tk-queue-lease-not-renewed-while-job-runs). Nothing told
 * JetStream a job was still running: one longer than the ack wait was
 * delivered again and ran twice. The transport's own part, without a server:
 * in-progress acks while the callback runs, none once it has returned.
 */
final class NatsQueueInProgressAckTest extends TestCase
{
    #[Test]
    public function a_running_job_is_marked_in_progress_until_it_returns_on_the_alarm_clock(): void
    {
        $events = $this->runSlowJob(static function (float $seconds): void {
            // sleep() returns early on the alarm: wait on the clock.
            $until = microtime(true) + $seconds;
            while (microtime(true) < $until) {
                usleep(20_000);
            }
        });

        self::assertGreaterThanOrEqual(2, count($events) - 1, 'an ack wait of 3 s, a job of 3.6 s: an in-progress ack each second');
        self::assertSame('ack', $events[count($events) - 1], 'nothing follows the ack');
        self::assertSame(['progress'], array_values(array_unique(array_slice($events, 0, -1))));
    }

    #[Test]
    public function a_running_job_is_marked_in_progress_until_it_returns_on_the_coroutine_timer(): void
    {
        $events = [];
        Coroutine\run(function () use (&$events): void {
            $events = $this->runSlowJob(static function (float $seconds): void {
                Coroutine::sleep($seconds);
            });
        });

        self::assertGreaterThanOrEqual(2, count($events) - 1);
        self::assertSame('ack', $events[count($events) - 1], 'nothing follows the ack');
        self::assertSame(['progress'], array_values(array_unique(array_slice($events, 0, -1))));
    }

    #[Test]
    public function an_in_progress_ack_that_fails_leaves_the_job_alone(): void
    {
        $events = $this->runSlowJob(static function (float $seconds): void {
            $until = microtime(true) + $seconds;
            while (microtime(true) < $until) {
                usleep(20_000);
            }
        }, static function (): void {
            throw new \RuntimeException('NATS is away');
        });

        self::assertGreaterThanOrEqual(3, count($events), 'tried again on the next tick');
        self::assertSame('ack', $events[count($events) - 1], 'the job finished and was acked');
    }

    /**
     * @param \Closure(float): void $wait
     * @param (\Closure(): void)|null $onProgress
     * @return list<string> what the message was told, in order
     */
    private function runSlowJob(\Closure $wait, ?\Closure $onProgress = null): array
    {
        $events = [];
        $message = new PulledMessage(
            body: 'job',
            streamSequence: 1,
            ack: static function () use (&$events): void {
                $events[] = 'ack';
            },
            nak: static function (float $delay) use (&$events): void {
                $events[] = 'nak';
            },
            deliveryCount: 1,
            progress: static function () use (&$events, $onProgress): void {
                $events[] = 'progress';
                if ($onProgress !== null) {
                    $onProgress();
                }
            },
        );

        $transport = new NatsTransport(new ClusterRegistry(), ackWaitSeconds: 3.0);
        $handle = new \ReflectionMethod(NatsTransport::class, 'handle');
        $handle->invoke($transport, $message, static function (string $body) use ($wait): void {
            $wait(3.6);
        }, 'jobs');

        // Long enough for a clock left running to tick once more.
        $wait(1.3);

        return $events;
    }
}
