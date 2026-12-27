<?php

declare(strict_types=1);

namespace Semitexa\Ledger\Application\Service\Nats;

use Swoole\Coroutine;
use Swoole\Coroutine\Channel;

/**
 * Whose turn it is on a NATS connection, among the coroutines of one worker.
 *
 * Two that read one socket at once are refused by epoll and try again without a pause: the worker does nothing else, and
 * its log took 4.8 million lines in 36 seconds (2026-12-27, two events queued at once). Each would take the other's
 * answer besides, and one that failed closed the socket under the other.
 *
 * @internal
 */
final class ConnectionTurn
{
    private ?Channel $token = null;

    private int $holder = 0;

    /** @param float $waitSeconds as long as a publish and a request wait for their answer */
    public function __construct(private float $waitSeconds = 5.0) {}

    /**
     * What is asked for inside a turn is part of it. Outside a coroutine nothing comes between.
     *
     * @template T
     * @param callable(): T $talks
     * @return T
     * @throws ConnectionBusyException when the turn does not come in time
     */
    public function run(callable $talks): mixed
    {
        $cid = class_exists(Coroutine::class, false) ? Coroutine::getCid() : 0;
        if (!is_int($cid) || $cid <= 0 || $cid === $this->holder) {
            return $talks();
        }
        // Neither the constructor nor this push yields: two coroutines cannot both make it.
        if ($this->token === null) {
            $this->token = new Channel(1);
            $this->token->push(true);
        }
        if ($this->token->pop($this->waitSeconds) === false) {
            throw new ConnectionBusyException(sprintf('Waited %.1f s for the NATS connection: another coroutine of this worker is using it.', $this->waitSeconds));
        }
        $this->holder = $cid;
        try {
            return $talks();
        } finally {
            $this->holder = 0;
            $this->token->push(true);
        }
    }
}
