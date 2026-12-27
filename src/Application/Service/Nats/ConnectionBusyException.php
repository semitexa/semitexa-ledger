<?php

declare(strict_types=1);

namespace Semitexa\Ledger\Application\Service\Nats;

/** Another coroutine of this worker used the NATS connection for longer than one waits for it. */
final class ConnectionBusyException extends \RuntimeException {}
