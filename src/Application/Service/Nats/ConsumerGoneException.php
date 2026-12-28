<?php

declare(strict_types=1);

namespace Semitexa\Ledger\Application\Service\Nats;

/** NATS has no such consumer any more: it was deleted, or lost with its stream (a NATS made anew without its data). */
final class ConsumerGoneException extends \RuntimeException {}
