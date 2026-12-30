<?php

declare(strict_types=1);

namespace Semitexa\Ledger\Tests\Integration;

use PHPUnit\Framework\Attributes\Test;
use PHPUnit\Framework\TestCase;
use Semitexa\Ledger\Application\Service\Nats\ClusterRegistry;
use Semitexa\Ledger\Application\Service\Nats\NatsClient;
use Semitexa\Ledger\Application\Service\Queue\NatsTransport;
use Semitexa\Ledger\Domain\Model\ClusterConfig;

/** JetStream stores one of two messages with the same Nats-Msg-Id: that is what makes a second try safe. */
final class NatsQueueSendsOnceTest extends TestCase
{
    use RequiresNats;


    #[Test]
    public function a_job_a_retry_and_its_mark_carry_the_id_that_makes_one_of_two_tries(): void
    {
        $primary = new ClusterConfig(id: 'primary', url: self::reachableNatsUrl());
        $client = new NatsClient($primary);
        $client->deleteStream(self::ofThisRun('TEST_SENDS_ONCE'));
        $clusters = new ClusterRegistry();
        $clusters->add($primary);
        $clusters->connect();
        $queue = new NatsTransport($clusters, stream: self::ofThisRun('TEST_SENDS_ONCE'), subjectPrefix: self::ofThisRun('test.sends-once') . '.');
        try {
            $queue->publish('mail', '{"to":"anna"}');
            $job = $this->idOfTheLast($client, self::ofThisRun('test.sends-once') . '.mail');
            $letter = $client->jetStreamPublish(self::ofThisRun('test.sends-once') . '.mail.failed', '{}');

            self::assertTrue($queue->retryDeadLetter('mail', (string) $letter));
            self::assertMatchesRegularExpression('/^q-[0-9a-f]{32}$/', $job);
            self::assertSame(
                ["dlq-retry-{$letter}", "dlq-done-{$letter}"],
                [$this->idOfTheLast($client, self::ofThisRun('test.sends-once') . '.mail'), $this->idOfTheLast($client, self::ofThisRun('test.sends-once') . '.mail.failed.handled')],
            );
        } finally {
            $client->deleteStream(self::ofThisRun('TEST_SENDS_ONCE'));
        }
    }

    private function idOfTheLast(NatsClient $client, string $subject): string
    {
        $answer = json_decode($client->request('$JS.API.STREAM.MSG.GET.' . self::ofThisRun('TEST_SENDS_ONCE'), json_encode(['last_by_subj' => $subject], JSON_THROW_ON_ERROR), 2.0), true);
        $headers = is_array($answer) && is_array($answer['message'] ?? null) && is_string($answer['message']['hdrs'] ?? null) ? $answer['message']['hdrs'] : '';

        return preg_match('/^Nats-Msg-Id: ?(\S+)/m', (string) base64_decode($headers, true), $id) === 1 ? $id[1] : 'none';
    }
}
