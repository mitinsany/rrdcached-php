<?php

declare(strict_types=1);

namespace RrdCached\Tests;

use RrdCached\Batch;
use RrdCached\Client;
use RrdCached\Command;

require_once dirname(__DIR__).'/Support/ScriptedTransport.php';

class BatchTest extends TestCase
{
    private function batch()
    {
        $batch = new Batch();
        $batch->add(Command::update('one.rrd', ['1700000000:1']));
        $batch->add(new Command('FORGET', ['two.rrd']));
        return $batch;
    }

    public function testMixedErrorsKeepOriginalIndexes()
    {
        $transport = new ScriptedTransport(["0 go\n", "2 errors\n", "1 missing file\n", "2 permission denied\n"]);
        $client = new Client($transport);
        $client->connect();
        $batch = $this->batch();
        $result = $client->executeBatch($batch);
        $this->assertFalse($result->isSuccess());
        $errors = $result->getErrors();
        $this->assertSame([1, 2], array_keys($errors));
        $this->assertSame('missing file', $errors[1]['message']);
        $commands = $batch->getCommands();
        $this->assertSame($commands[1], $errors[2]['command']);
        $this->assertSame(["BATCH\n", "UPDATE one.rrd 1700000000:1\n", "FORGET two.rrd\n", ".\n"], $transport->writes);
    }

    public function testAcknowledgementFailureSendsNoItems()
    {
        $transport = new ScriptedTransport(["-1 not permitted\n"]);
        $client = new Client($transport);
        $client->connect();
        $batch = $this->batch();
        $this->assertThrows('RrdCached\\Exception\\ServerException', function () use ($client, $batch) { return $client->executeBatch($batch); });
        $this->assertSame(["BATCH\n"], $transport->writes);
    }

    public function testRejectsMalformedDuplicateAndOutOfRangeErrorNumbers()
    {
        foreach ([["1 errors\n", "0 bad\n"], ["1 errors\n", "3 bad\n"], ["1 errors\n", "garbage\n"], ["2 errors\n", "1 bad\n", "1 duplicate\n"]] as $response) {
            $transport = new ScriptedTransport(array_merge(["0 go\n"], $response));
            $client = new Client($transport);
            $client->connect();
            $batch = $this->batch();
            $this->assertThrows('RrdCached\\Exception\\ProtocolException', function () use ($client, $batch) { return $client->executeBatch($batch); });
            $this->assertFalse($client->isConnected());
        }
    }

    public function testBatchCanBeReusedWithoutRetainingClientMode()
    {
        $transport = new ScriptedTransport(["0 go\n", "0 done\n", "0 go\n", "0 done\n", "0 next\n"]);
        $client = new Client($transport);
        $client->connect();
        $batch = $this->batch();
        $this->assertTrue($client->executeBatch($batch)->isSuccess());
        $this->assertTrue($client->executeBatch($batch)->isSuccess());
        $this->assertSame('next', $client->stats()->getMessage());
        $this->assertCount(9, $transport->writes);
    }

    public function testOrdinaryRequestAfterFailedBatch()
    {
        $transport = new ScriptedTransport(["0 go\n", "1 errors\n", "2 file absent\n", "1 stats\n", "QueueLength: 0\n"]);
        $client = new Client($transport);
        $client->connect();
        $this->assertFalse($client->executeBatch($this->batch())->isSuccess());
        $this->assertSame(['QueueLength: 0'], $client->stats()->getLines());
    }

    public function testEmptyBatchDoesNotTouchTransportAndReadCommandsAreRejected()
    {
        $transport = new ScriptedTransport([]);
        $client = new Client($transport);
        $batch = new Batch();
        $this->assertTrue($client->executeBatch($batch)->isSuccess());
        $this->assertSame([], $transport->writes);
        $this->assertThrows('InvalidArgumentException', function () use ($batch) { $batch->add(new Command('STATS')); });
        $this->assertThrows('InvalidArgumentException', function () use ($batch) { $batch->add(new Command('QUIT')); });
    }

    public function testVariadicBatchFactoryPreservesOrderAndValidatesCommands()
    {
        $transport = new ScriptedTransport(["0 go\n", "0 done\n"]);
        $client = new Client($transport);
        $client->connect();
        $batch = Batch::of(Command::update('x', ['1700000000:1']), new Command('FLUSH', ['x']));
        $this->assertTrue($client->executeBatch($batch)->isSuccess());
        $this->assertSame(["BATCH\n", "UPDATE x 1700000000:1\n", "FLUSH x\n", ".\n"], $transport->writes);
        $this->assertTrue($client->executeBatch(Batch::of())->isSuccess());
        $this->assertThrows('InvalidArgumentException', function () {
            Batch::of(new Command('FLUSH', ['x']), new Command('STATS'));
        });
    }

    public function testIterableBatchIsFullyValidatedBeforeNetworkIo()
    {
        $transport = new ScriptedTransport([]);
        $client = new Client($transport);
        $client->connect();
        $generator = function () {
            yield Command::update('x', ['1700000000:1']);
            throw new \RuntimeException('iteration failed');
        };
        $e = $this->assertThrows('RuntimeException', function () use ($client, $generator) {
            $client->executeBatch(Batch::fromCommands($generator()));
        });
        $this->assertSame('iteration failed', $e->getMessage());
        $this->assertSame([], $transport->writes);
        $this->assertTrue($client->isConnected());
    }

    public function testIterableBatchPreservesOrder()
    {
        $transport = new ScriptedTransport(["0 go\n", "0 done\n"]);
        $client = new Client($transport);
        $client->connect();
        $commands = new \ArrayIterator([new Command('FLUSH', ['x']), new Command('FORGET', ['x'])]);
        $this->assertTrue($client->executeBatch(Batch::fromCommands($commands))->isSuccess());
        $this->assertSame(["BATCH\n", "FLUSH x\n", "FORGET x\n", ".\n"], $transport->writes);
    }

    public function testIgnoredBatchResultWarnsButExplicitHandlingDoesNot(): void
    {
        $client = new Client(new ScriptedTransport([]));
        $warnings = [];
        set_error_handler(function (int $severity, string $message) use (&$warnings): bool {
            $warnings[] = [$severity, $message];
            return true;
        });
        try {
            $client->executeBatch(new Batch());
            $result = $client->executeBatch(new Batch());
            (void) $client->executeBatch(new Batch());
        } finally {
            restore_error_handler();
        }
        $this->assertTrue($result->isSuccess());
        $this->assertCount(1, $warnings);
        $this->assertTrue(strpos($warnings[0][1], 'executeBatch') !== false);
    }

    public function testKnownDaemonContinuationRemainsAttachedToItsBatchError()
    {
        $transport = new ScriptedTransport(["0 go\n", "3 errors\n", "1 No permission to recursively create: missing\n",
            "Did you pass -R to the daemon?\n", "2 file missing\n", "0 next\n"]);
        $client = new Client($transport);
        $client->connect();
        $result = $client->executeBatch($this->batch());
        $errors = $result->getErrors();
        $this->assertSame([1, 2], array_keys($errors));
        $this->assertSame("No permission to recursively create: missing\nDid you pass -R to the daemon?", $errors[1]['message']);
        $this->assertSame('next', $client->stats()->getMessage());
    }


    public function testUnrelatedUnnumberedBatchLineIsStillRejected()
    {
        $transport = new ScriptedTransport(["0 go\n", "2 errors\n", "1 file missing\n", "Did you pass -R to the daemon?\n"]);
        $client = new Client($transport);
        $client->connect();
        $batch = $this->batch();
        $this->assertThrows('RrdCached\\Exception\\ProtocolException', function () use ($client, $batch) { return $client->executeBatch($batch); });
        $this->assertFalse($client->isConnected());
    }

}
