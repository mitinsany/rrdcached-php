<?php

declare(strict_types=1);

namespace RrdCached\Tests;

use RrdCached\BatchResult;
use RrdCached\Command;
use RrdCached\ConsolidationFunction;
use RrdCached\Response;

class ModernValueTest extends TestCase
{
    public function testEnumsAndLegacyStringsProduceTheSameProtocolValues(): void
    {
        foreach (['AVERAGE', 'MIN', 'MAX', 'LAST', 'HWPREDICT', 'MHWPREDICT', 'SEASONAL', 'DEVSEASONAL', 'DEVPREDICT', 'FAILURES'] as $wire) {
            $function = ConsolidationFunction::from($wire);
            $this->assertSame('FETCH x '.$wire."\n", Command::fetch('x', $function)->toWire());
            $this->assertSame('FETCH x '.$wire."\n", Command::fetch('x', $wire)->toWire());
        }
        $this->assertNull(ConsolidationFunction::tryFrom('BOGUS'));
    }

    public function testValueFieldsAreReadableAndCannotBeMutated(): void
    {
        $response = new Response(0, 'ok', ['line']);
        $this->assertSame('ok', $response->message);
        $this->assertThrows('Error', function () use ($response) { $response->message = 'changed'; });
        $command = Command::update('x', ['1700000000:1']);
        $this->assertSame('UPDATE', $command->name);
        $this->assertThrows('Error', function () use ($command) { $command->arguments[] = 'extra'; });
        $this->assertSame("UPDATE x 1700000000:1\n", $command->toWire());
        $result = new BatchResult([]);
        $this->assertSame([], $result->errors);
        $this->assertThrows('Error', function () use ($result) { $result->errors[1] = 'lost'; });
    }

    public function testOrderedArgumentsRejectAssociativeArrays(): void
    {
        foreach ([
            function () { new Command('HELP', ['command' => 'UPDATE']); },
            function () { Command::update('x', ['sample' => '1700000000:1']); },
            function () { Command::create('x', ['ds' => 'DS:x:GAUGE:600:U:U']); },
            function () { Command::fetch('x', 'AVERAGE', 1, 2, ['source' => 'value']); },
        ] as $operation) { $this->assertThrows('InvalidArgumentException', $operation); }
    }

    public function testValueObjectsRejectUnexpectedDynamicState(): void
    {
        foreach ([new Response(0, 'ok'), new Command('STATS'), new BatchResult([])] as $value) {
            $this->assertThrows('Error', function () use ($value) { $value->unexpected = 'extra state'; });
        }
    }

    public function testComputedConnectionStateCannotBeAssignedOrBecomeStale(): void
    {
        require_once dirname(__DIR__).'/Support/ScriptedTransport.php';
        $client = new \RrdCached\Client(new ScriptedTransport([]));
        $this->assertFalse($client->connected);
        $client->connect();
        $this->assertTrue($client->connected);
        $this->assertThrows('Error', function () use ($client) { $client->connected = false; });
        $client->close();
        $this->assertFalse($client->connected);
    }

    public function testBatchCommandsAreReadableButWritableOnlyThroughBatchMethods(): void
    {
        $command = new Command('FLUSH', ['x']);
        $batch = \RrdCached\Batch::of($command);
        $this->assertSame([$command], $batch->commands);
        $this->assertThrows('Error', function () use ($batch) { $batch->commands = []; });
        $this->assertThrows('Error', function () use ($batch, $command) { $batch->commands[] = $command; });
        $batch->add($command);
        $this->assertCount(2, $batch->commands);
    }
}
