<?php

declare(strict_types=1);

namespace RrdCached\Tests;

use RrdCached\Client;
use RrdCached\Response;

require_once dirname(__DIR__).'/Support/ScriptedTransport.php';

class ClientTest extends TestCase
{
    public function testAllOperationsSerializeAndReturnResponses()
    {
        $cases = [
            ['help', [], "HELP\n"], ['help', ['UPDATE'], "HELP UPDATE\n"],
            ['stats', [], "STATS\n"], ['queue', [], "QUEUE\n"], ['flushAll', [], "FLUSHALL\n"],
            ['create', ['a.rrd', ['DS:x:GAUGE:600:U:U', 'RRA:AVERAGE:0.5:1:10']], "CREATE a.rrd -O DS:x:GAUGE:600:U:U RRA:AVERAGE:0.5:1:10\n"],
            ['update', ['a.rrd', ['1700000000:1', '1700000001:2']], "UPDATE a.rrd 1700000000:1 1700000001:2\n"],
            ['flush', ['a.rrd'], "FLUSH a.rrd\n"], ['pending', ['a.rrd'], "PENDING a.rrd\n"],
            ['forget', ['a.rrd'], "FORGET a.rrd\n"], ['info', ['a.rrd'], "INFO a.rrd\n"],
            ['first', ['a.rrd'], "FIRST a.rrd 0\n"], ['last', ['a.rrd'], "LAST a.rrd\n"],
            ['fetch', ['a.rrd', 'AVERAGE', 1700000000, 1700000600], "FETCH a.rrd AVERAGE 1700000000 1700000600\n"],
        ];
        foreach ($cases as $case) {
            $transport = new ScriptedTransport(["0 Success\n"]);
            $client = new Client($transport);
            $client->connect();
            $response = call_user_func_array([$client, $case[0]], $case[1]);
            $this->assertInstanceOf('RrdCached\\Response', $response);
            $this->assertTrue($response->isSuccess());
            $this->assertSame([$case[2]], $transport->writes);
        }
    }

    public function testSuccessfulUpdateDoesNotThrow()
    {
        $transport = new ScriptedTransport(["0 updated\n"]);
        $client = new Client($transport);
        $client->connect();
        $this->assertTrue($client->update('x', ['1700000000:1'])->isSuccess());
        $this->assertTrue($client->isConnected());
        $client->close();
        $client->close();
        $this->assertFalse($client->isConnected());
    }

    public function testEveryNegativeResponseThrowsWithContext()
    {
        $transport = new ScriptedTransport(["-1 permission denied\n", "0 next\n"]);
        $client = new Client($transport);
        $client->connect();
        $e = $this->assertThrows('RrdCached\\Exception\\ServerException', function () use ($client) {
            $client->update('x', ['1700000000:1']);
        });
        $this->assertSame(-1, $e->getCode());
        $this->assertSame('UPDATE', $e->getCommand()->getName());
        $this->assertSame('permission denied', $e->getResponse()->getMessage());
        $this->assertSame('next', $client->stats()->getMessage());
        $this->assertCount(2, $transport->writes);
    }

    public function testPendingPreservesData()
    {
        $transport = new ScriptedTransport(["1 pending\n", "1700000000:12\n"]);
        $client = new Client($transport);
        $client->connect();
        $this->assertSame(['1700000000:12'], $client->pending('x')->getLines());
    }

    public function testCreateAndUpdateIsBoundedAndDoesNotOverwrite()
    {
        $transport = new ScriptedTransport(["0 created\n", "0 updated\n"]);
        $client = new Client($transport);
        $client->connect();
        $this->assertTrue($client->createAndUpdate('x', ['DS:x:GAUGE:600:U:U', 'RRA:AVERAGE:0.5:1:10'], ['1700000000:1'])->isSuccess());
        $this->assertCount(2, $transport->writes);
        $this->assertSame("CREATE x -O DS:x:GAUGE:600:U:U RRA:AVERAGE:0.5:1:10\n", $transport->writes[0]);

        $transport = new ScriptedTransport(["-1 File exists\n"]);
        $client = new Client($transport);
        $client->connect();
        $this->assertThrows('RrdCached\\Exception\\ServerException', function () use ($client) {
            $client->createAndUpdate('x', ['DS:x:GAUGE:600:U:U'], ['1700000000:1']);
        });
        $this->assertCount(1, $transport->writes);
    }

    public function testRejectsInvalidSamplesAndFetchOptionsBeforeWriting()
    {
        $transport = new ScriptedTransport([]);
        $client = new Client($transport);
        $client->connect();
        foreach ([[], ['N:1'], ['1700000000'], ['1700000000:hello'], ['1700000000:1 1700000001:2']] as $samples) {
            $this->assertThrows('InvalidArgumentException', function () use ($client, $samples) { $client->update('x', $samples); });
        }
        $this->assertThrows('InvalidArgumentException', function () use ($client) { $client->create('x', []); });
        $this->assertThrows('InvalidArgumentException', function () use ($client) { $client->fetch('x', 'BOGUS'); });
        $this->assertThrows('InvalidArgumentException', function () use ($client) { $client->first('x', -1); });
        $this->assertSame([], $transport->writes);
    }

    public function testQuitClosesWithoutRead()
    {
        $transport = new ScriptedTransport([]);
        $client = new Client($transport);
        $client->connect();
        $client->quit();
        $this->assertFalse($client->isConnected());
        $this->assertSame(["QUIT\n"], $transport->writes);
    }

    public function testProtocolFailureClosesConnection()
    {
        $transport = new ScriptedTransport(["garbage\n"]);
        $client = new Client($transport);
        $client->connect();
        $this->assertThrows('RrdCached\\Exception\\ProtocolException', function () use ($client) { $client->stats(); });
        $this->assertFalse($client->isConnected());
        if (class_exists('Error')) {
            $transport = new ScriptedTransport([]);
            $transport->errorOnWrite = true;
            $client = new Client($transport);
            $client->connect();
            $this->assertThrows('Error', function () use ($client) { $client->stats(); });
            $this->assertFalse($client->isConnected());
            $this->assertSame(['ST'], $transport->writes);
            $transport->errorOnWrite = false;
            $this->assertThrows('RrdCached\\Exception\\TransportException', function () use ($client) { $client->stats(); });
            $this->assertSame(['ST'], $transport->writes);
        }
    }
}
