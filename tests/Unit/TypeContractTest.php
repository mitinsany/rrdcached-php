<?php

declare(strict_types=1);

namespace RrdCached\Tests;

use RrdCached\Command;
use RrdCached\Response;
use RrdCached\StreamTransport;

class TypeContractTest extends TestCase
{
    public function testNativeTypesRejectInvalidStrictCallerArguments()
    {
        $cases = [
            function () { new Command(123); },
            function () { new StreamTransport('tcp://localhost:42217', '0.2'); },
            function () { new Response('0', 'ok'); },
        ];
        foreach ($cases as $operation) { $this->assertThrows('TypeError', $operation); }
    }

    public function testWeakCallerCoercionRemainsNativePhpBehavior()
    {
        require_once dirname(__DIR__).'/Support/weak-caller.php';
        $this->assertInstanceOf('RrdCached\\StreamTransport', \rrdWeakTransport('0.2'));
    }

    public function testNamedArgumentsKeepPublicParameterMeaning(): void
    {
        require_once dirname(__DIR__).'/Support/ScriptedTransport.php';
        $transport = new ScriptedTransport(["0 updated\n"]);
        $client = new \RrdCached\Client(transport: $transport);
        $client->connect();
        $this->assertTrue($client->update(samples: ['1700000000:1'], filename: 'x')->isSuccess());
        $this->assertSame(["UPDATE x 1700000000:1\n"], $transport->writes);
        $response = new Response(message: 'ok', code: 0, lines: ['value']);
        $this->assertSame(['value'], $response->getLines());
        $this->assertInstanceOf('RrdCached\\Client', \RrdCached\Client::fromEndpoint(timeout: 0.5, endpoint: 'tcp://localhost:42217'));
    }
}
