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
}
