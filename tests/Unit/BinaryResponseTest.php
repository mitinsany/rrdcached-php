<?php

declare(strict_types=1);

namespace RrdCached\Tests;

use RrdCached\Client;
use RrdCached\ResponseReader;

require_once dirname(__DIR__).'/Support/ScriptedTransport.php';

class BinaryResponseTest extends TestCase
{
    private function header(string $endian): array
    {
        return ["6 Success\n", "FlushVersion: 1\n", "Start: 1700000000\n", "End: 1700000120\n",
            "Step: 60\n", "DSCount: 1\n", "DSName-value: BinaryData 2 8 ".$endian."\n"];
    }

    public function testDecodesBothEndianFormatsWithoutConsumingNextResponse(): void
    {
        foreach (['LITTLE' => '000000000000f03f0a0000000000f03f', 'BIG' => '3ff00000000000003ff000000000000a'] as $endian => $hex) {
            $lines = array_merge($this->header($endian), ["0 next\n"]);
            $bytes = hex2bin($hex)."\n";
            $reader = new ResponseReader();
            $response = $reader->readBinary(function () use (&$lines) { return array_shift($lines); }, function ($length) use (&$bytes) {
                $value = substr($bytes, 0, $length); $bytes = substr($bytes, $length); return $value;
            });
            $this->assertSame(['value' => [1.0, 1.0000000000000022]], $response->getDataSets());
            $this->assertSame('next', $reader->read(function () use (&$lines) { return array_shift($lines); })->getMessage());
            $this->assertSame('', $bytes);
        }
    }

    public function testRejectsInvalidBinaryFramingAndUnboundedCounts(): void
    {
        $cases = [];
        foreach ([0, 4, 5, 6] as $index) {
            $lines = $this->header('LITTLE');
            $lines[$index] = [0 => "7 wrong count\n", 4 => "Step: 0\n", 5 => "DSCount: 2\n", 6 => "DSName-value: BinaryData 99999999999 8 LITTLE\n"][$index];
            $cases[] = [$lines, str_repeat("\0", 16)."\n"];
        }
        $cases[] = [$this->header('LITTLE'), "short\n"];
        $cases[] = [$this->header('LITTLE'), str_repeat("\0", 16).'x'];
        foreach ($cases as $case) {
            list($lines, $bytes) = $case;
            $this->assertThrows('RrdCached\\Exception\\ProtocolException', function () use (&$lines, &$bytes) {
                (new ResponseReader())->readBinary(function () use (&$lines) { return array_shift($lines); }, function ($length) use (&$bytes) {
                    $value = substr($bytes, 0, $length); $bytes = substr($bytes, $length); return $value;
                });
            });
        }
    }

    public function testBinaryServerRejectionPreservesConnectionForNextRequest(): void
    {
        $transport = new ScriptedTransport(["-1 no such file\n", "0 next\n"]);
        $client = new Client($transport);
        $client->connect();
        $this->assertThrows('RrdCached\\Exception\\ServerException', function () use ($client) { $client->fetchBin('x'); });
        $this->assertSame('next', $client->stats()->getMessage());
        $this->assertSame(["FETCHBIN x AVERAGE\n", "STATS\n"], $transport->writes);
    }

    public function testDuplicateSourcesAreRejectedEvenWithCompletePayloads(): void
    {
        $lines = $this->header('LITTLE');
        $lines[0] = "7 Success\n";
        $lines[5] = "DSCount: 2\n";
        $lines[] = $lines[6];
        $bytes = str_repeat(str_repeat("\0", 16)."\n", 2);
        $this->assertThrows('RrdCached\\Exception\\ProtocolException', function () use (&$lines, &$bytes) {
            (new ResponseReader())->readBinary(function () use (&$lines) { return array_shift($lines); }, function ($length) use (&$bytes) {
                $value = substr($bytes, 0, $length); $bytes = substr($bytes, $length); return $value;
            });
        });
    }

    public function testNanValuesArePreserved(): void
    {
        $lines = $this->header('LITTLE');
        $bytes = hex2bin('000000000000f87f000000000000f03f')."\n";
        $response = (new ResponseReader())->readBinary(function () use (&$lines) { return array_shift($lines); }, function ($length) use (&$bytes) {
            $value = substr($bytes, 0, $length); $bytes = substr($bytes, $length); return $value;
        });
        $data = $response->getDataSets();
        $this->assertTrue(is_nan($data['value'][0]));
        $this->assertSame(1.0, $data['value'][1]);
    }

    public function testMetadataAndDescriptorsShareTheAggregateResponseBudget(): void
    {
        $output = [];
        exec(escapeshellarg(PHP_BINARY).' -d memory_limit=512M '.escapeshellarg(dirname(__DIR__).'/Support/binary-budget.php').' 2>&1', $output, $status);
        $this->assertSame(0, $status, implode("\n", $output));
    }

}
