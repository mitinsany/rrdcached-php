<?php

declare(strict_types=1);

namespace RrdCached\Tests;

use RrdCached\ResponseReader;

class ResponseReaderTest extends TestCase
{
    public function testReadsExactlyAdvertisedLines()
    {
        $lines = ["2 data\n", "\n", str_repeat('x', 5000)."\n", "0 next\n"];
        $reader = new ResponseReader();
        $response = $reader->read(function () use (&$lines) { return array_shift($lines); });
        $this->assertSame(2, $response->getCode());
        $this->assertSame('data', $response->getMessage());
        $this->assertSame(['', str_repeat('x', 5000)], $response->getLines());
        $this->assertTrue($response->isSuccess());
        $next = $reader->read(function () use (&$lines) { return array_shift($lines); });
        $this->assertSame('next', $next->getMessage());
    }

    public function testNegativeStatusIsPreservedForClientHandling()
    {
        $response = (new ResponseReader())->read(function () { return "-1  No such file\n"; });
        $this->assertFalse($response->isSuccess());
        $this->assertSame(-1, $response->getCode());
        $this->assertSame('No such file', $response->getMessage());
        $this->assertSame([], $response->getLines());
    }

    public function testRejectsInvalidAndTruncatedStatus()
    {
        foreach ([null, '', "garbage\n", "1x bad\n", "0\n", "0 missing LF", "9999999999999999999999 many\n"] as $status) {
            $this->assertThrows('RrdCached\\Exception\\ProtocolException', function () use ($status) {
                (new ResponseReader())->read(function () use ($status) { return $status; });
            });
        }
        $lines = ["2 data\n", "one\n", null];
        $this->assertThrows('RrdCached\\Exception\\ProtocolException', function () use (&$lines) {
            (new ResponseReader())->read(function () use (&$lines) { return array_shift($lines); });
        });
    }
}
