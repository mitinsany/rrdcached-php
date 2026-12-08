<?php

declare(strict_types=1);

namespace RrdCached\Tests;

use RrdCached\Command;

class CommandTest extends TestCase
{
    public function testSerializesArgumentsWithoutInjection()
    {
        $command = new Command('update', ['dir/a b\\c.rrd', '1700000000:1:2']);
        $this->assertSame("UPDATE dir/a\\ b\\\\c.rrd 1700000000:1:2\n", $command->toWire());
        $this->assertSame("STATS\n", (new Command('STATS'))->toWire());
        foreach (["bad\nQUIT", "bad\r", "bad\0", ''] as $argument) {
            $this->assertThrows('InvalidArgumentException', function () use ($argument) {
                new Command('UPDATE', [$argument]);
            });
        }
    }

    public function testRejectsInvalidNamesAndNonScalarArguments()
    {
        foreach (['', '.', 'QUIT\nSTATS', 'two words', 'CUSTOM'] as $name) {
            $this->assertThrows('InvalidArgumentException', function () use ($name) {
                new Command($name);
            });
        }
        foreach ([null, true, [], new \stdClass()] as $value) {
            $this->assertThrows('InvalidArgumentException', function () use ($value) {
                new Command('HELP', [$value]);
            });
        }
    }

    public function testBatchEligibilityExcludesReadCommandsAndJournalCommands()
    {
        $this->assertTrue((new Command('UPDATE', ['x', '1700000000:1']))->isBatchAllowed());
        $this->assertFalse((new Command('STATS'))->isBatchAllowed());
        $this->assertThrows('InvalidArgumentException', function () { new Command('WROTE'); });
    }
}
