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

    public function testRawCreateAlwaysStartsWithStandaloneNoOverwrite()
    {
        $command = new Command('CREATE', ['x', 'DS:value:GAUGE:600:U:U', 'RRA:AVERAGE:0.5:1:10']);
        $this->assertSame("CREATE x -O DS:value:GAUGE:600:U:U RRA:AVERAGE:0.5:1:10\n", $command->toWire());
    }


    public function testCreateOptionOperandCannotSuppressNoOverwrite()
    {
        $command = Command::create('x', ['-r', '-O', 'DS:value:GAUGE:600:U:U']);
        $this->assertSame("CREATE x -O -r -O DS:value:GAUGE:600:U:U\n", $command->toWire());
    }


    public function testValidatedCommandDoesNotRetainCallerOwnedReferences()
    {
        $filename = 'before.rrd';
        $arguments = [&$filename, '1700000000:1'];
        $command = new Command('UPDATE', $arguments);
        $filename = "after.rrd\nQUIT";
        $this->assertSame("UPDATE before.rrd 1700000000:1\n", $command->toWire());
    }

}
