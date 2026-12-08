<?php

declare(strict_types=1);

namespace RrdCached\Tests;

abstract class TestCase extends \PHPUnit\Framework\TestCase
{
    protected function assertThrows($class, $operation)
    {
        try {
            $operation();
        } catch (\Exception $e) {
            $this->assertInstanceOf($class, $e);
            return $e;
        } catch (\Throwable $e) {
            $this->assertInstanceOf($class, $e);
            return $e;
        }
        $this->fail('Expected exception '.$class);
    }
}
