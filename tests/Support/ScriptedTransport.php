<?php

declare(strict_types=1);

namespace RrdCached\Tests;

use RrdCached\Exception\TransportException;
use RrdCached\TransportInterface;

class ScriptedTransport implements TransportInterface
{
    public $writes = [];
    public $errorOnWrite = false;
    public $lines;
    private $connected = false;

    public function __construct(array $lines) { $this->lines = $lines; }
    #[\Override]
    public function connect(): void { $this->connected = true; }
    #[\Override]
    public function close(): void { $this->connected = false; }
    #[\Override]
    public function isConnected(): bool { return $this->connected; }
    #[\Override]
    public function beginOperation(): void {}
    #[\Override]
    public function endOperation(): void {}
    #[\Override]
    public function writeAll(string $bytes): void
    {
        if (!$this->connected) { throw new TransportException('Not connected'); }
        if ($this->errorOnWrite) { $this->writes[] = substr($bytes, 0, 2); throw new \Error('partial write'); }
        $this->writes[] = $bytes;
    }
    #[\Override]
    public function readLine(): string
    {
        if (!$this->connected || !$this->lines) { throw new TransportException('No response available'); }
        return array_shift($this->lines);
    }
    #[\Override]
    public function readBytes(int $length): string { throw new \LogicException('Binary reads not scripted'); }
}
