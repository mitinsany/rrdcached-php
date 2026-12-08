<?php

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
    public function connect() { $this->connected = true; }
    public function close() { $this->connected = false; }
    public function isConnected() { return $this->connected; }
    public function writeAll($bytes)
    {
        if (!$this->connected) { throw new TransportException('Not connected'); }
        if ($this->errorOnWrite) { $this->writes[] = substr($bytes, 0, 2); throw new \Error('partial write'); }
        $this->writes[] = $bytes;
    }
    public function readLine()
    {
        if (!$this->connected || !$this->lines) { throw new TransportException('No response available'); }
        return array_shift($this->lines);
    }
    public function readBytes($length) { throw new \LogicException('Binary reads not scripted'); }
}
