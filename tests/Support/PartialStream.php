<?php

declare(strict_types=1);

namespace RrdCached\Tests;

/** Deterministic stream I/O boundary, not a replacement for StreamTransport. */
class PartialStream
{
    public $context;
    public static $limit;
    public static $written;
    public static $throw = false;
    public static $calls = 0;
    public function stream_open($path, $mode, $options, &$openedPath) { return true; }
    public function stream_write($data)
    {
        if (self::$throw === 'error') { throw new \Error('I/O callback failed'); }
        if (self::$throw) { throw new \RuntimeException('I/O callback failed'); }
        // Force fwrite itself to return a short write: PHP otherwise keeps
        // calling stream_write internally until the whole input is consumed.
        if (self::$limit > 0 && ++self::$calls % 2 === 0) { return 0; }
        $chunk = substr($data, 0, self::$limit);
        self::$written .= $chunk;
        return strlen($chunk);
    }
    public function stream_eof() { return false; }
    public function stream_read($length) { if (self::$throw === 'error') { throw new \Error('I/O callback failed'); } throw new \RuntimeException('I/O callback failed'); }
    public function stream_stat() { return []; }
    public function stream_set_option($option, $arg1, $arg2) { return true; }
    public function stream_close() {}
}
