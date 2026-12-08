<?php

namespace RrdCached\Tests;

/** Deterministic stream I/O boundary, not a replacement for StreamTransport. */
class PartialStream
{
    public $context;
    public static $limit;
    public static $written;
    public function stream_open($path, $mode, $options, &$openedPath) { return true; }
    public function stream_write($data)
    {
        $chunk = substr($data, 0, self::$limit);
        self::$written .= $chunk;
        return strlen($chunk);
    }
    public function stream_eof() { return false; }
    public function stream_stat() { return []; }
    public function stream_close() {}
}
