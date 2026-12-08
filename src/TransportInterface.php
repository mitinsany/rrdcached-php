<?php

namespace RrdCached;

interface TransportInterface
{
    public function connect();
    public function close();
    public function isConnected();
    public function writeAll($bytes);
    public function readLine();
    public function readBytes($length);
}
