<?php

declare(strict_types=1);

namespace RrdCached;

interface TransportInterface
{
    public function connect(): void;
    public function close(): void;
    public function isConnected(): bool;
    public function writeAll(string $bytes): void;
    public function readLine(): string;
    public function readBytes(int $length): string;
}
