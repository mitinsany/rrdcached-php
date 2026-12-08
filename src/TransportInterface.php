<?php

declare(strict_types=1);

namespace RrdCached;

interface TransportInterface
{
    public function connect(): void;
    public function close(): void;
    public function isConnected(): bool;
    /** Nested groups share a single monotonic I/O deadline. */
    public function beginOperation(): void;
    public function endOperation(): void;
    public function writeAll(string $bytes): void;
    public function readLine(): string;
    public function readBytes(int $length): string;
}
