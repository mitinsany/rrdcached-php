<?php

declare(strict_types=1);

namespace RrdCached;

class Response
{
    public function __construct(
        private int $code,
        private string $message,
        private array $lines = [],
        private array $dataSets = []
    ) {}

    public function getCode(): int { return $this->code; }
    public function getMessage(): string { return $this->message; }
    public function getLines(): array { return $this->lines; }
    /** Decoded FETCHBIN values, keyed by data source name. */
    public function getDataSets(): array { return $this->dataSets; }
    public function isSuccess(): bool { return $this->code >= 0; }
}
