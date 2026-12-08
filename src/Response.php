<?php

declare(strict_types=1);

namespace RrdCached;

class Response
{
    private $code;
    private $message;
    private $lines;

    public function __construct(int $code, string $message, array $lines = [])
    {
        $this->code = $code;
        $this->message = $message;
        $this->lines = $lines;
    }

    public function getCode(): int { return $this->code; }
    public function getMessage(): string { return $this->message; }
    public function getLines(): array { return $this->lines; }
    public function isSuccess(): bool { return $this->code >= 0; }
}
