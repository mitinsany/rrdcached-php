<?php

declare(strict_types=1);

namespace RrdCached;

/** Errors are keyed by the daemon's one-based command numbers. */
final readonly class BatchResult
{
    public function __construct(public array $errors) {}
    public function isSuccess(): bool { return count($this->errors) === 0; }
    public function getErrors(): array { return $this->errors; }
}
