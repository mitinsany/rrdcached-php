<?php

declare(strict_types=1);

namespace RrdCached;

/** Errors are keyed by the daemon's one-based command numbers. */
class BatchResult
{
    private array $errors;

    public function __construct(array $errors) { $this->errors = $errors; }
    public function isSuccess(): bool { return count($this->errors) === 0; }
    public function getErrors(): array { return $this->errors; }
}
