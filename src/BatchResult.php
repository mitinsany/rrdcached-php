<?php

namespace RrdCached;

/** Errors are keyed by the daemon's one-based command numbers. */
class BatchResult
{
    private $errors;

    public function __construct(array $errors) { $this->errors = $errors; }
    public function isSuccess() { return count($this->errors) === 0; }
    public function getErrors() { return $this->errors; }
}
