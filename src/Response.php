<?php

namespace RrdCached;

class Response
{
    private $code;
    private $message;
    private $lines;

    public function __construct($code, $message, array $lines = [])
    {
        $this->code = $code;
        $this->message = $message;
        $this->lines = $lines;
    }

    public function getCode() { return $this->code; }
    public function getMessage() { return $this->message; }
    public function getLines() { return $this->lines; }
    public function isSuccess() { return $this->code >= 0; }
}
