<?php

declare(strict_types=1);

namespace RrdCached;

use RrdCached\Exception\ProtocolException;

/** Reads one complete, bounded text response, never a FETCHBIN payload. */
class ResponseReader
{
    public function read(callable $readLine): Response
    {
        $status = $readLine();
        if (!is_string($status) || !preg_match('/^(-?[0-9]{1,9}) +([^\r\n]*)\n$/D', $status, $match)) {
            throw new ProtocolException('Invalid or truncated response status');
        }
        $code = (int) $match[1];
        if ($code > 100000) {
            throw new ProtocolException('Response advertises too many lines');
        }
        $lines = [];
        $size = strlen($status);
        for ($i = 0; $i < $code; ++$i) {
            $line = $readLine();
            if (!is_string($line) || substr($line, -1) !== "\n") {
                throw new ProtocolException('Truncated response payload');
            }
            $size += strlen($line);
            if ($size > 67108864) {
                throw new ProtocolException('Response exceeds 64 MiB');
            }
            $lines[] = substr($line, 0, -1);
        }
        return new Response($code, $match[2], $lines);
    }
}
