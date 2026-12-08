<?php

declare(strict_types=1);

namespace RrdCached;

use RrdCached\Exception\ProtocolException;

/** Reads bounded text responses and exact FETCHBIN records separately. */
class ResponseReader
{
    public function read(callable $readLine): Response
    {
        list($code, $message, $size) = $this->status($readLine);
        $lines = [];
        for ($i = 0; $i < $code; ++$i) {
            $line = $readLine();
            if (!is_string($line) || substr($line, -1) !== "\n") {
                throw new ProtocolException('Truncated response payload');
            }
            $this->charge($size, strlen($line));
            $lines[] = substr($line, 0, -1);
        }
        return new Response($code, $message, $lines);
    }

    public function readBinary(callable $readLine, callable $readBytes): Response
    {
        list($code, $message, $size) = $this->status($readLine);
        if ($code < 0) { return new Response($code, $message); }
        $metadata = [];
        $lines = [];
        foreach (['FlushVersion', 'Start', 'End', 'Step', 'DSCount'] as $key) {
            $line = $readLine();
            if (!is_string($line)) { throw new ProtocolException('Truncated FETCHBIN header'); }
            $this->charge($size, strlen($line));
            if (!preg_match('/\A'.$key.': ([0-9]+)\n\z/D', $line, $match)) {
                throw new ProtocolException('Invalid FETCHBIN metadata: '.$key);
            }
            $metadata[$key] = $this->unsigned($match[1]);
            $lines[] = substr($line, 0, -1);
        }
        if ($metadata['FlushVersion'] !== 1 || $metadata['Step'] < 1
            || $metadata['End'] < $metadata['Start'] || $metadata['DSCount'] < 1
            || $metadata['DSCount'] > 4096 || $code !== $metadata['DSCount'] + 5) {
            throw new ProtocolException('Invalid FETCHBIN dimensions or version');
        }
        $range = $metadata['End'] - $metadata['Start'];
        if ($range % $metadata['Step'] !== 0) { throw new ProtocolException('Invalid FETCHBIN time range'); }
        $rows = intdiv($range, $metadata['Step']);
        $cells = 0;
        $dataSets = [];
        for ($i = 0; $i < $metadata['DSCount']; ++$i) {
            $line = $readLine();
            if (!is_string($line)) { throw new ProtocolException('Truncated FETCHBIN header'); }
            $this->charge($size, strlen($line));
            if (!preg_match('/\ADSName-([^:\r\n]+): BinaryData ([0-9]+) ([0-9]+) (BIG|LITTLE)\n\z/D', $line, $match)) {
                throw new ProtocolException('Invalid FETCHBIN data source descriptor');
            }
            $name = $match[1];
            $count = $this->unsigned($match[2]);
            $recordSize = $this->unsigned($match[3]);
            if ($count !== $rows || $recordSize !== 8 || isset($dataSets[$name]) || $count > 1000000 - $cells) {
                throw new ProtocolException('Invalid or oversized FETCHBIN records');
            }
            $cells += $count;
            $this->charge($size, $count * 8 + 1);
            $payload = $readBytes($count * 8);
            if (!is_string($payload) || strlen($payload) !== $count * 8 || $readBytes(1) !== "\n") {
                throw new ProtocolException('Truncated FETCHBIN payload or missing terminator');
            }
            $dataSets[$name] = $count === 0 ? [] : array_values(unpack($match[4] === 'BIG' ? 'd>*' : 'd<*', $payload));
            $lines[] = substr($line, 0, -1);
        }
        return new Response($code, $message, $lines, $dataSets);
    }

    private function status(callable $readLine): array
    {
        $status = $readLine();
        if (!is_string($status)) { throw new ProtocolException('Truncated response status'); }
        $size = 0;
        $this->charge($size, strlen($status));
        if (!preg_match('/^(-?[0-9]{1,9}) +([^\r\n]*)\n$/D', $status, $match)) {
            throw new ProtocolException('Invalid or truncated response status');
        }
        $code = (int) $match[1];
        if ($code > 100000) { throw new ProtocolException('Response advertises too many lines'); }
        return [$code, $match[2], $size];
    }

    private function charge(int &$size, int $bytes): void
    {
        if ($bytes > 67108864 - $size) { throw new ProtocolException('Response exceeds 64 MiB'); }
        $size += $bytes;
    }

    private function unsigned(string $digits): int
    {
        $value = ltrim($digits, '0');
        if ($value === '') { return 0; }
        $max = (string) PHP_INT_MAX;
        if (strlen($value) > strlen($max) || (strlen($value) === strlen($max) && strcmp($value, $max) > 0)) {
            throw new ProtocolException('FETCHBIN integer overflow');
        }
        return (int) $value;
    }
}
