<?php

declare(strict_types=1);

namespace RrdCached;

use RrdCached\Exception\TransportException;

/** Blocking TCP/Unix stream with bounded reads and complete writes. */
class StreamTransport implements TransportInterface
{
    private readonly string $endpoint;
    private readonly float $timeout;
    /** @var resource|null */
    private mixed $stream = null;
    private string $buffer = '';
    private ?float $deadline = null;
    private int $operationDepth = 0;

    public function __construct(string $endpoint = 'unix:///var/run/rrdcached.sock', float|\Time\Duration $timeout = 5.0)
    {
        $tcp = preg_match('~\Atcp://(?:\[[0-9a-fA-F:.]+(?:%[a-zA-Z0-9_.-]+)?\]|[^:/\s]+):([0-9]{1,5})\z~', $endpoint, $match)
            && (int) $match[1] > 0 && (int) $match[1] <= 65535;
        $unix = strpos($endpoint, 'unix:///') === 0 && strlen($endpoint) > 8;
        if ((!$tcp && !$unix) || strpbrk($endpoint, "\r\n\0") !== false) {
            throw new \InvalidArgumentException('Expected tcp://host:port or unix:///absolute/path');
        }
        if ($timeout instanceof \Time\Duration) {
            if ($timeout->negative || ($timeout->seconds === 0 && $timeout->nanoseconds === 0)
                || $timeout->seconds > 2147483647 || ($timeout->seconds === 2147483647 && $timeout->nanoseconds > 0)) {
                throw new \InvalidArgumentException('Duration must be positive and at most 2147483647 seconds');
            }
            $timeout = $timeout->seconds + $timeout->nanoseconds / 1000000000;
        }
        if (!is_finite($timeout)
            || $timeout <= 0 || $timeout > 2147483647) {
            throw new \InvalidArgumentException('Timeout must be finite, positive and at most 2147483647 seconds');
        }
        $this->endpoint = $endpoint;
        $this->timeout = $timeout;
    }

    #[\Override]
    public function connect(): void
    {
        if ($this->isConnected()) { return; }
        $stream = @stream_socket_client($this->endpoint, $errno, $error, $this->timeout, STREAM_CLIENT_CONNECT);
        if ($stream === false) {
            throw new TransportException('Cannot connect to '.$this->endpoint.': '.$error, $errno);
        }
        $this->stream = $stream;
        $seconds = (int) $this->timeout;
        $microseconds = (int) ceil(($this->timeout - $seconds) * 1000000);
        if ($microseconds === 1000000) { ++$seconds; $microseconds = 0; }
        if (!stream_set_timeout($stream, $seconds, $microseconds) || !stream_set_blocking($stream, true)) {
            $this->fail('Cannot configure stream');
        }
    }

    #[\Override]
    public function close(): void
    {
        if (is_resource($this->stream)) { fclose($this->stream); }
        $this->stream = null;
        $this->buffer = '';
        $this->deadline = null;
        $this->operationDepth = 0;
    }

    public function __destruct() { $this->close(); }

    #[\Override]
    public function isConnected(): bool { return is_resource($this->stream); }

    #[\Override]
    public function beginOperation(): void
    {
        $this->requireConnection();
        if ($this->operationDepth === 0) { $this->deadline = hrtime(true) + $this->timeout * 1000000000; }
        ++$this->operationDepth;
    }

    #[\Override]
    public function endOperation(): void
    {
        if ($this->operationDepth > 0) { --$this->operationDepth; }
        if ($this->operationDepth === 0) { $this->deadline = null; }
    }

    #[\Override]
    public function writeAll(string $bytes): void
    {
        $this->requireConnection();
        $length = strlen($bytes);
        $offset = 0;
        $this->beginOperation();
        $complete = false;
        try {
            while ($offset < $length) {
                $this->applyDeadline();
                $written = @fwrite($this->stream, substr($bytes, $offset));
                $meta = stream_get_meta_data($this->stream);
                if (!empty($meta['timed_out'])) { $this->fail('Write timed out'); }
                if ($written === false || $written === 0) { $this->fail('Write failed or made no progress'); }
                $offset += $written;
            }
            $complete = true;
        } finally {
            if (!$complete) { $this->close(); }
            $this->endOperation();
        }
    }

    #[\Override]
    public function readLine(): string
    {
        $this->beginOperation();
        $complete = false;
        try {
            $this->applyDeadline();
            while (true) {
                $newline = strpos($this->buffer, "\n");
                if ($newline !== false) {
                    if ($newline >= 1048576) { $this->fail('Response line exceeds 1 MiB'); }
                    $line = substr($this->buffer, 0, $newline + 1);
                    $this->buffer = (string) substr($this->buffer, $newline + 1);
                    $complete = true;
                    return $line;
                }
                if (strlen($this->buffer) >= 1048576) { $this->fail('Response line exceeds 1 MiB'); }
                $this->buffer .= $this->readChunk(8192);
            }
        } finally {
            if (!$complete) { $this->close(); }
            $this->endOperation();
        }
    }

    #[\Override]
    public function readBytes(int $length): string
    {
        $this->requireConnection();
        if ($length < 0 || $length > 67108864) {
            throw new \InvalidArgumentException('Byte length must be an integer from 0 to 64 MiB');
        }
        $this->beginOperation();
        $complete = false;
        try {
            $this->applyDeadline();
            while (strlen($this->buffer) < $length) {
                $this->buffer .= $this->readChunk(min(8192, $length - strlen($this->buffer)));
            }
            $bytes = (string) substr($this->buffer, 0, $length);
            $this->buffer = (string) substr($this->buffer, $length);
            $complete = true;
            return $bytes;
        } finally {
            if (!$complete) { $this->close(); }
            $this->endOperation();
        }
    }

    private function readChunk(int $length): string
    {
        $complete = false;
        try {
            $this->applyDeadline();
            $chunk = @fread($this->stream, $length);
            $meta = stream_get_meta_data($this->stream);
            if (!empty($meta['timed_out'])) { $this->fail('Read timed out'); }
            if ($chunk === false || $chunk === '') { $this->fail('Unexpected EOF or failed read'); }
            $complete = true;
            return $chunk;
        } finally {
            if (!$complete) { $this->close(); }
        }
    }

    private function requireConnection(): void
    {
        if (!$this->isConnected()) { throw new TransportException('Transport is not connected'); }
    }

    private function applyDeadline(): void
    {
        $remaining = ($this->deadline - hrtime(true)) / 1000000000;
        if ($remaining <= 0) { $this->fail('Operation timed out'); }
        $seconds = (int) $remaining;
        $microseconds = (int) ceil(($remaining - $seconds) * 1000000);
        if ($microseconds === 1000000) { ++$seconds; $microseconds = 0; }
        if (!@stream_set_timeout($this->stream, $seconds, $microseconds)) { $this->fail('Cannot configure operation timeout'); }
    }

    private function fail(string $message): never
    {
        $this->close();
        throw new TransportException($message.' ('.$this->endpoint.')');
    }
}
