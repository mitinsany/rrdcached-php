<?php

namespace RrdCached;

use RrdCached\Exception\TransportException;

/** Blocking TCP/Unix stream with bounded reads and complete writes. */
class StreamTransport implements TransportInterface
{
    private $endpoint;
    private $timeout;
    /** @var resource|null */
    private $stream;
    private $buffer = '';

    public function __construct($endpoint = 'unix:///var/run/rrdcached.sock', $timeout = 5.0)
    {
        $tcp = is_string($endpoint)
            && preg_match('~\Atcp://(?:\[[0-9a-fA-F:.]+(?:%[a-zA-Z0-9_.-]+)?\]|[^:/\s]+):([0-9]{1,5})\z~', $endpoint, $match)
            && (int) $match[1] > 0 && (int) $match[1] <= 65535;
        $unix = is_string($endpoint) && strpos($endpoint, 'unix:///') === 0 && strlen($endpoint) > 8;
        if ((!$tcp && !$unix) || strpbrk($endpoint, "\r\n\0") !== false) {
            throw new \InvalidArgumentException('Expected tcp://host:port or unix:///absolute/path');
        }
        if ((!is_int($timeout) && !is_float($timeout)) || !is_finite($timeout)
            || $timeout <= 0 || $timeout > 2147483647) {
            throw new \InvalidArgumentException('Timeout must be finite, positive and at most 2147483647 seconds');
        }
        $this->endpoint = $endpoint;
        $this->timeout = $timeout;
    }

    public function connect()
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

    public function close()
    {
        if (is_resource($this->stream)) { fclose($this->stream); }
        $this->stream = null;
        $this->buffer = '';
    }

    public function __destruct() { $this->close(); }

    public function isConnected() { return is_resource($this->stream); }

    public function writeAll($bytes)
    {
        $this->requireConnection();
        if (!is_string($bytes)) { throw new \InvalidArgumentException('Expected string bytes'); }
        $length = strlen($bytes);
        $offset = 0;
        try {
            while ($offset < $length) {
                $written = @fwrite($this->stream, substr($bytes, $offset));
                $meta = stream_get_meta_data($this->stream);
                if (!empty($meta['timed_out'])) { $this->fail('Write timed out'); }
                if ($written === false || $written === 0) { $this->fail('Write failed or made no progress'); }
                $offset += $written;
            }
        } catch (\Exception $e) {
            $this->close();
            throw $e;
        } catch (\Throwable $e) {
            $this->close();
            throw $e;
        }
    }

    public function readLine()
    {
        $this->requireConnection();
        while (true) {
            $newline = strpos($this->buffer, "\n");
            if ($newline !== false) {
                if ($newline >= 1048576) { $this->fail('Response line exceeds 1 MiB'); }
                $line = substr($this->buffer, 0, $newline + 1);
                $this->buffer = (string) substr($this->buffer, $newline + 1);
                return $line;
            }
            if (strlen($this->buffer) >= 1048576) { $this->fail('Response line exceeds 1 MiB'); }
            $this->buffer .= $this->readChunk(8192);
        }
    }

    public function readBytes($length)
    {
        $this->requireConnection();
        if (!is_int($length) || $length < 0 || $length > 67108864) {
            throw new \InvalidArgumentException('Byte length must be an integer from 0 to 64 MiB');
        }
        while (strlen($this->buffer) < $length) {
            $this->buffer .= $this->readChunk(min(8192, $length - strlen($this->buffer)));
        }
        $bytes = (string) substr($this->buffer, 0, $length);
        $this->buffer = (string) substr($this->buffer, $length);
        return $bytes;
    }

    private function readChunk($length)
    {
        try {
            $chunk = @fread($this->stream, $length);
            $meta = stream_get_meta_data($this->stream);
            if (!empty($meta['timed_out'])) { $this->fail('Read timed out'); }
            if ($chunk === false || $chunk === '') { $this->fail('Unexpected EOF or failed read'); }
            return $chunk;
        } catch (\Exception $e) {
            $this->close();
            throw $e;
        } catch (\Throwable $e) {
            $this->close();
            throw $e;
        }
    }

    private function requireConnection()
    {
        if (!$this->isConnected()) { throw new TransportException('Transport is not connected'); }
    }

    private function fail($message)
    {
        $this->close();
        throw new TransportException($message.' ('.$this->endpoint.')');
    }
}
