<?php

declare(strict_types=1);

namespace RrdCached\Tests;

use RrdCached\StreamTransport;

class StreamTransportTest extends TestCase
{
    private function peer($timeout = 0.05)
    {
        $server = stream_socket_server('tcp://127.0.0.1:0', $errno, $error);
        $this->assertTrue(is_resource($server), $error);
        $transport = new StreamTransport('tcp://'.stream_socket_get_name($server, false), $timeout);
        $transport->connect();
        $peer = stream_socket_accept($server, 1);
        fclose($server);
        return [$transport, $peer];
    }

    public function testConnectCloseAndReconnect()
    {
        $server = stream_socket_server('tcp://127.0.0.1:0', $errno, $error);
        $transport = new StreamTransport('tcp://'.stream_socket_get_name($server, false), 0.1);
        $this->assertFalse($transport->isConnected());
        for ($i = 0; $i < 2; ++$i) {
            $transport->connect();
            $transport->connect();
            $peer = stream_socket_accept($server, 1);
            $this->assertTrue($transport->isConnected());
            $transport->close();
            $transport->close();
            $this->assertFalse($transport->isConnected());
            fclose($peer);
        }
        fclose($server);
    }

    public function testReadsFragmentedAndLongLines()
    {
        list($transport, $peer) = $this->peer();
        fwrite($peer, "first\n".str_repeat('a', 12000)."\nlast\nbytes");
        $this->assertSame("first\n", $transport->readLine());
        $this->assertSame(str_repeat('a', 12000)."\n", $transport->readLine());
        $this->assertSame("last\n", $transport->readLine());
        $this->assertSame('by', $transport->readBytes(2));
        $this->assertSame('tes', $transport->readBytes(3));
        $this->assertSame('', $transport->readBytes(0));
        $transport->close();
        fclose($peer);
    }

    public function testWritesCompletePayload()
    {
        list($transport, $peer) = $this->peer();
        $bytes = str_repeat('x', 15000)."\n";
        $transport->writeAll($bytes);
        stream_set_timeout($peer, 1);
        $actual = '';
        while (strlen($actual) < strlen($bytes)) {
            $chunk = fread($peer, strlen($bytes) - strlen($actual));
            if ($chunk === '' || $chunk === false) { break; }
            $actual .= $chunk;
        }
        $this->assertSame($bytes, $actual);
        $transport->close();
        fclose($peer);
    }

    public function testRejectsDisconnectedAccess()
    {
        $transport = new StreamTransport('tcp://127.0.0.1:1');
        $this->assertThrows('RrdCached\\Exception\\TransportException', function () use ($transport) { $transport->readLine(); });
        $this->assertThrows('RrdCached\\Exception\\TransportException', function () use ($transport) { $transport->writeAll("x\n"); });
    }

    public function testTimeoutAndPrematureEofCloseConnection()
    {
        list($transport, $peer) = $this->peer();
        $e = $this->assertThrows('RrdCached\\Exception\\TransportException', function () use ($transport) { $transport->readLine(); });
        $this->assertTrue(stripos($e->getMessage(), 'timed out') !== false);
        $this->assertFalse($transport->isConnected());
        fclose($peer);

        list($transport, $peer) = $this->peer();
        fwrite($peer, 'truncated');
        fclose($peer);
        $this->assertThrows('RrdCached\\Exception\\TransportException', function () use ($transport) { $transport->readLine(); });
        $this->assertFalse($transport->isConnected());
    }

    public function testRejectsInvalidEndpointsAndTimeouts()
    {
        foreach (['http://example.com', 'tcp://localhost', 'unix://', "unix:///bad\0path"] as $endpoint) {
            $this->assertThrows('InvalidArgumentException', function () use ($endpoint) { new StreamTransport($endpoint); });
        }
        foreach ([0, -1, INF, NAN] as $timeout) {
            $this->assertThrows('InvalidArgumentException', function () use ($timeout) { new StreamTransport('tcp://localhost:1234', $timeout); });
        }
        foreach (['2', null] as $timeout) {
            $this->assertThrows('TypeError', function () use ($timeout) { new StreamTransport('tcp://localhost:1234', $timeout); });
        }
    }

    public function testNamedAndNumericIpv6ScopesAreValidEndpointForms()
    {
        foreach (['tcp://[fe80::1%eth0]:42217', 'tcp://[fe80::1%2]:42217', 'tcp://[::1]:42217'] as $endpoint) {
            $transport = new StreamTransport($endpoint);
            $this->assertFalse($transport->isConnected());
        }
    }

    public function testConnectionFailureIsContextualAndDoesNotReplaceErrorHandler()
    {
        $handler = function () { return false; };
        set_error_handler($handler);
        $transport = new StreamTransport('unix:///tmp/rrdcached-nonexistent-'.uniqid().'.sock', 0.01);
        $e = $this->assertThrows('RrdCached\\Exception\\TransportException', function () use ($transport) { $transport->connect(); });
        $previous = set_error_handler($handler);
        restore_error_handler();
        restore_error_handler();
        $this->assertSame($handler, $previous);
        $this->assertTrue(strpos($e->getMessage(), 'unix:///tmp/') !== false);
        $this->assertFalse($transport->isConnected());
    }

    public function testZeroProgressWriteFailsAndPartialWritesAreCompleted()
    {
        require_once dirname(__DIR__).'/Support/PartialStream.php';
        stream_wrapper_register('rrdtest', 'RrdCached\\Tests\\PartialStream');
        foreach ([0, 2] as $limit) {
            PartialStream::$limit = $limit;
            PartialStream::$written = '';
            PartialStream::$calls = 0;
            $transport = new StreamTransport('tcp://localhost:1234');
            $stream = fopen('rrdtest://test', 'r+');
            $property = new \ReflectionProperty('RrdCached\\StreamTransport', 'stream');
            if (PHP_VERSION_ID < 80100) { $property->setAccessible(true); }
            $property->setValue($transport, $stream);
            if ($limit === 0) {
                $this->assertThrows('RrdCached\\Exception\\TransportException', function () use ($transport) { $transport->writeAll('abcdef'); });
                $this->assertFalse($transport->isConnected());
            } else {
                $transport->writeAll('abcdef');
                $this->assertSame('abcdef', PartialStream::$written);
            }
            $transport->close();
        }
        stream_wrapper_unregister('rrdtest');
    }

    public function testUnexpectedWriteExceptionClosesConnection()
    {
        require_once dirname(__DIR__).'/Support/PartialStream.php';
        stream_wrapper_register('rrdthrow', 'RrdCached\\Tests\\PartialStream');
        $failures = class_exists('Error') ? [true, 'error'] : [true];
        foreach ($failures as $failure) {
            PartialStream::$throw = $failure;
            foreach (['writeAll', 'readLine'] as $operation) {
                $transport = new StreamTransport('tcp://localhost:1234');
                $property = new \ReflectionProperty('RrdCached\\StreamTransport', 'stream');
                if (PHP_VERSION_ID < 80100) { $property->setAccessible(true); }
                $property->setValue($transport, fopen('rrdthrow://test', 'r+'));
                $e = $this->assertThrows($failure === 'error' ? 'Error' : 'RuntimeException', function () use ($transport, $operation) { $transport->$operation('x'); });
                $this->assertSame('I/O callback failed', $e->getMessage());
                $this->assertFalse($transport->isConnected());
            }
        }
        PartialStream::$throw = false;
        stream_wrapper_unregister('rrdthrow');
    }

    public function testSlowDripCannotExtendLineDeadline(): void { $this->assertDripDeadline('line'); }

    public function testSlowDripCannotExtendResponseDeadline(): void { $this->assertDripDeadline('response'); }

    public function testNativeDurationControlsFractionalDeadline(): void
    {
        $this->assertDripDeadline('line', \Time\Duration::fromMilliseconds(50));
        $this->assertInstanceOf('RrdCached\\Client', \RrdCached\Client::fromEndpoint(
            'tcp://localhost:42217', \Time\Duration::fromMilliseconds(250)));
    }

    public function testRejectsNonpositiveAndOversizedNativeDurations(): void
    {
        foreach ([\Time\Duration::fromSeconds(0), \Time\Duration::fromMilliseconds(10)->negate(),
            \Time\Duration::fromSeconds(2147483647, 1)] as $timeout) {
            $this->assertThrows('InvalidArgumentException', function () use ($timeout) {
                new StreamTransport('tcp://localhost:42217', $timeout);
            });
        }
    }

    private function assertDripDeadline(string $mode, float|\Time\Duration $timeout = 0.1): void
    {
            $process = proc_open(escapeshellarg(PHP_BINARY).' '.escapeshellarg(dirname(__DIR__).'/Support/drip-peer.php').' '.$mode,
                [0 => ['pipe', 'r'], 1 => ['pipe', 'w'], 2 => ['pipe', 'w']], $pipes);
            try {
                $address = trim(fgets($pipes[1]));
                $transport = new StreamTransport('tcp://'.$address, $timeout);
                $transport->connect();
                $client = new \RrdCached\Client($transport);
                $e = $this->assertThrows('RrdCached\\Exception\\TransportException', function () use ($mode, $transport, $client) {
                    if ($mode === 'line') { $transport->readLine(); }
                    else { $client->stats(); }
                });
                $this->assertTrue(stripos($e->getMessage(), 'timed out') !== false);
                $this->assertFalse($transport->isConnected());
            } finally {
                proc_terminate($process);
                foreach ($pipes as $pipe) { fclose($pipe); }
                proc_close($process);
            }
    }
}
