<?php

declare(strict_types=1);

namespace RrdCached;

use RrdCached\Exception\ProtocolException;
use RrdCached\Exception\ServerException;

/** Synchronous operations. Server errors never create or retry files implicitly. */
class Client
{
    private $transport;
    private $reader;

    public function __construct(TransportInterface $transport)
    {
        $this->transport = $transport;
        $this->reader = new ResponseReader();
    }

    public static function fromEndpoint(string $endpoint = 'unix:///var/run/rrdcached.sock', float $timeout = 5.0): self
    {
        return new self(new StreamTransport($endpoint, $timeout));
    }

    public function connect(): void { $this->transport->connect(); }
    public function close(): void { $this->transport->close(); }
    public function isConnected(): bool { return $this->transport->isConnected(); }

    public function help(?string $command = null): Response { return $this->execute(new Command('HELP', $command === null ? [] : [$command])); }
    public function stats(): Response { return $this->execute(new Command('STATS')); }
    public function queue(): Response { return $this->execute(new Command('QUEUE')); }
    public function flushAll(): Response { return $this->execute(new Command('FLUSHALL')); }
    public function pending(string $filename): Response { return $this->execute(new Command('PENDING', [$filename])); }
    public function flush(string $filename): Response { return $this->execute(new Command('FLUSH', [$filename])); }
    public function forget(string $filename): Response { return $this->execute(new Command('FORGET', [$filename])); }
    public function info(string $filename): Response { return $this->execute(new Command('INFO', [$filename])); }
    public function last(string $filename): Response { return $this->execute(new Command('LAST', [$filename])); }

    public function first(string $filename, int $rraIndex = 0): Response
    {
        if (!is_int($rraIndex) || $rraIndex < 0) { throw new \InvalidArgumentException('RRA index must be a nonnegative integer'); }
        return $this->execute(new Command('FIRST', [$filename, $rraIndex]));
    }

    public function create(string $filename, array $options): Response
    {
        return $this->execute(Command::create($filename, $options));
    }

    public function update(string $filename, array $samples): Response
    {
        return $this->execute(Command::update($filename, $samples));
    }

    public function createAndUpdate(string $filename, array $createOptions, array $samples): Response
    {
        // Validate both operations before any side effects.
        $create = Command::create($filename, $createOptions);
        $update = Command::update($filename, $samples);
        $this->execute($create);
        return $this->execute($update);
    }

    public function fetch(string $filename, string $consolidation = 'AVERAGE', ?int $start = null, ?int $end = null, array $dataSources = []): Response
    {
        $functions = ['AVERAGE', 'MIN', 'MAX', 'LAST', 'HWPREDICT', 'MHWPREDICT',
            'SEASONAL', 'DEVSEASONAL', 'DEVPREDICT', 'FAILURES'];
        if (!is_string($consolidation) || !in_array($consolidation, $functions, true)) {
            throw new \InvalidArgumentException('Invalid consolidation function');
        }
        if (($start !== null && !is_int($start)) || ($end !== null && !is_int($end))
            || ($start === null && ($end !== null || $dataSources)) || ($end === null && $dataSources)) {
            throw new \InvalidArgumentException('FETCH requires integer start/end before data source filters');
        }
        $arguments = [$filename, $consolidation];
        if ($start !== null) { $arguments[] = $start; }
        if ($end !== null) { $arguments[] = $end; }
        return $this->execute(new Command('FETCH', array_merge($arguments, array_values($dataSources))));
    }

    public function executeBatch(Batch $batch): BatchResult
    {
        $commands = $batch->getCommands();
        if (!$commands) { return new BatchResult([]); }
        $ack = $this->execute(new Command('BATCH'));
        $complete = false;
        try {
            if ($ack->getCode() !== 0) { throw new ProtocolException('Invalid BATCH acknowledgement'); }
            foreach ($commands as $command) {
                $this->transport->writeAll($command->toWire());
            }
            $this->transport->writeAll(".\n");
            $response = $this->reader->read([$this->transport, 'readLine']);
            if (!$response->isSuccess()) { throw new ServerException(new Command('BATCH'), $response); }
            $errors = [];
            $continuationFor = null;
            foreach ($response->getLines() as $line) {
                if ($line === 'Did you pass -R to the daemon?' && $continuationFor !== null) {
                    $errors[$continuationFor]['message'] .= "\n".$line;
                    $continuationFor = null;
                    continue;
                }
                $continuationFor = null;
                if (!preg_match('/\A([1-9][0-9]{0,8}) +(.+)\z/D', $line, $match)) {
                    throw new ProtocolException('Invalid BATCH error');
                }
                $number = (int) $match[1];
                if ($number > count($commands) || isset($errors[$number])) {
                    throw new ProtocolException('Invalid or duplicate BATCH command number');
                }
                $errors[$number] = ['command' => $commands[$number - 1], 'message' => $match[2]];
                if (strpos($match[2], 'No permission to recursively create:') === 0) {
                    $continuationFor = $number;
                }
            }
            $result = new BatchResult($errors);
            $complete = true;
            return $result;
        } finally {
            if (!$complete) { $this->close(); }
        }
    }

    public function quit(): void
    {
        try {
            $this->transport->writeAll("QUIT\n");
        } finally {
            $this->close();
        }
    }

    private function execute(Command $command): Response
    {
        $complete = false;
        try {
            $this->transport->writeAll($command->toWire());
            $response = $this->reader->read([$this->transport, 'readLine']);
            $complete = true;
        } finally {
            if (!$complete) { $this->close(); }
        }
        if (!$response->isSuccess()) {
            if (strpos($response->getMessage(), 'No permission to recursively create:') === 0) { $this->close(); }
            throw new ServerException($command, $response);
        }
        return $response;
    }
}
