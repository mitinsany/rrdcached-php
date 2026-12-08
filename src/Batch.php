<?php

declare(strict_types=1);

namespace RrdCached;

/** Local collection; constructing it never changes connection state. */
class Batch
{
    public private(set) array $commands = [];

    public static function of(Command ...$commands): self
    {
        return self::fromCommands($commands);
    }

    public static function fromCommands(iterable $commands): self
    {
        $batch = new self();
        foreach ($commands as $command) { $batch->add($command); }
        return $batch;
    }

    public function add(Command $command): self
    {
        if (!$command->isBatchAllowed()) { throw new \InvalidArgumentException('Command is not allowed in a batch'); }
        $this->commands[] = $command;
        return $this;
    }

    public function getCommands(): array { return $this->commands; }
}
