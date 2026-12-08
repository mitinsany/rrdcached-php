<?php

namespace RrdCached;

/** Local collection; constructing it never changes connection state. */
class Batch
{
    private $commands = [];

    public static function of(Command ...$commands)
    {
        $batch = new self();
        foreach ($commands as $command) { $batch->add($command); }
        return $batch;
    }

    public function add(Command $command)
    {
        if (!$command->isBatchAllowed()) { throw new \InvalidArgumentException('Command is not allowed in a batch'); }
        $this->commands[] = $command;
        return $this;
    }

    public function getCommands() { return $this->commands; }
}
