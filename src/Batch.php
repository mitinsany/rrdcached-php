<?php

namespace RrdCached;

/** Local collection; constructing it never changes connection state. */
class Batch
{
    private $commands = [];

    public function add(Command $command)
    {
        if (!$command->isBatchAllowed()) { throw new \InvalidArgumentException('Command is not allowed in a batch'); }
        $this->commands[] = $command;
        return $this;
    }

    public function getCommands() { return $this->commands; }
}
