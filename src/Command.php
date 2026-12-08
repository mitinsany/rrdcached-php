<?php

namespace RrdCached;

/** A validated protocol command, independent of a connection. */
class Command
{
    private $name;
    private $arguments;

    public function __construct($name, array $arguments = [])
    {
        $names = ['HELP', 'STATS', 'CREATE', 'UPDATE', 'FLUSH', 'FLUSHALL',
            'PENDING', 'FORGET', 'QUEUE', 'FETCH', 'INFO', 'FIRST', 'LAST', 'QUIT'];
        if (!is_string($name) || !in_array(strtoupper($name), $names, true)) {
            throw new \InvalidArgumentException('Unsupported command name');
        }
        foreach ($arguments as $argument) {
            if ((!is_string($argument) && !is_int($argument)) || (string) $argument === ''
                || strpbrk((string) $argument, "\r\n\0") !== false) {
                throw new \InvalidArgumentException('Arguments must be nonempty strings or integers without CR, LF or NUL');
            }
        }
        $this->name = strtoupper($name);
        $this->arguments = array_values($arguments);
    }

    public function getName()
    {
        return $this->name;
    }

    public function toWire()
    {
        $tokens = [$this->name];
        foreach ($this->arguments as $argument) {
            $tokens[] = str_replace(['\\', ' '], ['\\\\', '\\ '], (string) $argument);
        }
        return implode(' ', $tokens)."\n";
    }

    public function isBatchAllowed()
    {
        return in_array($this->name, ['CREATE', 'UPDATE', 'FLUSH', 'FORGET'], true);
    }
}
