<?php

declare(strict_types=1);

namespace RrdCached;

/** A validated protocol command, independent of a connection. */
final readonly class Command
{
    /** @internal */
    private const array NAMES = ['HELP', 'STATS', 'CREATE', 'UPDATE', 'FLUSH', 'FLUSHALL',
        'PENDING', 'FORGET', 'QUEUE', 'FETCH', 'FETCHBIN', 'INFO', 'FIRST', 'LAST', 'QUIT', 'BATCH'];
    /** @internal */
    private const array BATCH_COMMANDS = ['CREATE', 'UPDATE', 'FLUSH', 'FORGET'];
    public string $name;
    public array $arguments;

    public function __construct(string $name, array $arguments = [])
    {
        self::requireList($arguments, 'Command arguments');
        if (!in_array(strtoupper($name), self::NAMES, true)) {
            throw new \InvalidArgumentException('Unsupported command name');
        }
        $snapshot = [];
        foreach ($arguments as $argument) {
            if ((!is_string($argument) && !is_int($argument)) || (string) $argument === ''
                || strpbrk((string) $argument, "\r\n\0") !== false) {
                throw new \InvalidArgumentException('Arguments must be nonempty strings or integers without CR, LF or NUL');
            }
            $snapshot[] = is_int($argument) ? (int) $argument : (string) $argument;
        }
        $this->name = strtoupper($name);
        if ($this->name === 'CREATE') {
            if (!$snapshot) { throw new \InvalidArgumentException('CREATE requires a filename'); }
            if (!isset($snapshot[1]) || $snapshot[1] !== '-O') { array_splice($snapshot, 1, 0, ['-O']); }
        }
        $this->arguments = $snapshot;
    }

    public function getName(): string
    {
        return $this->name;
    }

    public static function update(string $filename, array $samples): self
    {
        self::requireList($samples, 'Update samples');
        if (!$samples) { throw new \InvalidArgumentException('At least one update sample is required'); }
        $value = '(?:U|[+-]?(?:[0-9]+(?:\\.[0-9]*)?|\\.[0-9]+)(?:[eE][+-]?[0-9]+)?)';
        foreach ($samples as $sample) {
            if (!is_string($sample) || !preg_match('/\A[0-9]+:'.$value.'(?::'.$value.')*\z/D', $sample)) {
                throw new \InvalidArgumentException('Expected absolute-timestamp:value[:value] samples');
            }
        }
        return new self('UPDATE', array_merge([$filename], $samples));
    }

    /** Creation is deliberately non-overwriting. */
    public static function create(string $filename, array $options): self
    {
        self::requireList($options, 'Create options');
        if (!$options) { throw new \InvalidArgumentException('CREATE options are required'); }
        return new self('CREATE', array_merge([$filename], $options));
    }

    public static function fetch(string $filename, ConsolidationFunction|string $consolidation = ConsolidationFunction::AVERAGE, ?int $start = null,
        ?int $end = null, array $dataSources = [], bool $binary = false): self
    {
        self::requireList($dataSources, 'Data source filters');
        if (is_string($consolidation)) {
            $consolidation = ConsolidationFunction::tryFrom($consolidation)
                ?? throw new \InvalidArgumentException('Invalid consolidation function');
        }
        if (($start === null && ($end !== null || $dataSources)) || ($end === null && $dataSources)) {
            throw new \InvalidArgumentException('FETCH requires start/end before data source filters');
        }
        $arguments = [$filename, $consolidation->value];
        if ($start !== null) { $arguments[] = $start; }
        if ($end !== null) { $arguments[] = $end; }
        return new self($binary ? 'FETCHBIN' : 'FETCH', array_merge($arguments, $dataSources));
    }

    private static function requireList(array $values, string $label): void
    {
        if (!array_is_list($values)) { throw new \InvalidArgumentException($label.' must be a list'); }
    }

    public function toWire(): string
    {
        $tokens = [$this->name];
        foreach ($this->arguments as $argument) {
            $tokens[] = str_replace(['\\', ' '], ['\\\\', '\\ '], (string) $argument);
        }
        return implode(' ', $tokens)."\n";
    }

    public function isBatchAllowed(): bool
    {
        return in_array($this->name, self::BATCH_COMMANDS, true);
    }
}
