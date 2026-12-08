<?php

// Standalone process: bound the regression's own memory while testing a 64 MiB reply.
require __DIR__.'/../../src/RrdCachedException.php';
require __DIR__.'/../../src/Exception/ProtocolException.php';
require __DIR__.'/../../src/Response.php';
require __DIR__.'/../../src/ResponseReader.php';

$metadata = ["75 Success\n", "FlushVersion: 1\n", "Start: 0\n", "End: 1\n", "Step: 1\n", "DSCount: 70\n"];
$padding = str_repeat('a', 1040000);
$source = 0;
$payloads = 0;
try {
    $reader = new RrdCached\ResponseReader();
    $reader->readBinary(function () use (&$metadata, &$source, $padding) {
        if ($metadata) { return array_shift($metadata); }
        if (++$source > 65) { throw new LogicException('Reader exceeded the aggregate header budget'); }
        return 'DSName-source'.$source.$padding.": BinaryData 1 8 LITTLE\n";
    }, function ($length) use (&$payloads) {
        if ($length === 8) { ++$payloads; return str_repeat("\0", 8); }
        return "\n";
    });
} catch (RrdCached\Exception\ProtocolException $e) {
    if ($payloads >= 65) { fwrite(STDERR, "Payload read after budget was exceeded\n"); exit(3); }
    exit(0);
} catch (Exception $e) {
    fwrite(STDERR, $e->getMessage()."\n");
    exit(2);
}
exit(4);
