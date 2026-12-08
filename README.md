# rrdcached-php

A synchronous TCP/Unix client for RRDCacheD with explicit errors and batches.
This release targets PHP 8.6; earlier tagged majors retain older PHP support. Each tagged release declares its PHP minimum; regression tests and CI verify
the supported range.

```php
use RrdCached\Client;

$client = Client::fromEndpoint('unix:///var/run/rrdcached.sock', 5.0);
// Or: tcp://127.0.0.1:42217 (IPv6: tcp://[::1]:42217).
// Explicit timeout units: Time\Duration::fromMilliseconds(250) instead of 5.0.
$client->connect();
$client->update('metrics.rrd', ['1700000000:12:24', '1700000060:13:25']);
$client->flush('metrics.rrd');
$response = $client->info('metrics.rrd');
foreach ($response->getLines() as $line) {
    echo $line, "\n";
}
$client->close();
```

Install a published tag with Composer; while reviewing an unpublished branch,
use a VCS repository pointing at this repository and its explicit dev branch.
Include `vendor/autoload.php` in your application before these examples.
Composer 2.2 supports the older PHP runtimes; current Composer can be used on
compatible newer PHP. The library itself has no runtime package dependencies.

## Responses and failures

Operations return `Response` with `getCode()`, `getMessage()`, `getLines()` and
`isSuccess()`. A positive code is a payload-line count, not a failure. Negative
daemon statuses throw `RrdCached\Exception\ServerException`, preserving the
command and response. A normal server rejection leaves the connection usable. A recursive-create
rejection with a known uncounted daemon hint closes it to avoid ambiguous framing.
Transport and invalid-protocol failures close it; the caller must explicitly
reconnect. Commands are never replayed automatically.

`connect()`, `close()` and `quit()` perform lifecycle actions without response
values. Closing is idempotent. QUIT does not wait for a response. Timeouts accept numeric seconds or native `Time\Duration` values; zero, negative
and non-finite timeouts are rejected. Stream I/O has microsecond timeout
granularity. Timeouts bound the complete command or batch using monotonic time; partial
reads/writes cannot restart the budget. Custom transports implement nested
`beginOperation()` / `endOperation()` groups, sharing the outer deadline. Lines are limited to 1 MiB, responses to 100,000 lines / 64 MiB.

Methods: `help($command = null)`, `stats()`, `queue()`, `flushAll()`,
`create($file, array $options)`, `update($file, array $samples)`, `flush($file)`,
`pending($file)`, `forget($file)`, `info($file)`, `first($file, $rraIndex = 0)`,
`last($file)`, `fetch($file, $consolidation = 'AVERAGE', $start = null, $end = null,
array $dataSources = [])`.

FETCH and FETCHBIN accept `ConsolidationFunction` enum values (preferred) or valid
legacy strings. Protocol argument arrays, samples, options and source filters
must be lists, not associative arrays. Command/Response/BatchResult value fields
are publicly readable and readonly; their existing getters remain available.
`$client->connected` is computed from the transport and cannot be assigned.
`$batch->commands` is readable; add commands through the Batch methods.

UPDATE takes complete samples with absolute integer timestamps; `N` is not sent
to the daemon. Sample values are numeric or `U`. CREATE options are separate
tokens, for example `['-s', '60', '-b', '1699999800', 'DS:x:GAUGE:600:U:U',
'RRA:AVERAGE:0.5:1:60']`. Every CREATE, including raw batch commands, inserts a standalone `-O` immediately
after the filename, preventing overwrites even when an option operand is `-O`.
`createAndUpdate($file, $options, $samples)` validates both commands, creates,
then updates once. An existing file or other creation failure is reported and
stops the sequence. The sequence is not atomic.

Arguments escape spaces and backslashes according to daemon tokenization;
CR/LF/NUL and empty arguments are rejected before writing. FORGET discards
pending updates on the daemon, as defined by its protocol.

## Batches

```php
use RrdCached\Batch;
use RrdCached\Command;

$batch = new Batch();
$batch->add(Command::update('a.rrd', ['1700000000:12']));
$batch->add(new Command('FLUSH', ['a.rrd']));
$result = $client->executeBatch($batch);
foreach ($result->getErrors() as $number => $error) {
    // $number is the daemon's one-based command index.
    echo $number, ': ', $error['message'], "\n";
}
```

The executeBatch() result is marked `#[NoDiscard]`: dropping it emits a native
PHP warning. Assign and inspect it, or explicitly use `(void)` when discarding
is intentional. Item errors do not throw a server exception and
successful commands have already executed. Transport/protocol failures and a
rejected BATCH acknowledgement throw. Batches support CREATE, UPDATE, FLUSH and
FORGET. They never create/retry failed updates implicitly. Empty batches perform
no I/O; a batch can be reused explicitly and never leaves a global batch flag.

## Migration from the original client

- Replace `RrdCachedClient` with `Client::fromEndpoint()` and explicitly connect.
- Replace inconsistent booleans/raw strings and `getLastCode/Message()` with the
  Response from each operation. PENDING now returns its payload too.
- UPDATE previously joined one values array with `:`. Pass a list of complete
  samples instead: `[timestamp.':'.value]`.
- Replace `defaultCreateParams` and implicit UPDATE error recovery with explicit
  `create()` / `createAndUpdate()`. Creation is non-overwriting and not recursive.
- Replace `batchBegin()` / `batchCommit()` with a local Batch and executeBatch.
- Direct socket access, write/parse internals and journal-only WROTE are removed.
- The old FETCHBIN string reader is replaced by `fetchBin()` with the same
  arguments as `fetch()`. It validates binary framing/endian and returns Response;
  `getDataSets()` maps source names to float arrays, including NaN for unknown
  values. Limits: 4096 data sources and 1,000,000 decoded values per response.
  Metadata/descriptor lines remain available through `getLines()`.

See [prepared release lines](docs/release-lines.md), [the changelog](CHANGELOG.md), [PHP modernization roadmap](docs/php-language-roadmap.md)
and [release procedure](docs/releases.md). The roadmap lists proposals separately
from implemented changes; every raised PHP minimum is a breaking release.

## Development

```sh
composer update
composer test
# Install rrdcached and rrdtool, then run both isolated endpoint modes:
php tests/run-integration.php
```

The integration runner uses temporary storage, a private socket and an ephemeral
localhost TCP port. It cleans up its daemon and files; no system daemon is used.
You can supply a PHPUnit PHAR path and `tcp` / `unix` / `both` as runner arguments.
Each release workflow tests its declared PHP minors, dependency bounds and
real-daemon integration at the compatibility endpoints. The development workflow
also checks the minimum runtime of every prepared older release from the exact
commit in the release manifest. PHPUnit is a development dependency
and its compatible version is resolved for the selected runtime.

## License

The refactored releases are available under the [MIT License](LICENSE).
Historical commits retain the license recorded in their own snapshots.
