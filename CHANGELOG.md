# Changelog

Versions are derived from immutable Git tags. The PHP requirement is recorded in
the `composer.json` belonging to each tag; no explicit Composer `version` field
is used.

## 15.0.0 — prepared, not published

### Changed

Accept native PHP 8.6 Time\\Duration timeouts alongside numeric seconds, preserving fractional values and rejecting negative, zero or oversized durations before I/O. Use explicit d</d> endian modifiers for FETCHBIN doubles, verified against raw byte fixtures and a real daemon.

### Breaking changes

Minimum PHP: >=8.5 → >=8.6. Minimum PHP is 8.6. StreamTransport and Client::fromEndpoint accept float|Time\\Duration. Existing numeric seconds remain valid; stream I/O still has microsecond OS timeout granularity despite nanosecond Duration input.

### Migration

Optionally pass Time\\Duration::fromMilliseconds(250) for an explicit timeout unit. Existing float values work unchanged. The new global stream error store is not used: socket connection failures do not populate it in the verified runtime; current-operation errno/message handling avoids stale diagnostics. Older PHP installations can retain v14.0.0.

### Validation

Unit tests passed on PHP 8.6. TCP/Unix integration passed at the supported endpoints. No tag has been published.

## 14.0.0 — prepared, not published

### Changed

Use PHP 8.5 NoDiscard on Client::executeBatch(): silently dropping its result now emits the native warning, helping expose per-command failures. Assignment/inspection or an explicit void cast is accepted.

### Breaking changes

Minimum PHP: >=8.4 → >=8.5. Minimum PHP is 8.5. Existing code that calls executeBatch() as a statement now produces a warning; an application error handler may convert that warning into an exception.

### Migration

Inspect the returned BatchResult and handle getErrors(). If ignoring the result is an intentional policy, write (void) $client->executeBatch($batch) explicitly. Fluent Batch::add() is not marked NoDiscard. Older PHP installations can retain v13.0.0.

### Validation

Unit tests passed on PHP 8.5, 8.6. TCP/Unix integration passed at the supported endpoints. No tag has been published.

## 13.0.0 — prepared, not published

### Changed

Use PHP 8.4 property hooks for Client::$connected, computed from the transport without duplicate state. Expose Batch::$commands with public read/private write visibility so only validated batch methods can change the queue.

### Breaking changes

Minimum PHP: >=8.3 → >=8.4. Minimum PHP is 8.4. connected is a virtual get-only property; batch command arrays cannot be assigned, appended to or otherwise modified externally. Existing isConnected()/getCommands() methods remain valid.

### Migration

Read $client->connected or $batch->commands directly if convenient; continue using connect/close and Batch::add/of/fromCommands for mutations. Existing getters are not deprecated merely to use the new Deprecated attribute. Older PHP installations can retain v12.0.0.

### Validation

Unit tests passed on PHP 8.4, 8.5, 8.6. TCP/Unix integration passed at the supported endpoints. No tag has been published.

## 12.0.0 — prepared, not published

### Changed

Use PHP 8.3 Override attributes on all transport interface implementations and typed command-name/eligibility constants. Batch syntax checking uses the PHP 8.3 multi-file CLI lint feature.

### Breaking changes

Minimum PHP: >=8.2 → >=8.3. Minimum PHP is 8.3. Interface implementation typos are now rejected by the compiler through Override metadata; public call signatures are unchanged.

### Migration

Custom transport implementations should mirror the interface signatures and may adopt Override too. Existing client and enum calls remain valid. Older PHP installations can retain v11.0.0.

### Validation

Unit tests passed on PHP 8.3, 8.4, 8.5, 8.6. TCP/Unix integration passed at the supported endpoints. No tag has been published.

## 11.0.0 — prepared, not published

### Changed

Use PHP 8.2 final readonly classes for Command, Response and BatchResult, enforcing the whole value-object model and rejecting accidental dynamic state. Mutable Client, StreamTransport and Batch remain ordinary classes.

### Breaking changes

Minimum PHP: >=8.1 → >=8.2. Minimum PHP is 8.2. The three value-object classes are final and cannot be extended; adding dynamic properties fails rather than creating undocumented state. Existing value getters and factories remain available.

### Migration

Use composition around value objects instead of subclassing. Store application-specific metadata separately rather than attaching dynamic properties. Older PHP installations can retain v10.0.0.

### Validation

Unit tests passed on PHP 8.2, 8.3, 8.4, 8.5, 8.6. TCP/Unix integration passed at the supported endpoints. No tag has been published.

## 10.0.0 — prepared, not published

### Changed

Add backed ConsolidationFunction enums (with validated legacy string support), public readonly response/command/batch-result fields, readonly client dependencies and first-class method callables. Use array_is_list() to reject ambiguous associative protocol argument arrays. A never return type marks the transport failure path.

### Breaking changes

Minimum PHP: >=8.0 → >=8.1. Minimum PHP is 8.1. Ordered command arguments, UPDATE samples, CREATE options and source filters must be lists; associative arrays are rejected. Value fields can be read directly but cannot be reassigned or modified in place.

### Migration

Prefer ConsolidationFunction::AVERAGE in fetch/fetchBin; existing valid strings still work. Convert intentional maps using array_values() explicitly. Read response fields directly or keep the existing getters; copy arrays before changing them. Older PHP installations can retain v9.0.0.

### Validation

Unit tests passed on PHP 8.1, 8.2, 8.3, 8.4, 8.5, 8.6. TCP/Unix integration passed at the supported endpoints. No tag has been published.

## 9.0.0 — prepared, not published

### Changed

Use PHP 8.0 constructor property promotion for immutable-by-API response/batch result objects and client/exception dependencies. Dispatch text versus binary responses with match. Public parameter names are regression-tested as named-argument contracts; the stream backing field is explicitly mixed with resource PHPDoc.

### Breaking changes

Minimum PHP: >=7.4 → >=8.0. Minimum PHP is 8.0. Public parameter names are now documented compatibility commitments for named callers. No broad union types are introduced without an actual multi-type contract.

### Migration

Existing positional calls continue to work; named calls such as update(filename: $file, samples: $samples) are supported. Retain prior tags on PHP 7.x. Older PHP installations can retain v8.0.0.

### Validation

Unit tests passed on PHP 8.0, 8.1, 8.2, 8.3, 8.4, 8.5, 8.6. TCP/Unix integration passed at the supported endpoints. No tag has been published.

## 8.0.0 — prepared, not published

### Changed

Adopt PHP 7.4 typed properties for transport state/deadlines, client dependencies, commands, responses, batch collections and server-exception context. Keep the stream resource documented with PHPDoc, since PHP has no resource property type. Remove redundant scalar guards now enforced by native parameter types.

### Breaking changes

Minimum PHP: >=7.3 → >=7.4. Minimum PHP is 7.4. Mutable stream/connection state is initialized explicitly; no public operation signatures change in this stage.

### Migration

Existing operation calls remain valid. Reconnect and idempotent close behavior are unchanged and regression-tested. Older PHP installations can retain v7.0.0.

### Validation

Unit tests passed on PHP 7.4, 8.0, 8.1, 8.2, 8.3, 8.4, 8.5, 8.6. TCP/Unix integration passed at the supported endpoints. No tag has been published.

## 7.0.0 — prepared, not published

### Changed

Use PHP 7.3 hrtime() for monotonic total operation deadlines. Partial reads/writes and successive response lines share the same budget; nested transport groups preserve the outer deadline, including BATCH acknowledgement, items and completion.

### Breaking changes

Minimum PHP: >=7.2 → >=7.3. Minimum PHP is 7.3. Timeouts now bound the whole command/batch rather than restarting for each chunk. TransportInterface adds beginOperation()/endOperation() for nested I/O grouping.

### Migration

Custom transports must implement the two grouping methods. If a large batch previously relied on per-read timeout resets, choose an explicit larger timeout; reconnect after a timeout before issuing a new command. Older PHP installations can retain v6.0.0.

### Validation

Unit tests passed on PHP 7.3, 7.4, 8.0, 8.1, 8.2, 8.3, 8.4, 8.5, 8.6. TCP/Unix integration passed at the supported endpoints. No tag has been published.

## 6.0.0 — prepared, not published

### Changed

Implement bounded FETCHBIN decoding with explicit little/big-endian doubles using the PHP 7.2 pack/unpack facilities. Validate metadata, counts, record sizes, duplicate data sources and terminators; binary records never go through the text line reader. Response::getDataSets() exposes decoded values, preserving NaN.

### Breaking changes

Minimum PHP: >=7.1 → >=7.2. Minimum PHP is 7.2. FETCHBIN returns structured Response metadata and decoded datasets, not the original client raw string. Text FETCH is unchanged.

### Migration

Use $client->fetchBin($file, $cf, $start, $end)->getDataSets(); inspect data-source arrays and account for NaN missing values. Binary replies are limited to 4096 sources and 1000000 decoded cells. Older PHP installations can retain v5.0.0.

### Validation

Unit tests passed on PHP 7.2, 7.3, 7.4, 8.0, 8.1, 8.2, 8.3, 8.4, 8.5, 8.6. TCP/Unix integration passed at the supported endpoints. No tag has been published.

## 5.0.0 — prepared, not published

### Changed

Adopt PHP 7.1 nullable declarations for optional HELP/FETCH arguments, void lifecycle returns, private internal constants and iterable Batch::fromCommands(). Iterables are fully materialized and validated before sending BATCH.

### Breaking changes

Minimum PHP: >=7.0 → >=7.1. The minimum is PHP 7.1; lifecycle methods explicitly return void. HELP accepts only string or null, FETCH time bounds only int or null. Internal command arrays are private constants.

### Migration

Use Batch::fromCommands($iterable) for arrays or generators. An iterable that throws fails locally before BATCH; do not rely on lifecycle return values. Older PHP installations can retain v4.0.0.

### Validation

Unit tests passed on PHP 7.1, 7.2, 7.3, 7.4, 8.0, 8.1, 8.2, 8.3, 8.4, 8.5, 8.6. TCP/Unix integration passed at the supported endpoints. No tag has been published.

## 4.0.0 — prepared, not published

### Changed

Adopt PHP 7.0 scalar parameter and return declarations with strict_types in library source and tests. Native programming errors remain distinct from network/protocol failures; finally cleanup also protects Error exits.

### Breaking changes

Minimum PHP: >=5.6 → >=7.0. Scalar argument type violations from strict callers now raise TypeError rather than InvalidArgumentException or implicit acceptance. Stream timeouts are float parameters; integer values remain accepted by native PHP rules. Weak callers retain native scalar coercion.

### Migration

Pass correctly typed endpoint strings, numeric timeouts and integer response metadata; enable declare(strict_types=1) in consumers when coercion is undesirable. Older PHP installations can retain v3.0.0.

### Validation

Unit tests passed on PHP 7.0, 7.1, 7.2, 7.3, 7.4, 8.0, 8.1, 8.2, 8.3, 8.4, 8.5, 8.6. TCP/Unix integration passed at the supported endpoints. No tag has been published.

## 3.0.0 — prepared, not published

### Changed

Use PHP 5.6 constant arrays for command names/batch eligibility and a typed variadic Batch::of(Command ...$commands) factory preserving order and eager validation.

### Breaking changes

Minimum PHP: >=5.5 → >=5.6. Source now requires PHP 5.6. Existing Batch::add calls remain valid.

### Migration

Optionally replace manual batch assembly with Batch::of($update, $flush); zero arguments creates an empty batch. Older PHP installations can retain v2.0.0.

### Validation

Unit tests passed on PHP 5.6, 7.0, 7.1, 7.2, 7.3, 7.4, 8.0, 8.1, 8.2, 8.3, 8.4, 8.5, 8.6. TCP/Unix integration passed at the supported endpoints. No tag has been published.

## 2.0.0 — prepared, not published

### Changed

Use PHP 5.5 finally blocks for connection cleanup without catch/rethrow duplication. The cleanup preserves the original I/O or protocol exception.

### Breaking changes

Minimum PHP: >=5.4 → >=5.5. Source now uses finally and no longer parses on PHP 5.4. Public operation signatures are unchanged.

### Migration

No call-site changes are required on PHP 5.5+; retain v1.0.0 on PHP 5.4. Older PHP installations can retain v1.0.0.

### Validation

Unit tests passed on PHP 5.5, 5.6, 7.0, 7.1, 7.2, 7.3, 7.4, 8.0, 8.1, 8.2, 8.3, 8.4, 8.5, 8.6. TCP/Unix integration passed at the supported endpoints. No tag has been published.

## 1.0.0 — prepared, not published

### Added

- Explicit `Client` operations with structured Response values and separate
  transport, protocol and daemon exceptions.
- A TCP/Unix StreamTransport with complete writes, bounded response reads,
  finite positive timeouts and idempotent connection cleanup.
- Local Batch collections and BatchResult errors keyed by the daemon's original
  one-based command numbers; successful and failed batches leave the next
  response synchronized.
- Isolated real-daemon tests for TCP and Unix sockets and a GitHub Actions matrix
  for all 15 PHP minors from 5.4 through 8.6, including dependency-bound jobs.

### Fixed

- Successful UPDATE no longer throws when implicit creation is disabled.
- Failed UPDATE never recursively retries or creates a file for arbitrary errors.
- Partial writes are completed; zero-progress writes, EOF and timeout fail
  explicitly and invalidate the connection.
- Successful batch execution no longer disables later response parsing or
  retains commands in client-global state.
- Negative statuses are checked consistently and PENDING retains its data.
- Empty stream slices are normalized across PHP 5.4 and current PHP.
- Unexpected exceptions from stream callbacks close the transport and preserve
  the original exception, without leaving a partially written connection usable.

### Breaking changes and migration

- PHP 5.4 is the explicit baseline; the initial tagged implementation is planned
  to support all tested minors through PHP 8.6.
- Replace `RrdCachedClient` construction with `Client::fromEndpoint()`; lifecycle
  methods do not return booleans. Operations return Response, not mixed raw
  strings/booleans. Read its message and payload directly.
- UPDATE takes a list of complete samples, e.g. `['1700000000:12:24']`, instead
  of joining a values array internally. Absolute timestamps are required.
- CREATE is non-overwriting (`-O`). Use explicit `createAndUpdate()` when desired;
  existing-file and other CREATE errors stop the sequence without retries.
- Replace `batchBegin/batchCommit` with a separate Batch and `executeBatch()`;
  inspect BatchResult errors. Batches are not atomic.
- Direct socket access, raw write/parse state, automatic-creation properties,
  journal-only WROTE and the unsafe FETCHBIN line reader are removed. Use FETCH;
  a correct binary implementation is assessed separately in the roadmap.

See [README migration examples](README.md#migration-from-the-original-client).

### Documentation and version policy

- Documented the proposed separation of transport, commands, response parsing,
  client operations and batches.
- Reviewed language features in every PHP minor release from 5.4 through 8.6
  and recorded their applicability in [the language roadmap](docs/php-language-roadmap.md).
- Set the planned legacy baseline to PHP 5.4 and replaced the proposed jump
  directly to PHP 8.2 with successive, justified modernization steps.

### Validation

- Unit suite: 29 tests / 176 assertions on every PHP minor from 5.4 through 8.6.
- Real rrdcached: 3 tests / 22 assertions per endpoint, TCP and Unix on PHP 5.4
  and 8.6. Hosted CI results are recorded separately when available.

No stable release has been published yet. This entry records the current
implementation; future modernization entries will be based on each actual diff.

Future release entries will state the minimum PHP version, concrete code and
behavior changes, breaking changes, migration examples and actual validation.
Planned changes belong in the roadmap, not in published release entries.
