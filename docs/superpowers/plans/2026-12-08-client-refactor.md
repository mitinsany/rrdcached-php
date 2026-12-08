# Client Refactor Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [x]`) syntax for tracking.

**Goal:** Build a tested PHP 5.4 RRDCacheD client, then progressively modernize it using relevant features of every subsequent PHP minor, with immutable release tags and migration notes.

**Architecture:** One transport interface, concrete stream transport, validated commands, immutable-by-API responses, client operations and a separate batch collection/result. Later stages modernize the same architecture in successive commits, preserving tagged versions for older PHP.

**Tech Stack:** PHP 5.4–8.6, runtime-compatible PHPUnit, Composer 2.2 for older runtimes, Docker, rrdcached/rrdtool, GitHub Actions.

**Spec:** [Client design](../specs/2026-12-08-client-refactor-design.md), [per-version roadmap](../../php-language-roadmap.md).

## Global Constraints

- The initial minimum is PHP 5.4; it must pass actual runtime tests, not just lint.
- Review PHP 5.4, 5.5, 5.6, 7.0–7.4, 8.0–8.6 individually. Apply useful features; record a reason for each skipped candidate.
- Versions come from Git tags. No Composer `version` field. Raising minimum PHP is a documented breaking change and advances the library major.
- No runtime dependency is required for standard TCP/Unix streams. Do not preserve the old API at the expense of correctness.
- No blind UPDATE retries, overwrite-on-error, global batch mode or implicit replay of successful batch commands.
- Stable tags and published releases require the reviewed final diff and passing checks; do not tag proposed or untested work.

## Review Focus

- A partially transmitted command followed by failure must close the connection and must not be replayed (Task 2).
- A throwing generator supplied as a batch iterable must fail before BATCH is sent (Task 7).
- Valid byte sequences containing spaces/backslashes must survive daemon tokenization, while CR/LF/NUL are rejected (Tasks 1 and 5).
- A mixed-result batch must expose all failures and leave the next ordinary response synchronized (Tasks 4 and 5).
- A minimum-PHP increase and new public types must appear in migration notes and preserve installability of older tagged versions (Tasks 6–9).

---

## Task 1: Commands, response framing and test tooling

**Files:** `composer.json`, `phpunit.xml`, `tests/bootstrap.php`, `tests/Unit/CommandTest.php`, `tests/Unit/ResponseReaderTest.php`, `tests/Support/ScriptedTransport.php`; `src/Command.php`, `src/Response.php`, `src/ResponseReader.php`, `src/TransportInterface.php`, `src/Exception/{TransportException,ProtocolException,ServerException}.php` and the existing base exception.

**Interfaces:** `TransportInterface::connect()`, `close()`, `isConnected()`, `writeAll($bytes)`, `readLine()`, `readBytes($length)`; `Command::__construct($name, array $arguments)`, `toWire()`, `isBatchAllowed()`; `Response::__construct($code, $message, array $lines)`, `getCode()`, `getMessage()`, `getLines()`, `isSuccess()`; `ResponseReader::read(TransportInterface $transport)` returns Response. Exceptions extend the library base; ServerException carries command and Response.

- [x] Add PHPUnit compatible with PHP 5.4 and a test bootstrap bridging historical/global and modern PHPUnit base class names; keep this setup focused on the first deliverable.
- [x] Write `testSerializesArgumentsWithoutInjection` asserting exact LF bytes, escaping spaces/backslashes and rejection of CR/LF/NUL; `testReadsExactlyAdvertisedLines` asserting empty/long lines and no consumption of the following response; `testRejectsInvalidAndTruncatedStatus` asserting ProtocolException.
- [x] Run `vendor/bin/phpunit --testsuite Unit`; confirm failures identify missing library components before implementing them.
- [x] Implement the interfaces and strict framing, with explicit bounds on advertised counts/line sizes. Read daemon tokenizer source before finalizing escaping; keep unknown custom commands out of the initial named API.
- [x] Run the focused tests on PHP 5.4 and host PHP, resolving dev dependencies separately per runtime; commit the passing deliverable.

## Task 2: Stream transport and lifecycle

**Files:** `src/StreamTransport.php`, `tests/Unit/StreamTransportTest.php`, `tests/Support/stream-peer.php`.

**Interfaces:** `StreamTransport::__construct($endpoint, $timeout)` implements Task 1 transport. Endpoint accepts explicit `tcp://host:port` and `unix:///path`; validate a finite positive timeout. readLine includes LF; readBytes returns exactly the requested bytes or fails. close is idempotent.

- [x] Write `testConnectCloseAndReconnect`, `testReadsFragmentedAndLongLines`, `testWritesCompletePayload`, `testRejectsDisconnectedAccess`, `testTimeoutAndPrematureEofCloseConnection` and `testZeroProgressWriteFails`; use isolated local peers and a narrow overridable write primitive if deterministic partial/zero writes require one, without a second transport abstraction.
- [x] Run the transport tests and observe the expected failures.
- [x] Implement blocking streams, partial-write loops, buffered reads, error capture and resource cleanup without PHP 5.5+ syntax. Never reconnect/replay implicitly.
- [x] Run `vendor/bin/phpunit --filter StreamTransportTest` on PHP 5.4 and 8.6, then the Unit suite; commit.

## Task 3: Client operations and explicit creation

**Files:** `src/Client.php`, old `src/RrdCachedClient.php` (replace/remove), `tests/Unit/ClientTest.php`.

**Interfaces:** `Client::__construct(TransportInterface $transport)`, `Client::fromEndpoint($endpoint, $timeout)`; connect/close/isConnected; named methods from the design returning Response. UPDATE accepts a filename and an array of complete timestamp:value sample strings; CREATE accepts a filename and an array of tokenized options. `createAndUpdate($filename, array $createOptions, array $samples)` sends non-overwriting CREATE then UPDATE, stops on any failure and does not classify arbitrary error messages as missing files. No hidden retry when the file exists.

- [x] Write `testAllOperationsSerializeAndReturnResponses`, `testSuccessfulUpdateDoesNotThrow`, `testEveryNegativeResponseThrowsWithContext`, `testPendingPreservesData`, `testCreateAndUpdateIsBoundedAndDoesNotOverwrite` and `testQuitClosesWithoutRead` against ScriptedTransport. Pin the old defects in tests first.
- [x] Run `vendor/bin/phpunit --filter ClientTest`; confirm failures before implementing.
- [x] Implement shared execute/read/check sequencing, explicit creation policy and connection cleanup on protocol failure. WROTE is excluded as journal-only. FETCHBIN is added only if Task 5 establishes its framing and portability; otherwise document its omission and retain FETCH.
- [x] Run the Unit suite on PHP 5.4 and 8.6; commit.

## Task 4: Separate batches

**Files:** `src/Batch.php`, `src/BatchResult.php`, `tests/Unit/BatchTest.php`, `src/Client.php`.

**Interfaces:** `Batch::add(Command $command)` validates eligibility and retains ordering; `getCommands()` exposes a snapshot; `Client::executeBatch(Batch $batch)` returns BatchResult; `BatchResult::isSuccess()`, `getErrors()` exposes one-based daemon command numbers mapped to messages and original commands. Empty batch returns success without network I/O.

- [x] Write `testMixedErrorsKeepOriginalIndexes`, `testAcknowledgementFailureSendsNoItems`, `testRejectsMalformedDuplicateAndOutOfRangeErrorNumbers`, `testBatchCanBeReusedWithoutRetainingClientMode` and `testOrdinaryRequestAfterSuccessfulAndFailedBatch`.
- [x] Run `vendor/bin/phpunit --filter BatchTest`; confirm the expected failures.
- [x] Implement acknowledged BATCH, command writes, dot termination, strict complete error parsing and result construction. Snapshot/validate everything before entering daemon BATCH mode. Close on framing/transport failure, and return server item errors without masking them.
- [x] Run Unit suite on PHP 5.4 and 8.6; commit.

## Task 5: Real daemon, baseline matrix and first release preparation

**Files:** `tests/Integration/DaemonTest.php`, `tests/run-integration.php`, `.github/workflows/tests.yml`, `Makefile`, `README.md`, `.travis.yml` (remove), `CHANGELOG.md`, `docs/releases.md`.

**Interfaces:** Integration runner starts a disposable daemon with a temporary base directory, PID and TCP/Unix listeners, waits with a bounded readiness check, executes the suite and cleans up in every outcome. No production daemon is used.

- [x] Add failing integration cases for CREATE/UPDATE/PENDING/FLUSH/FETCH/INFO/FIRST/LAST, argument escaping, daemon rejection and mixed batch results followed by STATS. Pin absolute timestamps and read resulting data with rrdtool where useful.
- [x] Inspect daemon source for allowed batch commands and FETCHBIN byte framing. Implement FETCHBIN only if a bounded decoder and real round-trip fixtures validate it across intended platforms; otherwise document the limitation explicitly, without leaving the old unsafe method.
- [x] Run both endpoint modes on PHP 5.4 and 8.6. Run baseline Unit/lint/Composer checks on all 15 PHP minors; obtain missing 5.5/7.3 images or equivalent runtimes as needed. Use per-runtime dependencies, not a single incompatible vendor directory.
- [x] Add GitHub Actions for the same supported matrix, dependency-lowest validation and isolated integration tests. Validate workflow syntax and run the actual hosted checks before claiming they passed.
- [x] Document current API, installation, migration from the old API, all real behavior changes, release procedure and actual PHP test results. Prepare `v1.0.0` release notes; commit the tested baseline. Do not publish tags yet.

## Task 6: PHP 5.5 and 5.6 modernization

**Files:** affected transport/client/command files, tests, `composer.json`, CI matrix, `CHANGELOG.md`, migration notes.

- [x] For 5.5, pin cleanup-on-exception behavior, run the test before changing cleanup to finally, and verify the identical failure semantics after the change. Review generator use against actual data flow; document a rejection if no streaming API benefits.
- [x] For 5.6, test immutable batch command eligibility before introducing constant arrays. Evaluate variadic command/sample entry points and implement only signatures with a concrete usability benefit; pin zero/multiple samples and invalid values first.
- [x] At each adopted stage, raise the minimum, run every declared compatible PHP minor plus TCP/Unix integration at the endpoints, and record the breaking PHP requirement and concrete before/after API examples.
- [x] Commit each useful stage separately and assign the next prospective major; no empty release for a rejected candidate.

## Task 7: PHP 7.0 through 7.4 modernization

**Files:** existing source/test classes, runtime constraints, CI, changelog/migration notes; optional FETCHBIN decoder if justified.

- [x] 7.0: write wrong-type and weak/strict-caller tests; implement scalar/return types and strict source files. Preserve network-vs-programming exception distinctions and test cleanup on Error.
- [x] 7.1: test nullable state, void operations and iterable batch input, especially a generator that throws before completion. Add nullable/void/iterable declarations and materialize before network I/O.
- [x] 7.2: establish whether explicit-endian binary decoding is used; if so add endian fixtures first and simplify using pack/unpack support. Keep TransportInterface instead of broad object types; record why unrelated features are skipped.
- [x] 7.3: pin total operation timeout under fragmented I/O; adopt hrtime-based elapsed-time accounting where applicable. Keep legacy timeout guarantees accurately documented. Do not add clock interfaces unless tests actually require one.
- [x] 7.4: pin initial/closed/reconnected property states before adding typed properties. Keep stream resources documented rather than inventing a resource property type.
- [x] For each applied stage, run its focused tests and full declared compatibility matrix, update dependencies/CI and actual changelog/migration notes, then commit separately. Every raised minimum advances the prospective major.

## Task 8: PHP 8.0 through 8.3 modernization

**Files:** existing source/tests, optional `src/ConsolidationFunction.php`, Composer, CI, changelog and migrations.

- [x] 8.0: pin constructor and named-argument behavior before constructor promotion and match adoption; use union types only for existing valid contracts.
- [x] 8.1: test every supported consolidation function's wire value and unknown-value rejection; introduce the enum. Test command/response immutability before readonly properties. Adopt array_is_list where ordered-list validation is needed; keep blocking transport free of artificial Fiber orchestration.
- [x] 8.2: pin readonly object behavior before converting suitable value objects to readonly classes. Check dynamic-property warnings; evaluate SensitiveParameter only against actual parameter data and logging behavior.
- [x] 8.3: add Override to real interface implementations and type existing appropriate constants; verify class loading and signatures. Do not add constants duplicating enum values.
- [x] At each stage run focused regressions, the full supported matrix and endpoint integrations, update PHP/dependency constraints and real migration notes, and commit separately.

## Task 9: PHP 8.4 through 8.6, final review and tags

**Files:** affected source/tests, Composer/CI, `CHANGELOG.md`, migrations and release notes.

- [x] 8.4: evaluate property hooks/asymmetric visibility against actual objects and readonly constraints. Apply Deprecated only if transitional APIs exist; evaluate native array predicates for actual result checks. Test each selected behavior before changing it and document rejected candidates.
- [x] 8.5: test ignored batch results versus deliberate handling, then add NoDiscard to the appropriate operation. Audit existing callback, clone and endpoint code before deciding whether pipe/clone/URI changes improve it; preserve Unix/IPv6 endpoint behavior.
- [x] 8.6: inspect signatures and real behavior of stream diagnostics and Time\Duration; add tests for stale/new errors and finite positive fractional timeouts before adoption. Review binary endian changes only if FETCHBIN exists. Do not replace configurable readonly values with defaults that already count as initialization.
- [x] At each applied stage run the remaining supported PHP matrix and TCP/Unix integration; update changelog with actual language adoption, code diff, breaking changes and migration examples, then commit separately.
- [x] Request independent whole-branch review, resolve findings through failing regressions where appropriate, and rerun affected checks. Verify clean installs, package archives, declared PHP constraints and Composer's selection using local VCS fixtures for proposed release points.
- [x] Prepare exact proposed tags/commits and completed validation for the final decision. Local annotated tags match the candidate catalog. Public tag pushes, GitHub Releases and Packagist indexing await publication authorization; no publication is claimed.

## Plan self-review

Every design responsibility maps to Tasks 1–5. Every PHP minor is assessed in the roadmap and Tasks 6–9. Every Review Focus condition maps to a named test task. Changelog, migration, tag-derived versions and Composer selection are covered at baseline and every modernization stage. No future language-feature proposal is recorded as already implemented.
