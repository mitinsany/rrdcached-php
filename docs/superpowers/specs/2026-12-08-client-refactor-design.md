# RRDCacheD client refactor

Status: architecture agreed in principle; language progression and changelog requirements updated following user clarification. Implementation plan pending. Date: 2026-12-08.

## Intent and agreed constraints

Replace the old monolithic PHP client with a small, testable library. Public API compatibility is not required. The final legacy minimum is PHP 5.4, superseding the earlier PHP 5.6 choice and the exploratory PHP 5.2 discussion. The user requires reviewing every subsequent minor release of PHP and adopting useful language improvements, including the PHP 7.x stages, rather than jumping directly to PHP 8.2. Work takes place in `/home/hunter/my/rrdcached-php`, branch `refactor/client-architecture`. See [the language roadmap](../../php-language-roadmap.md) for the per-version assessment and changelog requirements.

Goals: correct wire protocol and failures, predictable connection and batch lifecycle, tests independent of a daemon plus real-daemon integration tests, and Composer-compatible tagged releases. Avoid framework dependencies, generic command buses, connection pools, implicit retries of writes, and speculative release branches.

## Approaches

1. One permanently PHP 5.4-compatible implementation. Rejected: this prevents useful language modernization requested by the user.
2. Legacy foundation followed immediately by a PHP 8.2 line. Superseded: this skips applicable improvements in PHP 5.5/5.6, 7.x and earlier 8.x versions.
3. A PHP 5.4-compatible foundation, then sequential modernization through each released minor up to PHP 8.6. Selected direction: assess every release, apply useful changes and retain tagged compatible versions for older runtimes. Each increase of the PHP minimum is documented as breaking and gets the next appropriate major. Do not force irrelevant features into the code. Keep behavioral regression coverage aligned across stages; create maintenance branches when a backport is actually needed rather than fifteen speculative branches.

The component and behavior choices below are proposals by the implementer, not previously agreed details.

## Architecture

- `TransportInterface` and `StreamTransport`: blocking TCP and Unix streams, explicit connect/close/isConnected, complete writes, line reads, exact-byte reads and configurable positive timeouts. Close is idempotent. Reject unsupported endpoint schemes. Network errors, timeout, EOF and zero-progress writes become transport exceptions. Close on failures that leave framing uncertain; never replay a partially sent command automatically. Resource cleanup must work on PHP 5.4 and PHP 8.6.
- `Command`: validated command name and arguments, protocol escaping, LF serialization and a single explicit batch eligibility rule. Reject CR, LF and NUL in arguments; test spaces and backslashes against the daemon tokenizer. Helpers for UPDATE sample serialization and CREATE options belong here, not in the transport.
- `Response` and protocol reader: status code, message and payload lines preserved separately. Strictly parse the status and read exactly the advertised lines, including long and empty lines. Distinguish a negative daemon response from invalid/truncated framing. Make raw payload available without imposing speculative data models for every command.
- `Client`: owns request/response sequencing and exposes named operations. Constructor accepts a transport for tests; provide a convenient endpoint factory. Cover existing valid operations: HELP, STATS, CREATE, UPDATE, FLUSH, FLUSHALL, PENDING, FORGET, QUEUE, FETCH, INFO, FIRST, LAST and QUIT. Return Response consistently, with nonnegative status successful and negative status throwing a server exception carrying command and response. PENDING retains its payload. QUIT sends the command and closes without expecting a response. Preserve the namespace where useful, but document migration explicitly.
- `Batch`: a separate local command collection, validated before sending BATCH. `executeBatch()` reads the acknowledgement, sends commands and the terminating dot, then reads all errors. Return a result containing original command indexes and error messages; a failed item must remain visible. Empty batches, repeated batches and ordinary operations after a batch are defined and tested. No long-lived global batch flag. A protocol/transport failure closes the connection. A batch is not atomic and successful commands are never silently replayed. Only use operations whose daemon behavior is valid in BATCH; settle the exact whitelist from daemon source and integration tests.

Keep the interface surface small: one transport interface is sufficient for deterministic test doubles. Exception subclasses may distinguish transport, protocol and server errors under the library base exception. No interface for every concrete class.

## Automatic creation and exceptional commands

Remove implicit creation on every UPDATE error. Provide an explicit create-then-update workflow or clearly named helper with creation options, an existence policy that prevents overwriting existing RRDs, and a bounded sequence without recursion. Prefer explicit CREATE with `-O` followed by UPDATE when automatic detection cannot safely distinguish a missing file from other daemon failures. Ordinary UPDATE never creates a file. No automatic create/retry behavior inside BATCH.

WROTE is a journal-only command, not a supported public client operation; explain its removal. FETCHBIN must not pass through the line reader: inspect actual daemon source, implement exact binary framing with bounded sizes and fixtures, and verify against a real daemon. If portability of the binary format cannot be established across the supported runtimes, explicitly omit the public FETCHBIN method from the first release and document the limitation; FETCH remains available. Do not ship a method that appears to work while corrupting the next response.

## Tests and compatibility

Use PHPUnit with runtime-compatible major constraints and a small common test API or compatibility base class; do not introduce a custom test framework. Determine exact PHPUnit versions during implementation through Composer resolution. Library source, tests and scripts executed on legacy PHP must parse on their intended runtimes. Development dependencies may differ per matrix job. Composer 2.2 is available for legacy PHP jobs.

Unit tests: every command serialization; argument injection and escaping; positive, zero and negative statuses; malformed status; partial writes, zero writes, EOF and timeout; long lines and truncated payload; disconnected/repeated connection operations; batch acknowledgement failure, multiple item errors, bad error indexes, reuse and recovery; known UPDATE/recursion/batch parsing regressions; explicit creation failure and bounded retries. Transport tests use local stream peers to exercise real I/O without rrdcached. Fail on warnings where the selected PHPUnit permits it.

Integration: disposable rrdcached process with isolated storage, PID and socket paths, deterministic absolute timestamps, readiness timeout and cleanup. Test TCP and Unix endpoints; CREATE, UPDATE, PENDING, FLUSH, FETCH, INFO, FIRST/LAST, daemon error, batches including mixed success/failure, and a subsequent ordinary command. Validate data persisted through rrdtool where useful. No production daemon or files touched.

GitHub Actions replaces Travis. For the PHP 5.4 foundation, on push and pull requests, test PHP 5.4, 5.5, 5.6, 7.0–7.4 and 8.0–8.6 (each minor), syntax, Composer validation/resolution and unit tests. Integration jobs at the minimum and maximum supported PHP cover TCP and Unix. Each modernization stage tests every supported minor from its new minimum through 8.6, including integration at the endpoints. Use supported pinned runner labels and established checkout/setup-php actions. Add a dependency-lowest job at each line's minimum PHP and current-dependency checks on modern PHP. No allowed failures for declared supported versions; nightly PHP is optional and not part of the support promise. Missing local images can be obtained as necessary. Report actual local results separately from unexecuted hosted CI.

## Versioning and deliverables

Proposed first stable tag: `v1.0.0` for the PHP 5.4-compatible foundation. Proposed runtime constraint: `>=5.4 <8.7`, only after all included minors pass. Subsequent major-to-PHP-minimum mapping follows the actual modernization stages in the language roadmap; `v2.0.0` no longer implies PHP 8.2. Avoid unnecessary runtime packages if streams suffice. The upper bound represents the tested range and must be raised only after validation. Omit the Composer `version` field; Composer derives releases from immutable Git tags. Keep modern development moving forward; create a maintenance branch from an older tag when a backport is needed. Do not copy code into per-PHP directories or use runtime includes to choose incompatible syntax.

Explain that the consuming application's version constraint also limits selection: `^1.0 || ^2.0` permits Composer to select between those two compatible majors, while `^1.0` intentionally remains on `1.x`; later majors require an updated constraint too. Selection happens during dependency resolution/update; an existing lock file is not automatically changed. Modern PHP can run older lines too. Do not artificially forbid this to force an upgrade. New features target the modern line by default; applicable protocol/security fixes should reach maintained older lines. Do not promise an indefinite legacy maintenance period. Future minimum-PHP increases get an appropriate breaking release only when justified by actual implementation changes.

Deliver source, PHPUnit configuration and tests, integration runner, CI workflow, README usage and migration examples, changelog, and release instructions. Each release entry must identify the PHP minimum before/after, adopted language features and concrete code changes, breaking API/behavior changes, before/after migration examples and actual validation. Roadmap proposals must not be presented as completed changelog entries. Prepare release notes and verify a clean install and archive. Do not label the old untested commit as a supported legacy stable release. A release is ready only after checks pass; publishing tags/releases follows the reviewed final result, not the design approval. Do not claim GitHub Actions passed until actual runs have completed.

## Implementation sequence and builder discretion

After design approval, write an actionable test-first plan: establish test tooling; protocol/commands; transport; client operations; batch and creation policy; real daemon verification; CI, docs and release checks. Keep tests meaningful and run the relevant regression before and after its fix. Builder may choose exact class names, helper signatures, PHPUnit constraints, test infrastructure, daemon packaging and small implementation details within these behaviors. New features unrelated to existing client responsibilities are outside scope.

## Evidence

- Local source at baseline `39bb33c`; two classes, no tests, no PHP requirement, Travis PHP 5.6/7.0.
- RRDCacheD protocol: https://oss.oetiker.ch/rrdtool/doc/rrdcached.en.html
- PHP matrix tooling: https://github.com/shivammathur/setup-php
- PHP 5.4 Docker image starts successfully; this is evidence of tool availability, not a support commitment.
