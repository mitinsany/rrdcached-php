# RRDCacheD client refactor

Status: proposed, awaiting user approval. Date: 2026-12-08.

## Intent and agreed constraints

Replace the old monolithic PHP client with a small, testable library. Public API compatibility is not required. The user chose PHP 5.6 as the minimum version and a single release line. Work takes place in `/home/hunter/my/rrdcached-php`, branch `refactor/client-architecture`. No separate legacy line is needed unless a demonstrated syntax or behavior incompatibility requires one.

Goals: correct wire protocol and failures, predictable connection and batch lifecycle, tests independent of a daemon plus real-daemon integration tests, and Composer-compatible tagged releases. Avoid framework dependencies, generic command buses, connection pools, implicit retries of writes, and speculative release branches.

## Approaches

1. One PHP 5.6-compatible implementation tested across PHP 7.x and 8.x. Some modern syntax is unavailable, but there is one behavior and one maintenance line. Selected by the user.
2. PHP 8.2+ implementation with a separate legacy implementation when demand appears. Allows modern syntax but increases maintenance or drops existing installations. Not selected.

The component and behavior choices below are proposals by the implementer, not previously agreed details.

## Architecture

- `TransportInterface` and `StreamTransport`: blocking TCP and Unix streams, explicit connect/close/isConnected, complete writes, line reads, exact-byte reads and configurable positive timeouts. Close is idempotent. Reject unsupported endpoint schemes. Network errors, timeout, EOF and zero-progress writes become transport exceptions. Close on failures that leave framing uncertain; never replay a partially sent command automatically. Resource cleanup must work on PHP 5.6 and PHP 8.6.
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

GitHub Actions replaces Travis. On push and pull requests, test PHP 5.6, 7.0–7.4 and 8.0–8.6 (each minor), syntax, Composer validation/resolution and unit tests. Integration jobs on PHP 5.6 and 8.6 cover TCP and Unix with the same test suite. Use supported pinned runner labels and established checkout/setup-php actions. Add a dependency-lowest job for PHP 5.6 and current-dependency checks on modern PHP. No allowed failures for declared supported versions; nightly PHP is optional and not part of the support promise. Missing local images can be obtained as necessary. Report actual local results separately from unexecuted hosted CI.

## Versioning and deliverables

Proposed first stable tag: `v1.0.0`, since there are no existing stable tags. Runtime constraint: `>=5.6 <8.7` after all included minors pass, with no unnecessary runtime packages if streams suffice. The upper bound represents the tested range and must be raised only after validation. Omit the Composer `version` field; Composer derives releases from Git tags. Explain that the consuming application's version constraint also limits selection and that Composer cannot choose an older compatible stable release until such releases exist. Future minimum-PHP increases get an appropriate breaking release; maintain an older branch only when needed.

Deliver source, PHPUnit configuration and tests, integration runner, CI workflow, README usage and migration examples, changelog, and release instructions. Prepare release notes and verify a clean install and archive. Do not label the old untested commit as a supported legacy stable release. A release is ready only after checks pass; publishing tags/releases follows the reviewed final result, not the design approval. Do not claim GitHub Actions passed until actual runs have completed.

## Implementation sequence and builder discretion

After design approval, write an actionable test-first plan: establish test tooling; protocol/commands; transport; client operations; batch and creation policy; real daemon verification; CI, docs and release checks. Keep tests meaningful and run the relevant regression before and after its fix. Builder may choose exact class names, helper signatures, PHPUnit constraints, test infrastructure, daemon packaging and small implementation details within these behaviors. New features unrelated to existing client responsibilities are outside scope.

## Evidence

- Local source at baseline `39bb33c`; two classes, no tests, no PHP requirement, Travis PHP 5.6/7.0.
- RRDCacheD protocol: https://oss.oetiker.ch/rrdtool/doc/rrdcached.en.html
- PHP matrix tooling: https://github.com/shivammathur/setup-php
- PHP 5.4 Docker image starts successfully; this is evidence of tool availability, not a support commitment.
