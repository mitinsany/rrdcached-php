# Validation record

## PHP 5.4 foundation

Local checks on 2026-12-08, Linux containers:

| PHP minors | Unit runner | Result per runtime |
| --- | --- | --- |
| 5.4, 5.5, 5.6 | PHPUnit 4.8.36 PHAR | 29 tests, 176 assertions, passed |
| 7.0, 7.1, 7.2 | PHPUnit 6.5.14 PHAR | 29 tests, 176 assertions, passed |
| 7.3, 7.4 | PHPUnit 8 PHAR | 29 tests, 176 assertions, passed |
| 8.0, 8.1, 8.2 | PHPUnit 9 PHAR | 29 tests, 176 assertions, passed |
| 8.3, 8.4, 8.5, 8.6 | PHPUnit 12.5.48 PHAR | 29 tests, 176 assertions, passed |

Composer-installed tests also passed on PHP 5.4 with PHPUnit 4.8.36 (highest
and lowest resolved dependencies), and PHP 8.6 with PHPUnit 13.5.2 and 13.0.0
(highest and lowest supported modern toolset). PHP 5.4 dependencies were resolved
with Composer 2.2 and platform.php=5.4.45 on a build container, then executed
on the actual PHP 5.4 runtime. Its minimal local image lacks the hash/OpenSSL
extensions needed to run Composer itself; this is not a PHP language restriction.

Integration against packaged rrdcached/rrdtool 1.7.2 passed on PHP 5.4 and 8.6,
using both TCP and Unix endpoints: 3 tests, 22 assertions per endpoint/runtime.
The suite exercises actual persisted updates, metadata, text fetch, escaping,
non-overwriting creation, mixed-result batches and the next ordinary operation.

`composer validate --strict`, actionlint 1.7.7, PHP 5.4 syntax checks and
`git diff --check` passed. The deprecated SPDX identifier GPL-3.0 was normalized
to GPL-3.0-only; no additional license permission is asserted.

These are local results. Hosted CI runs and later modernization stages are
recorded separately, not inferred from this baseline.

## Hosted baseline workflow

[GitHub Actions run 48087974481](https://github.com/mitinsany/rrdcached-php/actions/runs/48087974481) completed successfully: all 19 jobs on baseline commit `2dcab7f`, including all PHP minors, lowest-dependency endpoint jobs and TCP/Unix integration. The later callback cleanup regression and modernization stages have their own local results; this run does not certify later commits.

## Prepared release audit

The exact commits in [the release manifest](release-candidates.json) were extracted
with `git archive`. All 15 Composer manifests declare the expected PHP minimum
and omit `version`; all 15 workflows pass actionlint. Preparation changed workflows, documentation and the short-write fixture; the
subsequent review pass also corrected library source as recorded in
[review decisions](review-decisions.md). All resulting snapshots were retested. A mutation replacing
the write loop with a single write was confirmed to fail the fixture, proving
that it exercises short fwrite returns rather than PHP wrapper-internal retries.

All **120** declared release/PHP pairs passed unit tests again against the
immutable archive snapshots, with warnings treated as failures on modern runners.
Each of the **15** minimum runtimes passed both TCP and Unix integration against
an isolated daemon, with independent rrdtool checks of persisted timestamps.
The latest implementation has **58 tests / 294 assertions** and **7 integration
tests / 38 assertions per endpoint** when rrdtool runs in the same container.

These archive checks are local; hosted executions are identified separately below.

## Composer distribution checks

All **21** isolated Composer checks passed against annotated tags in a private
local VCS fixture, using the exact candidate commits. Every PHP minor selected
its highest compatible major and the installed package actually autoloaded and
serialized an UPDATE on that runtime. Additional cases verified an explicit
major pin, two permitted lines, a transitive dependency pin, rejection of PHP
5.3/8.7 and rejection of the modern line on PHP 5.4. No stable tags were published
to perform these checks.

[Machine-readable results](release-validation.json) record exact commits, runtime
pairs and selection results. PHPUnit 13.0.0 also passed the final 58/294 suite
with unexpected warnings treated as failures. The final suite also passed with
PHPUnit 13.5.2 (highest resolved tooling).

## Independent review correction pass

The native Error cleanup tests first failed against the original PHP 5.4 release
on PHP 8.6; CREATE overwrite and recursive-create framing failures were reproduced
against rrdcached 1.7.2. The aggregate binary-header test failed before the budget
correction. Every affected candidate includes the fixes and passing regressions.
The full 120-pair unit, 30-endpoint daemon and 21-case Composer audits were repeated
against the exact reviewed commits now listed in the manifest.

[Pre-correction family workflow](https://github.com/mitinsany/rrdcached-php/actions/runs/48099872715)
passed for `cfaf3f3`; it does not certify the subsequent correction pass.

## Final correction workflow

[Run 48103792344](https://github.com/mitinsany/rrdcached-php/actions/runs/48103792344)
checks code commit `4bf10f57c681629097c6ac7b8b2cd1499c6617e9`, including
all 14 older release minima, highest/lowest tooling for the modern line and
TCP/Unix daemon integration. Consult the linked run for its recorded conclusion;
a run in progress must not be treated as passed. Later documentation-only
commits retain the same library, tests, workflow and candidate commit catalog.

All 15 annotated tags have been created locally and verified against the catalog.
They have not been pushed; GitHub Releases and Packagist publication remain pending
the publication decision.

## MIT metadata update

The owner subsequently requested MIT. All release targets changed only LICENSE,
the Composer license field, README and changelog. The src, tests and workflow
Git trees are byte-identical to their tested code snapshots. Machine-readable
results preserve `tested_commit` separately from the new MIT tag target.
Composer selection is checked again against the updated annotated local tags.
