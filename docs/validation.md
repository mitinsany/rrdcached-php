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
