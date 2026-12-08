# Review decisions

Independent review covered the whole refactor and prepared historical snapshots.
One correction pass addresses all critical and important findings; every behavioral
finding was reproduced with a failing regression before its correction.

| Finding | Resolution |
| --- | --- |
| Raw CREATE and option operands can bypass non-overwrite protection | Every CREATE constructor inserts a standalone `-O` directly after the filename. Real daemon tests verify both raw batch and named creation preserve existing data. |
| Caller-owned argument references can change validated commands | Copy validated scalar values into a fresh array before storing them. |
| Recursive CREATE emits an extra daemon hint | An ordinary rejection closes the ambiguous connection; BATCH attaches only the exact known hint to its immediately preceding matching indexed error. Unknown unnumbered lines still fail closed. |
| PHP 5.4 line running on modern PHP can retain a connection after native Error | Add Throwable cleanup catches after Exception catches, using PHP 5.4-compatible syntax. Exercise both client writes and transport callbacks on modern PHP. |
| Binary metadata can exceed the aggregate response limit | Charge status, metadata, descriptors, binary data and terminators against one 64 MiB wire budget before retaining/reading more data. |
| Named IPv6 scopes are rejected | Accept named and numeric scopes while retaining endpoint and port validation. |
| PHP 7.0/7.1 custom transport migration is incomplete | Include complete exact interface signatures in v4/v5 changelogs and release notes. |

## Deferred minor

A dedicated committed regression for CREATE success followed by UPDATE failure
in `createAndUpdate` remains deferred. Manual review verified exactly two writes
and a synchronized subsequent STATS; committed tests already cover success and
CREATE rejection. This is a test coverage improvement, not a known implementation
defect. It was not added to the critical/important correction pass.

## Publication and hosted checks

The reviewer could not certify Packagist installation before public tags exist.
Local annotated-tag Composer fixtures verify selection, exact commits and real
runtime autoloading; they do not claim Packagist publication. Stable tag pushes
and GitHub Releases remain a separate publication decision.

Hosted results certify only their exact head commit. The validation record links
completed runs and distinguishes earlier runs from the final correction pass.

## Architecture and compatibility rulings

- Work remains in the explicitly requested `/home/hunter/my/rrdcached-php`
  checkout on the isolated feature branch, rather than another worktree.
- ResponseReader accepts reader callables, keeping parsing independently testable
  without introducing another transport abstraction.
- Exact-byte reads serve FETCHBIN; binary payloads are never split as text lines.
- The PHP 5.4 foundation omits FETCHBIN; v6 (PHP 7.2) restores it with portable
  endian decoding. Older consumers must migrate to text FETCH or select v6+.
- SPDX GPL-3.0 was normalized to GPL-3.0-only without asserting a later-version
  licensing grant.
- Language features are adopted when useful. Rejected features and their reasons
  are recorded in the PHP language roadmap; the blocking client does not acquire
  artificial asynchronous infrastructure.

## Subsequent owner decision: MIT

The owner requested MIT for the refactored releases. LICENSE and Composer
metadata now declare MIT in all 15 unpublished release targets. The only external
commit found (`f4987a2`) changed `continue` to `continue 2` in the deleted legacy
batch handler; that handler is absent from the refactored release trees.
Historical GPL snapshots are preserved. Local unpublished tags were updated;
their previous annotated tag objects remain under `refs/archive/pre-mit/`.
