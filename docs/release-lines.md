# Prepared release lines

These are prepared targets for review; stable tags have not been published.
Each candidate preserves its own syntax, PHP constraint, tests and workflow.
The package version and the minimum PHP version are different numbers.

| Proposed tag | Minimum PHP | Changes | Commit |
| --- | --- | --- | --- |
| [v1.0.0](release-notes/v1.0.0.md) | 5.4 | Transport, commands, responses, client, batch, tests and CI foundation | `92a17ee` |
| [v2.0.0](release-notes/v2.0.0.md) | 5.5 | finally cleanup | `4ec9bb1` |
| [v3.0.0](release-notes/v3.0.0.md) | 5.6 | Constant arrays and variadic Batch::of | `7ee9602` |
| [v4.0.0](release-notes/v4.0.0.md) | 7.0 | Scalar/return types and strict callers | `eeae185` |
| [v5.0.0](release-notes/v5.0.0.md) | 7.1 | Nullable/void/iterable contracts | `719e4df` |
| [v6.0.0](release-notes/v6.0.0.md) | 7.2 | Bounded endian-aware FETCHBIN | `0aee13d` |
| [v7.0.0](release-notes/v7.0.0.md) | 7.3 | Monotonic total deadlines | `5b083b5` |
| [v8.0.0](release-notes/v8.0.0.md) | 7.4 | Typed properties | `bf39502` |
| [v9.0.0](release-notes/v9.0.0.md) | 8.0 | Constructor promotion, match and named arguments | `3eabc19` |
| [v10.0.0](release-notes/v10.0.0.md) | 8.1 | Enums, readonly fields, lists and first-class callables | `5e578b3` |
| [v11.0.0](release-notes/v11.0.0.md) | 8.2 | Final readonly value classes | `8e91db4` |
| [v12.0.0](release-notes/v12.0.0.md) | 8.3 | Override and typed constants | `7be01e7` |
| [v13.0.0](release-notes/v13.0.0.md) | 8.4 | Property hooks and asymmetric visibility | `f27936d` |
| [v14.0.0](release-notes/v14.0.0.md) | 8.5 | NoDiscard batch result handling | `f22c52a` |
| [v15.0.0](release-notes/v15.0.0.md) | 8.6 | Time\Duration and explicit endian modifiers | `7755a84` |

All lines currently bound untested PHP 8.7 and later with `<8.7`. Modern PHP can still run older compatible lines. A caller using `^1.0` stays on the first major; an application explicitly permitting multiple majors can let Composer select the highest compatible tag.

The machine-readable [candidate manifest](release-candidates.json) identifies exact commits. `source_commit` records the original implementation stage; `prepared_commit` records its initial release preparation. `commit` is the exact tag target after review fixes, including the explicitly recorded safety and protocol corrections. The archive audit checks all changed paths and retests the resulting library source.

See [validation](validation.md) for actual test evidence. Publication is a separate operation: create annotated tags at the exact candidate commits, push only the selected tags after approval, and publish the matching release notes. Never retarget an existing tag.
