# Changelog

Versions are derived from immutable Git tags. The PHP requirement is recorded in
the `composer.json` belonging to each tag; no explicit Composer `version` field
is used.

## Unreleased

### Documentation

- Documented the proposed separation of transport, commands, response parsing,
  client operations and batches.
- Reviewed language features in every PHP minor release from 5.4 through 8.6
  and recorded their applicability in [the language roadmap](docs/php-language-roadmap.md).
- Set the planned legacy baseline to PHP 5.4 and replaced the proposed jump
  directly to PHP 8.2 with successive, justified modernization steps.

No library implementation changes or stable releases have been made as part of
this refactor yet. PHP compatibility remains to be established by tests.

Future release entries will state the minimum PHP version, concrete code and
behavior changes, breaking changes, migration examples and actual validation.
Planned changes belong in the roadmap, not in published release entries.
