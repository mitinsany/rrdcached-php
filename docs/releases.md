# Release procedure

The package version comes exclusively from immutable Git tags such as `v1.0.0`.
Do not add `version` to composer.json. Each tag contains its own PHP and dependency
constraints; Composer chooses a compatible tag when the consumer's constraints
allow it. A lock file remains fixed until dependencies are updated.

1. Finish the code and regression tests. Run unit tests on every PHP minor in
   the declared range, and TCP/Unix integration on its minimum and maximum PHP.
2. Validate Composer metadata, dependency-highest/lowest resolution, clean
   production installs, syntax and package archives. Resolve and pin appropriate
   PHPUnit majors in a lowest-tools check; ancient PHPUnit releases may declare
   overly broad PHP constraints and cannot run on current PHP.
3. Update CHANGELOG from the actual diff: PHP minimum before/after, concrete
   language adoption, API/behavior changes, fixes, breaking changes and migration
   examples. Include actual successful CI run links; do not claim pending runs
   passed.
4. Get the release commits reviewed. The first refactored stable version is
   proposed as v1.0.0; later minimum-PHP increases advance the major. Decide exact
   version-to-PHP mappings from implemented modernization stages, not a fictional
   correspondence between PHP and package version numbers.
5. Once publication is authorized, create an annotated tag at the exact reviewed
   commit (`git tag -a vX.Y.Z COMMIT -m 'Release vX.Y.Z'`), verify its contents,
   then push that specific tag. Never move or reuse a published tag. Publish
   release notes from the matching changelog entry and verify Packagist indexing.
6. Old tags remain installable. Create a maintenance branch from the appropriate
   tag only for needed backports and rerun that branch's full matrix.

For a consumer willing to select two major lines, `^1.0 || ^2.0` allows both;
`^1.0` stays on the old API even on new PHP. Additional majors require widening
the constraint. Modern PHP may still run older releases; do not impose artificial
upper constraints to force an upgrade. Unsupported future PHP may be bounded
until it is tested.
