# MIR-06.1R recovery checkpoint

Archived on 2026-12-31 from `MIR-06.1R-mirror-infra-checkpoint.zip` (snapshot dated 2026-12-11).

MIR-06.1R isolated mirror infrastructure snapshot. Contains only mirror/run.py and this README. No product edits, migrations, frontend patches, credentials, runtime data, logs, database files, or fixture content.
SHA-256 mirror/run.py: 9b3d4d082dd9a2573241ba3a373e85addfff716b808bc0eab083c8f5c01f8b94

## Recovery boundaries

- Archive only; do not merge into production or deploy this branch.
- Backend baseline: `215117e78a219262aeb3d1e2abb1ed691b224a0e`; frontend baseline: `f54a63b6e96be00c971a2d12c6a0ec92609aa562`.
- This snapshot is Windows-specific and incomplete. `mirror.fixture`, `mirror.static_server`, private settings, and the isolated fixture environment were not supplied; they are not present in the pinned backend baseline. Do not invent replacements or run the launcher until prerequisites and isolation are verified.
- The supplied Python file passed syntax parsing and its SHA-256 matched the provided README. No integration test, database operation, runtime launch or production change was performed. UAT readiness is not established.
