# Release Notes

The newest release is on [PyPI](https://pypi.org/project/uni-db/) and [crates.io](https://crates.io/crates/uni-db). To move a store to it, follow [Upgrading](guides/upgrading.md).

## Versions

All packages are released together under one version: the Rust crates, the Python packages `uni-db` and its variants, `uni-pydantic`, and the command-line tool. Use the same version of each.

A version has the form `MAJOR.MINOR.PATCH`:

| Part | What to expect |
|---|---|
| **Major** (7.0.0) | Changes that can break your code or make a store unreadable for older releases. Read the notes and take a backup. |
| **Minor** (5.3.0) | New features, and changes of behavior that the notes list first. |
| **Patch** (7.0.1) | Corrections. A statement that gave a wrong answer gives another one, and one that silently did nothing can become an error. |

So a correction may change results in any release. Pin the exact version in production, and read the notes before you change it. Major releases have followed each other quickly, and there is no fixed schedule.

**Stores.** A new release opens stores of older ones. The reverse is not promised in any release, so keep a backup from before the upgrade.

**Corrections** are made in the newest release only; older lines get none.

**Deprecated** names keep working until the major release that the notes name.

**Minimum versions** of Python and Rust can rise in a major release. For 7.x they are Python 3.12 and Rust 1.97.

## Notes of each release

| Version | Date | Main change |
|---|---|---|
| [7.1.1](https://github.com/rustic-ai/uni-db/blob/main/docs/release_notes/RELEASE_NOTES_7.1.1.md) | 2026-12-31 | Builds on macOS; any name, `file://` addresses and plugin directories on Windows; the first 7.1 release of the Python packages |
| [7.1.0](https://github.com/rustic-ai/uni-db/blob/main/docs/release_notes/RELEASE_NOTES_7.1.0.md) | 2026-12-30, Rust packages only | Corrects wrong answers and lost or stale rows; mends stores at the first open |
| [7.0.1](https://github.com/rustic-ai/uni-db/blob/main/docs/release_notes/RELEASE_NOTES_7.0.1.md) | 2026-12-28 | Constraints are checked when the statement ends |
| [7.0.0](https://github.com/rustic-ai/uni-db/blob/main/docs/release_notes/RELEASE_NOTES_7.0.0.md) | 2026-12-27 | Inputs are honored or refused; stricter constraints; authorization of every statement |
| [6.0.0](https://github.com/rustic-ai/uni-db/blob/main/docs/release_notes/RELEASE_NOTES_6.0.0.md) | 2026-11-24 | One writer per store; object stores; indexes on dates, points and map keys |
| [5.3.0](https://github.com/rustic-ai/uni-db/blob/main/docs/release_notes/RELEASE_NOTES_5.3.0.md) | 2026-11-20 | Search gives the same answer before and after a flush |
| [5.2.1](https://github.com/rustic-ai/uni-db/blob/main/docs/release_notes/RELEASE_NOTES_5.2.1.md) | 2026-11-16 | Works on Windows again |
| [5.2.0](https://github.com/rustic-ai/uni-db/blob/main/docs/release_notes/RELEASE_NOTES_5.2.0.md) | 2026-11-15 | Faster Locy programs |
| [5.1.0](https://github.com/rustic-ai/uni-db/blob/main/docs/release_notes/RELEASE_NOTES_5.1.0.md) | 2026-11-11 | Entities and facts from text, with local models |
| [5.0.0](https://github.com/rustic-ai/uni-db/blob/main/docs/release_notes/RELEASE_NOTES_5.0.0.md) | 2026-10-28 | Results that do not depend on the plan or a flush; storage and transaction recovery |
| [4.1.1](https://github.com/rustic-ai/uni-db/blob/main/docs/release_notes/RELEASE_NOTES_4.1.1.md) | 2026-09-24 | Locy timeouts and typed refusals; a text search that could hang |
| [4.1.0](https://github.com/rustic-ai/uni-db/blob/main/docs/release_notes/RELEASE_NOTES_4.1.0.md) | 2026-09 | Limits that take effect |
| [4.0.0](https://github.com/rustic-ai/uni-db/blob/main/docs/release_notes/RELEASE_NOTES_4.0.0.md) | 2026-09-18 | Failed reads are errors, not answers |
| [3.4.0](https://github.com/rustic-ai/uni-db/blob/main/docs/release_notes/RELEASE_NOTES_3.4.0.md) | 2026-08-11 | Relationship variables in path patterns |
| [3.3.0](https://github.com/rustic-ai/uni-db/blob/main/docs/release_notes/RELEASE_NOTES_3.3.0.md) | 2026-08-08 | One Locy evaluator; scores that sort by relevance |
| [3.2.0](https://github.com/rustic-ai/uni-db/blob/main/docs/release_notes/RELEASE_NOTES_3.2.0.md) | 2026-08-03 | Graph algorithms in plugins; the storage backend built directly on Lance |
| [3.0.1](https://github.com/rustic-ai/uni-db/blob/main/docs/release_notes/RELEASE_NOTES_3.0.1.md) | 2026-07-14 | Compute interface for plugins |
| [3.0.0](https://github.com/rustic-ai/uni-db/blob/main/docs/release_notes/RELEASE_NOTES_3.0.0.md) | 2026-07-13 | Plugin interface reduced to what works; triggers; text analyzers |
| [2.5.0](https://github.com/rustic-ai/uni-db/blob/main/docs/release_notes/RELEASE_NOTES_2.5.0.md) | 2026-07-03 | Hybrid search in the Python OGM; `ef_search` |
| [2.4.1](https://github.com/rustic-ai/uni-db/blob/main/docs/release_notes/RELEASE_NOTES_2.4.1.md) | 2026-06-28 | Learned-sparse vectors |
| [2.3.0](https://github.com/rustic-ai/uni-db/blob/main/docs/release_notes/RELEASE_NOTES_2.3.0.md) | 2026-06 | Multi-vector search |
| [2.2.0](https://github.com/rustic-ai/uni-db/blob/main/docs/release_notes/RELEASE_NOTES_2.2.0.md) | 2026-06 | Durability and security corrections |
| [2.1.0](https://github.com/rustic-ai/uni-db/blob/main/docs/release_notes/RELEASE_NOTES_2.1.0.md) | 2026-06 | Faster ingest and `MERGE`; durable Locy rules |
| [2.0.0](https://github.com/rustic-ai/uni-db/blob/main/docs/release_notes/RELEASE_NOTES_2.0.0.md) | 2026-06-04 | Serializable transactions, forks and plugins |

The [folder of all notes](https://github.com/rustic-ai/uni-db/tree/main/docs/release_notes) also has 2.2.1, a correction of 2.2.0, and files for versions that were never published: 2.4.0, 3.1.0 and 4.2.0. Their changes are in the next release after them. Releases before 2.0 have no notes; see the [releases on GitHub](https://github.com/rustic-ai/uni-db/releases).
