# uni-db 7.1.1

Changes since [7.1.0](RELEASE_NOTES_7.1.0.md).

## Fixed

- **The Rust crate `uni-db` compiles on macOS.** With its default features, 7.1.0 stopped there with
  `error[E0275]: overflow evaluating the requirement` in `uni-query`. Linux and Windows were not affected.

## Python packages

7.1.0 was published for Rust only, because its macOS wheels could not be built. For `uni-db`, its variants and
`uni-pydantic`, 7.1.1 follows 7.0.1 and brings everything in the [7.1.0 notes](RELEASE_NOTES_7.1.0.md). Read
[Before you upgrade](RELEASE_NOTES_7.1.0.md#before-you-upgrade) there first.

Stores are the same as in 7.1.0.
