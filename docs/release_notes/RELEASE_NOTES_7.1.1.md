# uni-db 7.1.1

Changes since [7.1.0](RELEASE_NOTES_7.1.0.md).

## Fixed

- **The Rust crate `uni-db` compiles on macOS.** With its default features, 7.1.0 stopped there with
  `error[E0275]: overflow evaluating the requirement` in `uni-query`. Linux and Windows were not affected.
- **A list with an item that is no number is refused as a vector**, also when the numbers before that item are as
  many as the column declares. The encoder of a vector column took `[0, 0, ""]` as `[0, 0]`. Statements check the
  value before that and already refused it.

### On Windows

- **A label, relationship type or index may have any name.** One with `:`, `*`, `<`, `>`, `|` or `"`, one that
  ends in a dot and one that Windows keeps for a device (`Con`, `Nul`, `Com1`) had a file name that Windows does
  not take: the write was accepted and its flush failed. New files of such names are called differently, on every
  system. See [Before you upgrade](#before-you-upgrade).
- **A store can be opened by a `file://` address.** `file:///C:/data/db` was refused as an invalid address.
  `file://server/share` is refused with the hint to give the path itself.
- **A path that Windows returned resolved, such as `\\?\C:\data`, is the same as `C:\data`.** Rust's `canonicalize`
  returns that form. A bucket root given so was refused with "does not contain" for a store inside it.
- **A plugin can be granted a directory.** `Filesystem` patterns now name a drive, as in `C:/data/**`; before,
  no list but `**` matched any file. A pattern without a drive matches nothing there.
- **The error for a store that is open elsewhere names the process that holds it**, as it does on other systems.
- **The `uni` command no longer overflows its stack** on some statements in a debug build, and takes paths of more
  than 260 characters where the system
  [allows them](https://rustic-ai.github.io/uni-db/getting-started/installation/#system-requirements).

## Before you upgrade

A label or relationship type whose name has one of the characters above, ends in a dot or is that of a device
keeps the files it has. Files made for such a name by 7.1.1 are not found by earlier releases: do not go back to
one after writing it. Stores without such names are the same as in 7.1.0.

## Python packages

7.1.0 was published for Rust only, because its macOS wheels could not be built. For `uni-db`, its variants and
`uni-pydantic`, 7.1.1 follows 7.0.1 and brings everything in the [7.1.0 notes](RELEASE_NOTES_7.1.0.md). Read
[Before you upgrade](RELEASE_NOTES_7.1.0.md#before-you-upgrade) there first.
