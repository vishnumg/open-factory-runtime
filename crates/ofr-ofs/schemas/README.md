# Vendored Open Factory Spec schemas

These JSON Schemas are copied byte for byte from
[warpdotdev/open-factory-spec](https://github.com/warpdotdev/open-factory-spec),
under the MIT license in [LICENSE](LICENSE):

| Spec version | Folder | Commit |
| --- | --- | --- |
| 0.1 | this one | `a2e08ab586c0c962b19a74cec89781c8bd6f88fa` |
| 0.2.0 | [`0.2.0`](0.2.0) | `131a6e04ef01c287967a0470a55a9cf48b05b907` |

Do not edit them: to move a version to a new spec commit, copy the new files,
update the commit here and in `SpecVersion::commit` in `src/lib.rs`, and run the
conformance corpus. A new version gets a folder and a `SpecVersion` of its own.
