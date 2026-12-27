# Contributing

Thank you for your interest in Open Factory Runtime. This guide covers the
repository layout, how to build and test, and the conventions changes are held to.

## Principles

- **The spec decides.** Conformance to the Open Factory Spec comes first. Use the
  spec's own terms and primitives before borrowing models from other systems.
- **Label every gap.** Where the spec is silent, quote the spec to show it, follow
  [Warp's Factories documentation](https://docs.warp.dev/factories) where it
  answers, and record the choice in [docs/spec-conformance.md](docs/spec-conformance.md).
- **Keep the boundary.** ofr is a runtime. Dashboards, accounts, branching
  strategies and repository management belong to other tools or to factories.
- **Simple first.** Prefer the canonical, well-known approach, and handle similar
  things the same way.

## Repository layout

| Path | Contents |
| --- | --- |
| `crates/ofr-ofs` | The spec library: load (§2, §3), validate (schemas, §5), resolve (§4), and the starter factory as data |
| `crates/ofr-ofs/schemas` | The spec's JSON Schemas, vendored byte for byte. Do not edit. |
| `crates/ofr-ofs/tests/corpus` | The conformance corpus: `valid/` factories with their resolved run specs, and `invalid/` factories with their exact diagnostics |
| `crates/ofr-types` | The `/v1` API contract: ids, run states, activity, request and response bodies |
| `crates/ofr-core` | Tasks, runs, the blueprint walk with gates, the built-in orchestrator, the per-run MCP control server, automations, restart recovery, and the adapter traits |
| `crates/ofr-store-sqlite` | Store adapter: SQLite |
| `crates/ofr-secrets-env` | Secrets adapter: `ofrd`'s environment |
| `crates/ofr-runner-docker` | Runner adapter: local Docker |
| `crates/ofr-harness-kit` | What harness adapters share: finding agents on the host, talking to them over pipes and JSON-RPC, and writing their files |
| `crates/ofr-harness-claude-cli` | Harness adapter: `claude -p` |
| `crates/ofr-harness-codex` | Harness adapter: `codex app-server` |
| `crates/ofr-harness-gemini` | Harness adapter: `gemini` headless |
| `crates/ofr-harness-pi` | Harness adapter: `pi --mode rpc` |
| `crates/ofr-harness-acp` | Harness adapter: any agent that speaks the Agent Client Protocol |
| `crates/ofr-harness-uhp` | Harness adapter: any server that speaks the Unified Harness Protocol |
| `crates/ofr-forge-github` | Forge adapter: GitHub |
| `crates/ofr-integration-slack` | Integration adapter: Slack |
| `crates/ofr-integration-linear` | Integration adapter: Linear |
| `crates/ofrd` | The daemon, its `/v1` server and its ingress listener |
| `crates/ofr-client` | The `/v1` client the CLI uses |
| `crates/ofr` | The `ofr` command line |
| `crates/ofr-conformance` | Execution cases: real factories run in Docker against scripted stand-ins: `stub-claude` for `claude`, and `stub-agent` for every other harness |

## Building

ofr requires Rust 1.89 or later.

```sh
cargo build
```

## Testing

```sh
cargo fmt --all --check
cargo clippy --all-targets --locked -- -D warnings
cargo test
```

`cargo test` runs the conformance corpus and the execution cases. The execution
cases need Docker and are skipped without it, unless `OFR_REQUIRE_DOCKER=1` is
set, as CI sets it.

After an intended change to diagnostics or resolution, regenerate the expected
files and review the diff:

```sh
UPDATE_EXPECT=1 cargo test
git diff crates/ofr-ofs/tests/corpus
```

CI runs formatting, Clippy, the full test suite with Docker, and checks that the
starter factory written by `ofr init` validates.

## Updating the spec version

The schemas in `crates/ofr-ofs/schemas` are copied from
[warpdotdev/open-factory-spec](https://github.com/warpdotdev/open-factory-spec).
To move a version to a new spec commit, copy the new files, update
`SpecVersion::commit` in `crates/ofr-ofs/src/lib.rs`, and run the conformance
corpus. A new version gets a folder and a `SpecVersion` of its own.

## Pull requests

- Name branches after what the change does.
- Keep each pull request to one change, with tests.
- Update the documentation in the same pull request when behaviour changes,
  including [docs/spec-conformance.md](docs/spec-conformance.md) for any choice
  made where the spec is silent.

## Security

Report vulnerabilities privately; see [SECURITY.md](SECURITY.md).

## License

By contributing, you agree that your contributions are licensed under the
[Apache License, Version 2.0](LICENSE).
