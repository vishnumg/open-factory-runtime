# open-factory-runtime

`ofr` is a Rust runtime for the [Open Factory Spec](https://github.com/warpdotdev/open-factory-spec)
v0.1, written in the spec's own terms. The architecture and roadmap live on the
[architecture page](https://claude.ai/artifact/8EDKipwfytgS9iQ2Ci4UWF).

This is **phase 1, the spec library**: load, validate and resolve a factory, offline.
Running factories (the `ofrd` daemon, runs, adapters) starts in phase 2.

## Use it

```sh
cargo install --path crates/ofr

ofr init my-factory        # write a starter factory
ofr validate my-factory    # check it against the spec
ofr config my-factory      # print every worker's and stage's resolved run spec
```

### `ofr init [DIR] [--name NAME]`

Writes a valid starter factory, like `create-react-app` or `cargo new`. It has a
foreman, triage, implement and review workers, a small blueprint
(triage → implement → review → handoff, with an approval gate) and a Linux runner.
They are ordinary files to edit. ofr gives meaning only to the foreman, so the
other roles are content, not runtime concepts. It never overwrites a file.

### `ofr validate [DIR]`

Checks every file against the spec's JSON Schemas and every cross-file rule in §5.
Each problem names its file, line, column and rule:

```text
workers/second/worker.md:2:1: error[§5.2]: exactly one worker may be the foreman, but `foreman` and `second` both are
factory.yaml:6:3: error[schema]: unknown field `modle` in `workerDefaults`
  help: core objects reject unknown keys; put runtime-specific settings under an `x-` key (§1)
```

MUST rules are errors and SHOULD rules are warnings.

### `ofr config [DIR] [NAME...]`

Prints the resolved factory, the way `docker compose config` does. For every
worker and blueprint stage it shows the run spec that results from the §4
inheritance chain. Each value carries a `# file:line` comment saying where it
came from. Pass worker or stage names to print only those.

```yaml
workers:
  implement:
    harness:
      type: claude-code         # factory.yaml:15
      model: claude-sonnet-5-5  # factory.yaml:16
    runner:                     # factory.yaml:17
      name: linux-standard
```

### Exit codes and JSON

| Code | Meaning |
| --- | --- |
| 0 | Valid (warnings allowed) |
| 1 | The factory has errors |
| 2 | ofr could not validate it: no such directory, no `factory.yaml`, an unsupported `schemaVersion`, an unreadable file, or bad usage |

`--json` on any command prints machine-readable output instead of text.

## Spec version

ofr reads `schemaVersion: "0.1"` only. The schemas are vendored byte for byte from
open-factory-spec commit
[`a2e08ab`](https://github.com/warpdotdev/open-factory-spec/tree/a2e08ab586c0c962b19a74cec89781c8bd6f88fa)
in [`crates/ofr-ofs/schemas`](crates/ofr-ofs/schemas). Warp Factories' own
`v1alpha1` format is a different format: ofr names it and stops with exit code 2.

## Where the spec is silent: ofr's choices

- **The default harness is `claude-code`.** A bare `model: <id>` selects `<id>` on the
  runtime's default agent harness (§4), which for ofr is claude-code (`claude -p`).
- **`model: <harness>:<model>`** is also accepted, such as `model: codex:gpt-5`. ofr
  splits on the colon only when the prefix is a harness type the spec names (`oz`,
  `claude-code`, `codex`, `gemini`, `pi`), so model ids with their own colons, such as
  `custom:my-endpoint`, stay whole. The spec's `harness: {type, model}` form is
  always available, and the starter uses it.
- **Factory-wide `mcpServers` always apply.** Servers at the top of `factory.yaml` are
  granted to every worker. `workerDefaults.mcpServers` and a worker's `mcpServers`
  replace only the inherited map (§4). This follows Warp's
  [factory-as-code docs](https://docs.warp.dev/factories/factory-as-code/).
- **Every `runner` field must name an existing `runners/<name>.yaml`**, in
  `workerDefaults`, `scorerDefaults`, workers, automations, scorers and a suite's
  `correctnessScorer`. §5.2 states this for workers, and the schema describes every
  `runner` field the same way.
- Under literal §4 rules, a `model:` or `harness:` override keeps inheriting
  `reasoningLevel` and `auth` until they are set or cleared with `null`.

These follow from the spec and are not choices: a run gets every non-deferred
repository plus its `requiredRepos` (§5.1), and a worker without a `networkPolicy`
gets the factory's (§5.1).

## Layout

| Path | What it is |
| --- | --- |
| `crates/ofr-ofs` | The library: load (§2, §3), validate (schemas, §5), resolve (§4), and the starter factory as data |
| `crates/ofr` | The `ofr` command line |
| `crates/ofr-ofs/tests/corpus` | The conformance corpus: `valid/` factories with their resolved run specs, and `invalid/` factories with their exact diagnostics |

Run `cargo test` to run the corpus. After an intended change to messages or
resolution, run `UPDATE_EXPECT=1 cargo test` and review the diff of the expected files.

## License

Apache-2.0. The vendored schemas are MIT, from the Open Factory Spec.
