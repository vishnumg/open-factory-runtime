# {{name}}

An [Open Factory Spec](https://github.com/warpdotdev/open-factory-spec) 0.1
factory, created by `ofr init`. Every file is yours to edit.

| Path | What it is |
| --- | --- |
| `factory.yaml` | Repositories, defaults for every worker, and the blueprint |
| `workers/<name>/worker.md` | One worker each: settings above `---`, its prompt below |
| `stages/<name>.md` | Prompts for the blueprint's stages |
| `runners/linux-standard.yaml` | The sandbox workers run in |

The blueprint runs triage → implement → review → handoff. The review stage
has an approval gate where a person approves the change or asks for more.

Next steps:

1. Add your repositories to `repositories` in `factory.yaml`.
2. Edit the workers' prompts and the stage prompts for your team.
3. Run `ofr validate` after each change, and `ofr config` to see the final
   settings each worker and stage runs with.
