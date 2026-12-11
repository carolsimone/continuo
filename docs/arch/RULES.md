# Architecture pack rules
One sentence per line, so git merges edits to different sentences.

This folder is the architecture pack: a description of what the system does today, written for a reader who knows nothing about it.
The pack ranks below the code, the tests and the repository's own instructions: where it disagrees with them, it is the pack that is wrong, and you fix it.

## When you change the system

1. Before you change code, read the pack files that describe the area you change.
2. When the change alters what a component does, its interfaces, the data it owns, the messages it sends or reads, the calls it makes or how it is deployed, update every pack file that describes that behaviour, in the same pull request.

Done when every pack file that describes the changed behaviour states it as the code now has it.

## How the pack is laid out

| File | What it holds |
|---|---|
| `01-topology.md` | The static view: every component, the data stores and the paths between them, and the rules that hold across components. |
| `02-interaction-matrix.md` | Who talks to whom: the dependency matrix, the stream matrix (producers and consumers) and each component's outbound calls. |
| `03-sequence-flows.md` | Numbered flows across components, each a sequence diagram with the text that explains it. |
| `04-component-ownership.md` | One row per component (the state it owns, the server interface it serves, the streams it reads and writes), then the conventions every component follows. |
| `05-error-classification.md` | How errors are classified: which are permanent, who raises them, who recognises them, and what a consumer does with each class. |
| `06-<topic>.md` and later | One cross-cutting flow each, too large for `03-sequence-flows.md`. |
| `components/<component>.md` | One file per component, laid out as below. |
| `streams.md` | Every stream, consumer group, shared vocabulary and payload convention. |
| `metrics.md` | Every metric series, its labels and where it is read. |
| `diagrams/` | Rendered diagrams too large for a Markdown file. |

A fact lives in the file whose subject it is; another file links to it rather than repeating it.
So the attempts the worker runs are listed in `components/worker.md`, "What it runs", alone, and the worker protocol's versions are named in `components/execution-controller.md`, "Worker port", alone: `TestTheWorkerProtocolVersionIsStatedInOneFile` fails a worker protocol version number in any other Markdown file but the changelogs, and a "Worker port" whose Hello line does not state `pkg/workerprotocol.ProtocolVersion` as the current version, or that marks another version as the current one.

## Adding a new component

1. Create `components/<component>.md` with these sections, in this order, leaving out a section that does not apply:
   - **Purpose**: what the component does and why it exists, in a few sentences.
   - **Package Structure**: its folders and what each holds.
   - **Owned Storage**: every table, collection, object prefix or key it owns, with the columns or fields that matter.
   - **Inbound Interfaces**: each stream it consumes with its consumer group, each server interface it serves, each HTTP route.
   - **Outbound Calls**: each stream it produces and each call it makes to another component.
   - **Processing**: its main flows, step by step.
   - **Configuration**: every setting it reads, its default and what an invalid value does.
   - **Observability**: its metrics, logs and health checks.
   - **Decisions**: each choice a reader would question, with its reason.
   - **Lifecycle**: start-up checks, readiness and shutdown.
2. Add it to the static view and the ownership boundaries of `01-topology.md`.
3. Add its row and column to the matrices of `02-interaction-matrix.md`, and its outbound calls.
4. Add its row to `04-component-ownership.md`.
5. Add each stream, consumer group and vocabulary value it introduces to `streams.md`, and each metric series to `metrics.md`.
6. Add a numbered flow to `03-sequence-flows.md` for each flow it takes part in with other components.
7. When it consumes streams, add how it classifies their errors to `05-error-classification.md`.

Done when the component appears in every shared file whose subject it touches, and its own file has every section that applies.

## How to write

- **Current state.**
  Write in the present tense what the system does now.
  The pack holds no history ("previously", "used to", "was renamed", "after the change"), no plans ("will be added", "planned", "TODO") and no removed feature.
  A runtime "will" ("the consumer retries once the store answers") is fine, and so is describing a value that is absent today as absent.
- **Self-contained.**
  A reference names the mechanism (the function, the field, the setting), never a section number or an edit that only makes sense next to another text.
- **Mermaid sequence diagrams carry no raw `;` or `#`** in a message, a note or a block label: `;` ends a statement and breaks the whole diagram, and `#` drops the rest of the line.
  Write `,` or `<br/>` instead, or the entity codes `#59;` and `#35;` inside a quoted string.
- **One sentence per line.**
  Every Markdown file of the pack declares the rule on the line under its title, and `make guards` fails one that does not (`TestEveryArchPackFileDeclaresOneSentencePerLine`).
  A paragraph, a list item or a quote puts each sentence on a line of its own, so git merges edits to different sentences and a diff shows which sentence changed.
  A table row, a code block and a diagram stay as they are, and `make guards` fails any other line that starts a second sentence (`TestOneSentencePerLine`).
