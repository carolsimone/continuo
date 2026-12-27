# `agent-chat`
One sentence per line, so git merges edits to different sentences.

`agent-chat` — chat and agent gRPC backend; hosts the conversational LLM interface used by the UI.
It runs the `continuo` CLI for each approved tool call, giving a mutating call a stable request id (a UUIDv5 of the thread and the call) through `CONTINUO_REQUEST_ID`, so a call run twice starts one run.
Its tools are the commands `continuo describe` prints at start, less `describe` itself and the ones marked `"not_for_chat": true` (the three `erase` commands, failed-log erasure), so the model is never offered such a command and a call to one is refused as an unknown tool.
It does not start when an argument or a chat flag of one of those tools gives a parameter name outside `^[a-zA-Z0-9_.-]{1,64}$`, since Anthropic's API then refuses every message; the error names the command and the argument.
Its tests build the tools from `adapters/cliexec/testdata/describe.json`, a copy of what the CLI prints, which `make -C cli describe-copy` writes and a test of `cli` compares.
A tool's parameters are its command's positionals and only the flags the command marks for the chat (`node full-refresh`'s repeatable `--acknowledge`, a list); the chat sets no other flag, and any value beginning with `-`, or a chat-flag value holding whitespace or a control character, is refused.
The objects to acknowledge are the `blocking_objects` that `continuo node history` lists on a seed task stopped with `unowned_dependents`.
With `LLM_PROVIDER=anthropic` it supports the current Claude models (`claude-haiku-5-5`, `claude-sonnet-5-5`, `claude-opus-5-5`, `claude-fable-5-2`): every request asks for adaptive thinking whose blocks the API drops, instead of rejecting the request, when their earlier history changed (`block_binding.prefix_mismatch_behavior: drop_block`, beta `thinking-binding-controls-2026-08-01`), for effort `medium` and for at most 16,000 tokens an answer.
The session stores each block of an answer as its own row of the thread, in the answer's order (a `thinking` row per thinking block, empty text included), stores an answer's tool results after all its tool calls, and the adapter sends every row back unchanged, in the same place.
A Model refusal stores none of the refused answer, marks the rows its turn wrote `refused` (left out of every later request, still shown) and writes a `model_refusal` notice, followed by an empty `final`; an answer cut off at its token limit is stored as it came (less a block the limit cut short), each of its tool calls with a result saying it did not run, followed by a `cut_off` notice.
A notice is a `notice` row of the thread, shown to the person live and in a replayed history, and never sent to the model.
`continuo_chat_model_answers_total` counts every model answer by `model`, `stop_reason` and `category`, with no `tenant` label.
`docs/arch/components/agent-chat.md` ("Model answers") states the rules in full.

## Ports

`main` binds every port the component listens on before its first outgoing connection, and serves each one once what it serves exists (`docs/arch/04-component-ownership.md`, "Port Binding Convention").
