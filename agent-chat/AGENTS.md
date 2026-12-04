# `agent-chat`
One sentence per line, so git merges edits to different sentences.

`agent-chat` — chat and agent gRPC backend; hosts the conversational LLM interface used by the UI.
It runs the `continuo` CLI for each approved tool call, giving a mutating call a stable request id (a UUIDv5 of the thread and the call) through `CONTINUO_REQUEST_ID`, so a call run twice starts one run.
A tool's parameters are its command's positionals and only the flags the command marks for the chat (`node full-refresh`'s repeatable `--acknowledge`, a list); the chat sets no other flag, and any value beginning with `-`, or a chat-flag value holding whitespace or a control character, is refused.
The objects to acknowledge are the `blocking_objects` that `continuo node history` lists on a seed task stopped with `unowned_dependents`.
