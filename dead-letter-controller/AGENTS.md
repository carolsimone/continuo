# `dead-letter-controller`
One sentence per line, so git merges edits to different sentences.

`dead-letter-controller` — stores every dead letter from both dead-letter streams (`consumer.dead_letter:v1`, `outbox.dead_letter:v1`) in its own `continuo_dead_letter` Postgres database, serves gRPC `DeadLetterService` (list, get, redrive) for `continuo dlq`, and redrives a dead letter to the consumer group that failed it.

## Ports

`main` binds every port the component listens on before its first outgoing connection, and serves each one once what it serves exists (`docs/arch/04-component-ownership.md`, "Port Binding Convention").
