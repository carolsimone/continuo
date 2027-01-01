# agent-chat
One sentence per line, so git merges edits to different sentences.

## Purpose

`agent-chat` is a cluster-internal Go component that runs a provider-agnostic LLM (Large Language Model) tool-use loop on behalf of authenticated operators.
It exposes a single gRPC service, `AgentChat`, with a bidirectional streaming `Chat` RPC.
Browsers never connect to it directly; `ui` relays each operator's `/ws/chat` WebSocket connection onto one `AgentChat.Chat` stream.

It provides:
- a persistent conversation interface: each operator message drives one turn of the LLM tool-use loop
- tool execution via the bundled `continuo` CLI binary (read-only tools run immediately; mutating tools require explicit operator confirmation before execution)
- conversation persistence: threads, messages (the model's thinking blocks and continuo's notices among them), and pending tool confirmations are stored in the `continuo_agent_chat` Postgres database
- a notice, shown to the operator, for every answer the model provider refused (a Model refusal) or cut off at its token limit
- a background retention job that deletes threads idle past a configurable period and optionally archives each thread to S3 before deletion

**Runtime**: Go (port 50053 gRPC, port 8091 health).
Cluster-internal — not exposed outside the cluster.

## LLM Provider

The LLM provider is operator-configured per deployment.
Three provider types are supported, selected by `LLM_PROVIDER`:

| `LLM_PROVIDER` | Backend |
|---|---|
| `anthropic` | Anthropic Messages API (`LLM_API_KEY`, `LLM_MODEL`) |
| `openai` | OpenAI API (`LLM_API_KEY`, `LLM_MODEL`) |
| `openai-compatible` | Any OpenAI-compatible endpoint (`LLM_API_KEY`, `LLM_MODEL`, `LLM_BASE_URL`; the base URL is required) |

`LLM_BASE_URL` is the server root every provider's requests go to, for all three provider types; when empty, the provider's public address is used (`openai-compatible` has none, so it requires one).
A value is an `http://` or `https://` URL with a host, carries no `user:password@`, `?query` or `#fragment`, and does not end in `/v1` (the adapter appends `/v1/...` itself); a trailing slash is removed.
`pkg/config.LoadLLM` validates `LLM_PROVIDER` and `LLM_BASE_URL` at boot, and the process refuses to start on a value it rejects.
`agent-remediation` loads the same settings through the same function.

All provider communication is outbound HTTPS.
agent-chat participates in no Redis Streams.
It opens a single Redis connection only when `REDIS_ADDR` is set, used exclusively for the shared per-user rate limiter (see Scaling).

## Tool Execution

At boot, agent-chat runs `continuo describe` and builds its tool catalog from the output.
Every tool the LLM may call is derived from the CLI's self-description; adding a CLI command makes it available to the agent without changes to agent-chat.
Two kinds of command are left out: `describe` itself, and every command the CLI marks `"not_for_chat": true`, which are the three `erase` commands (failed-log erasure, an admin's command).
The LLM is never offered them, and a call to one is rejected as an unknown tool.

The catalog goes with every message, and Anthropic's API refuses a whole message over one tool parameter whose name does not match `^[a-zA-Z0-9_.-]{1,64}$`.
So agent-chat checks each parameter name while it builds the catalog, whatever the LLM provider: on a name that does not match it logs `failed to load CLI catalog` with the command and the argument, and exits before it takes a chat.

When the LLM requests a tool call, agent-chat:

1. Validates the tool name against the catalog (unknown tools are rejected).
2. Validates the arguments against the per-command schema: an unknown parameter, a missing required one, a list parameter that is not a list of strings and any value beginning with `-` are rejected, so the only flags in the argv are the ones the command marks for the chat.
3. Classifies the tool as read-only or mutating based on the CLI annotation in `continuo describe`.
4. For read-only tools: spawns the `continuo` binary via direct argv exec (no shell) and streams the result back.
5. For mutating tools: persists a `pending_actions` row in Postgres, emits a `confirm_request` event to the client, and waits.
   Execution only proceeds on an explicit `confirm_response` with `approved: true`; `approved: false` discards the action.

The `continuo` CLI subprocess reaches `run-controller` (port 50051) and `catalog` (port 50052) over their public gRPC interfaces.
agent-chat holds no direct connections to those components and imports none of their internals.

### The turn loop, its budget and prompt caching

One user message starts a turn.
A turn is a loop of up to `CHAT_MAX_ITERATIONS` provider calls; each call is a fresh, stateless `POST /v1/messages` carrying the system prompt, the thread windowed to `CHAT_WINDOW_TOKENS` (newest messages kept) and the whole tool catalog.
The thread a request carries leaves out every notice and every row of a refused turn before it is windowed (`requestHistory`).
The model answers with text, which ends the turn, or with tool calls, which agent-chat executes and appends to the thread before calling the provider again.
Each call lets the answer use 16,000 tokens (`maxResponseTokens`), the model's thinking included, for every provider type.

The Anthropic adapter places two prompt-cache breakpoints on every request.
The system prompt is sent as a single text block with `cache_control: ephemeral`; tools render before system in the API's prefix order, so that one marker caches the tool catalog and the system prompt together, which are identical on every call.
The second marker sits on the last content block of the last message that is not a thinking block, which the API does not let carry one; each iteration moves it forward, earlier markers stay valid read points, and the provider reads the whole prior thread from cache and processes only the newly appended tail.
Both markers are explicit; agent-chat does not use the API's top-level automatic caching.
A prefix caches only above the model's minimum (4,096 tokens on `claude-haiku-4-5`, lower on newer models); the catalog plus system prompt exceeds it.

`CHAT_MAX_TURN_TOKENS` bounds the spend of one turn.
Spend is what the turn added: `input_tokens` (which the API already reports net of cached tokens), `output_tokens` and, after the turn's first provider call, `cache_creation_input_tokens`.
The first call's cache write is the prompt the turn starts from (tool catalog, system prompt and windowed thread), written whole when the cache is cold, and it may alone exceed the budget.
A later call's cache write is what the turn appended, such as a tool result.
`cache_read_input_tokens` is not spend, so re-reading a large tool result on every iteration does not exhaust the budget.
The check runs before a provider call starts, never on what the last call produced: the tool calls of the iteration that crossed the budget are still executed and persisted, and a final answer that crossed it is still delivered as `final`; only the next provider call is refused, with a `token_budget` error event.
Each provider call logs one `provider turn` line with the four usage counters, the cumulative `turn_spend` and the number of tool calls, which is where a zero `cache_read_input_tokens` across iterations shows a prefix that is changing between calls.

### Model answers

With `LLM_PROVIDER=anthropic`, agent-chat supports the current Claude models: `claude-haiku-5-5`, `claude-sonnet-5-5`, `claude-opus-5-5` and `claude-fable-5-2`.
Every request asks for adaptive thinking, `thinking: {type: "adaptive", block_binding: {prefix_mismatch_behavior: "drop_block"}}` under the beta header `anthropic-beta: thinking-binding-controls-2026-08-01`, and for effort `medium` (`output_config: {effort: "medium"}`); the effort and the token limit are fixed in code, so a change of model does not change how hard the chat thinks.
The current models think before they answer and return each thinking block (empty text unless the provider returns a summary, and an encrypted `signature`) among the answer's other blocks, and the API reads a thinking block only when the history before it is the one it was written after.
The Anthropic adapter's stream reader returns the answer's blocks in the order they came (`ports.TurnResult.Blocks`: text, thinking and tool calls), how the answer ended (`StopReason`: `tool_use`, `end_turn`, `max_tokens` or `refusal`, every other ending as `end_turn`), the refusal category (`none` when there is none) and the model that answered.
An `error` event and a stream that ends before `message_stop` fail the call; such an answer is never stored.
The session stores each block as its own row of the thread, in the answer's order: a `thinking` row per thinking block (kept even when its text is empty), an `assistant` row per text block that holds text and a `tool_call` row per tool call.
It runs the answer's tool calls after storing all of them, and stores their results in call order, so the adapter, which merges adjacent rows of one role into one message, sends every answer back as the API returned it, followed by one user message with all its tool results.
A thinking row is never shown to the operator.

When the window leaves out a thread's oldest turns, or a refused turn is left out, the history before a later thinking block changes; `drop_block` makes the API drop such a block from the request instead of rejecting the request, so a long thread keeps working on every model.

How an answer ends decides what the session stores:

- `tool_use` or `end_turn`: every block, then the tool calls run (when there are any) or the answer is the turn's `final`.
- `refusal`, before any output or in the middle of the answer (a Model refusal): no block of that answer is stored and nothing is retried.
  The session marks the rows the turn wrote, by their seqs (`ThreadRepository.MarkRefused`): the operator's question and any thinking row, tool call and tool result before the refusal, so they stay visible and are left out of every later request, while a row another connection to the thread wrote during the turn is not marked.
  A turn resumed after a reconnect counts every row from the thread's last question on as its own.
  It then stores a `model_refusal` notice, sends it to the client, and ends the turn with an empty `final`, which a client that does not know notices takes as the end of the turn; the client replaces the refused answer's text it already showed with the notice.
  The operator's next message is answered normally.
  A refusal is never retried on another model (the decision record `/Users/simonecarolini/github/arch/continuo/adr/2026-12-15-a-model-refusal-is-handed-over-not-retried-on-another-model.md` gives the reasons).
- `max_tokens`: the answer is stored as it came, except the blocks the limit cut short, which the adapter leaves out: a tool call whose input is incomplete and a thinking block whose signature never came.
  Each tool call of a cut-off answer is stored with an error result saying it did not run, and none runs, since the model stopped before it could act on their results.
  An answer left with no text and no tool call, only thinking, stores no row, so no assistant message of the thread holds thinking alone.
  The answer is sent as `final`, and a `cut_off` notice follows it.

A notice is a line continuo writes into the thread for the operator: a `notice` row with its code (`model_refusal` or `cut_off`) and its Markdown text (`domain.NewNotice`), sent to the client live (`notice` ServerEvent) and in a replayed history, and never sent to the model.

When the operator interrupts a turn while its tool calls run, each call of the answer that did not run gets an error result saying it did not run, so every stored tool call keeps a result.

The OpenAI adapters send no thinking setting, leave a `thinking` row out of the request, and report `tool_use` for an answer that calls a tool and `end_turn` for every other answer.

`continuo_chat_model_answers_total` counts every answer the session receives, by `model`, `stop_reason` and `category`, through the `ports.ChatMetrics` port, implemented by the Prometheus adapter `adapters/metrics` (see Metrics endpoint).

## Owned Storage

Postgres database `continuo_agent_chat`:

| Table | Contents |
|---|---|
| `threads` | One row per conversation thread: `id` (UUID PK), `user_id`, `created_at`, `updated_at` |
| `messages` | Full turn history: `id` (UUID PK), `thread_id` FK, `seq`, role (`user` / `assistant` / `tool_call` / `tool_result` / `thinking` / `notice`), `content` (JSONB: a thinking row holds `thinking` and `signature`, a notice row `code` and `text`), `refused` (true for a row of a turn a Model refusal ended), `created_at` |
| `pending_actions` | Tool calls awaiting human confirmation: `id` (UUID PK), `thread_id` FK, `tool`, `args` (JSONB), `summary`, `status` (`pending` / `approved` / `denied` / `expired`), `created_at`, `expires_at` |

The component opens `continuo_agent_chat` through `pkg/db.Connect` (`POSTGRES_DB` is required).
The pool allows 20 open and 5 idle connections; `DB_MAX_OPEN_CONNS` and `DB_MAX_IDLE_CONNS` override them (see `docs/arch/04-component-ownership.md`, "Postgres Connection Convention").
Connections live 30 minutes and idle ones 5 minutes.
`DB_SSLMODE` is honoured.
The component has no outbox relay, so it holds no `LISTEN` connection.

The retention job runs on a configurable interval and deletes threads whose `updated_at` is older than `RETENTION_DAYS`.
When `RETENTION_ARCHIVE_S3=true`, each thread is written to S3 at `chat-archive/<user_id>/<thread_id>.json` before deletion, every message with its role, content and `Refused` mark.

## Inbound Interfaces

### gRPC server (port 50053)

| Service | RPC | Description |
|---|---|---|
| `AgentChat` | `Chat(stream ClientEvent) returns (stream ServerEvent)` | Bidirectional streaming chat. The authenticated `user_id` arrives in the first `Open` event on the request stream (sent by `ui` immediately after the stream is established). Each request stream carries `ClientEvent` messages; responses are `ServerEvent` messages. |

#### Health

Port 8091 serves three HTTP health endpoints, backed by the same liveness
registry the other Go components use: `/health` (process-up probe, always 200),
`/ready` (readiness), and `/livez` (liveness).
agent-chat registers only a
Postgres dependency probe with the registry — it runs zero Redis stream
consumers, so there are no worker or heartbeat probes to register.
`/ready`
still 503s on a Postgres outage; `/livez` has no consumer heartbeats to
report and stays 200 regardless of Postgres health.
The route exists so every
Go component answers the same probe contract, not because agent-chat guards
any consumers.
Kubernetes points `readinessProbe` at `/ready` and
`livenessProbe` at `/livez`.

At startup the health server comes up before the first dependency connection, so `/livez` answers while the process waits for Postgres (`pkg/db.Connect`) and for Redis (`pkg/redis.WaitForRedis`: 1 s → 10 s backoff, 5-minute budget; a Redis error reply such as `WRONGPASS` exits at once; in `REDIS_ACL_MODE=perComponent` the permission fence runs next and stops the start when the login reaches keys outside its own, see `docs/arch/04-component-ownership.md`, "Credential Convention").
A `startup` gate (`liveness.Registry.AddStartupGate`) holds readiness at 503 until the gRPC server is serving.

### Graceful shutdown

On SIGTERM/SIGINT the lifecycle manager runs an ordered sequence whose total
duration is bounded by `SHUTDOWN_GRACE` (default 10s — the other four
`pkg/lifecycle` components default to 15s) for handlers that honor their
context — a `Close()`-style handler that ignores `ctx` is not itself bounded
by it: (1) stop intake by cancelling the root context; (2) drain — wait on a
WaitGroup for goroutines tracked via `ApplicationLifecycle.Go(...)` to
return, capped at half the grace period; (3) close infra — run the
registered shutdown handlers (gRPC server, health HTTP server, Postgres, and
the Redis client when `REDIS_ADDR` is set) in LIFO order against a fresh
live context with its own deadline fixed at the moment `Shutdown` starts,
while step 2 is capped independently at half the grace budget; together
they leave infra teardown at least the other half of the budget, live,
derived from `context.Background()`, never the just-cancelled root context.
`main` blocks on the lifecycle completion channel, so there is no fixed
sleep.

agent-chat makes zero `Go(...)` calls — it runs no Redis stream consumers
or other tracked background loops, only the gRPC and health servers, each
started as a plain untracked `go func() { ... }()` and stopped from its own
`RegisterShutdownHandler`.
Step 2's drain is therefore a no-op here: the
WaitGroup it waits on is never incremented, so it returns immediately
regardless of the grace period.

The gRPC shutdown handler also does not use the context step 3 gives it.
`grpcSrv.GracefulStop()` is unbounded on its own, so the handler races it
against `time.After(cfg.ShutdownGrace)` in a `select`, falling back to
`grpcSrv.Stop()` (hard cutoff of in-flight streams) if the grace period
elapses first — the injected `ctx` argument is ignored in favor of that
independent timer.

### ClientEvent types (inbound stream)

| Type | Payload | Meaning |
|---|---|---|
| `open` | `user_id`, `thread_id` | MUST be the first event; identifies the user and optionally resumes an existing thread |
| `user_message` | `text` | User turn; drives one iteration of the LLM tool-use loop |
| `new_chat` | — | Start a fresh thread (abandons the current thread context) |
| `confirm_response` | `action_id`, `approved` | Approve (`approved: true`) or deny (`approved: false`) a pending mutating tool call |
| `interrupt` | — | Cancel the in-flight turn |

### ServerEvent types (outbound stream)

| Type | Payload | Meaning |
|---|---|---|
| `thread` | `thread_id` | Thread UUID, emitted immediately after session creation or resume |
| `history` | `messages` | Prior conversation messages on thread resume: each user and assistant message (`role`, `text`), tool call (`role: tool`, `command`: the CLI command as the `tool` event shows it, built from the stored tool and arguments, or the tool's name when the catalog has no such tool) and notice (`role: notice`, `code`, `text`), the messages of refused turns included; tool results and thinking rows are not replayed, so a tool call that did not run (the person declined it or let it expire, its turn was interrupted or its answer cut off) is replayed like one that ran |
| `tool` | `command` | Human-readable CLI command string for an upcoming tool execution |
| `text` | `text` | Streaming assistant text delta for the current turn |
| `final` | `text` | Complete assistant response; marks the turn as done |
| `confirm_request` | `action_id`, `summary` | Mutating tool pending human confirmation |
| `error` | `code`, `message` | Agent or execution error |
| `notice` | `code`, `text` | A notice continuo wrote into the thread (`model_refusal` or `cut_off`), at the end of its turn: a `model_refusal` notice takes the place of the refused answer's text and is followed by an empty `final`, a `cut_off` notice follows the `final` of the answer it is about |

### Metrics endpoint

`agent-chat` serves Prometheus metrics at `GET /metrics` on `METRICS_PORT` (default `9464`), a listener of its own that is bound during startup; the component refuses to start when the port is taken.
It runs no stream consumer groups and no outbox, so it emits `go_sql_*` for its Postgres pool, the Go runtime and process collectors, and `continuo_chat_model_answers_total`, which counts each model answer by `model`, `stop_reason` and `category`.
The counter has no `tenant` label: agent-chat has no notion of a tenant, and each install serves one.
Every series carries `component=agent-chat`.
See `docs/arch/metrics.md` for the labels and chart values.

## Outbound Interfaces

### LLM provider (HTTPS egress)

| Provider | Endpoint |
|---|---|
| `anthropic` | `LLM_BASE_URL` when set, otherwise `https://api.anthropic.com` (Anthropic Messages API) |
| `openai` | `LLM_BASE_URL` when set, otherwise `https://api.openai.com` |
| `openai-compatible` | `LLM_BASE_URL` (required, operator-supplied) |

`LLM_BASE_URL` is a server root and never ends in `/v1`.
The `adapters/llmprovider` package builds the provider and its HTTP client (`llmprovider.NewHTTPClient`).
The client resolves its proxy per request from `HTTP_PROXY`, `HTTPS_PROXY` and `NO_PROXY` (`http.ProxyFromEnvironment`), so an operator can route LLM traffic through an egress proxy or an alternative base URL.
It sets no overall request timeout, because responses stream, but bounds the dial (30 s) and the wait for response headers (30 s).

In the docker-compose stack and in the Helm chart `HTTP_PROXY` and `HTTPS_PROXY` point at `egress-proxy` (`http://egress-proxy:3128`), which admits the LLM host named by `LLM_BASE_URL` (or the provider's public host) and refuses any other destination with `403`.
`NO_PROXY` lists the services agent-chat reaches directly: its Postgres and Redis, `run-controller`, `catalog`, `dead-letter-controller` and `minio`; the `continuo` CLI subprocess inherits the same variables, so its gRPC dials to those components bypass the proxy.
See `docs/arch/components/egress-proxy.md`.

### `continuo` CLI subprocess (tool execution)

The `continuo` binary is bundled in the agent-chat container image.
It is invoked via direct argv exec (no shell) for each tool call.
The subprocess inherits `CONTINUO_RUN_CONTROLLER_ADDR`, `CONTINUO_CATALOG_ADDR`, `CONTINUO_DEAD_LETTER_ADDR` and `CONTINUO_RELEASE_CONTROLLER_ADDR` from agent-chat's environment; an unset dead-letter or release-controller address is not forwarded, so the CLI falls back to its own default rather than receiving a blank override.
Per tool call, agent-chat also stamps `CONTINUO_ACTOR=<user_id>` from the authenticated chat operator (the `user_id` from the `Open` event) into the subprocess environment, so a mutating CLI command attributes its action to that operator.
Every mutating tool is gated behind an explicit human confirmation before it runs, so the stamped identity is the operator who approved the action.
When no operator identity is present, `CONTINUO_ACTOR` is left unset and `run-controller` records its `system` sentinel.
For a mutating tool it also sets `CONTINUO_REQUEST_ID`, the UUIDv5 (fixed namespace `e8241864-5a00-4b98-8b93-8cb46f940484`) of the thread id, a NUL byte and the tool call id (`adapters/cliexec/executor.go`), which the CLI sends as the `request_id` of the command it runs.
The id is a function of the thread and the tool call alone, so the same approved call sends the same request id after a retry or a restart, and `run-controller` starts or cancels one run for it (see `components/run-controller.md`, "Idempotent commands").
A read-only tool gets none, and when neither an operator identity nor a mutating tool applies, the subprocess environment is left as inherited.

Because the discovered tool menu is derived from `continuo describe`, it includes a mutating `schedule_cancel` tool whose `reason` is a required positional argument (the LLM must supply a non-empty reason).
Its cancelling identity, like every other mutating tool, is the confirming operator carried via `CONTINUO_ACTOR`, not anything the LLM passes.

The schema exposes a command's positional arguments and only the flags the command marks for the chat: a `<name>` in the CLI's `Use` string becomes a required parameter and a `[name]` an optional one, in declaration order, and a flag `continuo describe` marks `"chat": true` becomes an optional parameter named after the flag, described by its usage text, and typed as a list of strings when describe also marks it `"repeated": true`.
No other flag, the global ones included, is a parameter, so the model cannot set it.
The executor appends the positional values the LLM supplied, then `--<flag> <value>` once per value of each chat flag, in order (an empty list adds nothing), and rejects any value beginning with `-` and any chat-flag value holding whitespace or a control character (such a value would make the confirm prompt show other objects than the argv sends).
The providers hand a list to the executor as its JSON array (`ToolCall.Args` holds strings), which `ToolParam.Values` decodes.
This is how `node run`, `node test` and `node build` offer their optional `[source-run-id]` (re-run a node against a past run's metadata snapshot) to the chat: the argv is `node run <project> <schema> <table>` when the LLM omits it and `node run <project> <schema> <table> <source-run-id>` when it does not, and the confirm prompt shows the same argv, so the operator approves the exact run id being pinned.

The `run` tools follow the same rule.
`run_show`, `run_graph`, `run_attempts`, `run_rebase-preview` and `schedule_runs` are reads and run at once; `run_cancel`, `run_rerun` and `run_rebase` are mutating and wait for the operator's confirmation.
`run_rebase` takes `run-id` and `release-id` as required parameters and `with-changed-upstream` as an optional one, in that order: the model previews with `run_rebase-preview`, shows the operator the counts, and passes the `release_id` the preview printed, so the confirm prompt shows the release the operator approved, and a live release that moved since the preview is refused (`conflict`) instead of rebasing on code the operator did not see.
`schedule_status` returns the `run show` shape for a schedule's latest run, each task with its own `operation` and `plan_reason`, so the model can say which views a seed reload rebuilt and why.

`release_notices` (`release-id` required) is a read and runs at once: it returns the seed reload notices of a candidate release from release-controller's `release.v1.ReleaseQuery`, which lets the model say, before promotion, what a release will do to a seed's table and the views that read it.
`release_warnings` (`release-id` required) is a read too: it returns the release check warnings of a candidate release from the same service, which lets the model say what may fail a later run and what to change.
`node_full-refresh-preview` is a read and runs at once: it returns the plan `node_full-refresh` with the same arguments would create, so the model shows it to the operator before it asks to approve the full refresh, and it takes the same `acknowledge` chat flag.
`node_full-refresh` is mutating and has a chat flag: its optional `acknowledge` list names the objects outside continuo that a seed's full refresh may drop, as `<schema>.<name>`, which the model reads from `node history`: on the seed task whose load stopped with `failure_reason` `unowned_dependents`, `blocking_objects` lists them.
Its argv is `node full-refresh <project> <schema> <table> [<source-run-id>] --acknowledge <object> ...`, and the confirm prompt shows that argv, so the operator approves each object the refresh may drop.
The request id keeps its shape, and the acknowledged objects reach `run-controller` in `acknowledged_dependents`, where they are part of the command's fingerprint.

The schedule cron tools follow it too.
`schedule_set-cron` (`name`, `cron` and `timezone` required, `description` optional), `schedule_remove-cron`, `schedule_pause` and `schedule_resume` (each `name`) are mutating and wait for the operator's confirmation; the model passes a cron's five fields as one parameter value.
They send no request id: the CLI sends none for a schedule edit, whatever `CONTINUO_REQUEST_ID` holds, and `set-cron`, `pause` and `resume` send the version of the schedule they read instead, so an edit another operator saved since the read is not overwritten: `pause` and `resume` are refused (`conflict`), and `set-cron` reads again and saves once more before it is.
`schedule_list` returns each schedule's `cron`, `version`, `paused` and `model_count`, which the model reads before it edits one.

| Subprocess call | Purpose |
|---|---|
| `continuo describe` | Boot-time catalog build |
| `continuo <tool> <args...>` | Per-tool-call execution |

### S3 (optional)

| Operation | Key pattern | Trigger |
|---|---|---|
| `PutObject` | `chat-archive/<user_id>/<thread_id>.json` | Retention job, when `RETENTION_ARCHIVE_S3=true` |

## Configuration

| Variable | Default | Meaning |
|---|---|---|
| `LLM_PROVIDER` | required | `anthropic`, `openai`, or `openai-compatible` |
| `LLM_API_KEY` | optional | API key for the LLM provider. When unset, the component still boots and serves gRPC; chat sessions fail at LLM-call time until a key is supplied (a startup warning is logged). |
| `LLM_MODEL` | required | Model identifier (e.g. `claude-opus-5-5`, `gpt-4o`); with `anthropic`, one of the current Claude models (see Model answers) |
| `LLM_BASE_URL` | optional; required for `openai-compatible` | Server root the provider's requests go to (`http(s)://host[:port][/prefix]`, no `user:password@`, `?query`, `#fragment` or trailing `/v1`). Empty means the provider's public address. |
| `POSTGRES_HOST` | required | Postgres host |
| `POSTGRES_PORT` | `5432` | Postgres port; the component refuses to start on a value that is not a port number from 1 to 65535 |
| `POSTGRES_DB` | required | Database name (`continuo_agent_chat`) |
| `POSTGRES_USER` | required | Postgres login (`continuo_agent_chat` in the shipped manifests) |
| `POSTGRES_PASSWORD` | required | Postgres password |
| `DB_SSLMODE` | `disable` | Postgres SSL mode |
| `DB_MAX_OPEN_CONNS` | `20` | Maximum open Postgres connections in the pool; the component refuses to start on a value that is not a whole number of at least 1 |
| `DB_MAX_IDLE_CONNS` | `5` | Maximum idle Postgres connections; may not exceed the open limit |
| `GRPC_PORT` | `50053` | gRPC listen port |
| `HEALTH_PORT` | `8091` | HTTP health listen port |
| `CONTINUO_RUN_CONTROLLER_ADDR` | `run-controller:50051` | gRPC address of the `run-controller` component (forwarded to CLI subprocess) |
| `CONTINUO_CATALOG_ADDR` | `catalog:50052` | gRPC address of the `catalog` component (forwarded to CLI subprocess) |
| `CONTINUO_DEAD_LETTER_ADDR` | `dead-letter-controller:50055` | gRPC address of the `dead-letter-controller` component (forwarded to CLI subprocess for `continuo dlq`) |
| `CONTINUO_RELEASE_CONTROLLER_ADDR` | empty (not forwarded; the CLI then dials its own default, `localhost:20056`) | gRPC address of `release-controller`'s `ReleaseQuery` (forwarded to CLI subprocess for `continuo release notices` and `continuo release warnings`); the chart renders it from `global.releaseControllerGrpcAddr`, and docker-compose sets it |
| `RETENTION_DAYS` | `30` | Threads idle longer than this are deleted by the retention job |
| `RETENTION_ARCHIVE_S3` | `false` | When `true`, each thread is archived to S3 (`S3_BUCKET`) before deletion |
| `CHAT_RATE_LIMIT_PER_MINUTE` | `20` | Per-user message quota per rolling one-minute window |
| `REDIS_ADDR` | `""` (unset) | When set, the per-user rate limiter uses this shared Redis so the limit is global across replicas; empty selects the process-local in-memory limiter |
| `REDIS_USERNAME` | `""` | Redis ACL user for `REDIS_ADDR` (`continuo_agent_chat` in the shipped manifests in `perComponent` mode); empty signs in as the default user |
| `REDIS_PASSWORD` | required when `REDIS_ADDR` is set | Password for `REDIS_ADDR` (or `REDIS_PASSWORD_FILE`), read for every new connection |
| `REDIS_ACL_MODE` | `shared` | Read when `REDIS_ADDR` is set: `perComponent` makes the component refuse to start unless its login is fenced to its own keys (see `docs/arch/04-component-ownership.md`, "Credential Convention"); any other value fails the start. The chart publishes it on the shared ConfigMap from `credentials.redis.mode` |
| `CHAT_MAX_CONCURRENT_SESSIONS` | `100` | Maximum concurrent chat streams per instance; excess connections are rejected with gRPC `ResourceExhausted` (`0` = unlimited) |
| `CHAT_MAX_ITERATIONS` | `10` | Maximum provider calls in one turn |
| `CHAT_MAX_TURN_TOKENS` | `30000` | Per-turn spend cap: uncached input + output tokens over the turn's provider calls, plus cache-creation tokens after its first call; cache reads are free. Checked before each provider call after the first |
| `CHAT_WINDOW_TOKENS` | `20000` | Size of the thread window sent to the provider, newest messages kept |

## Scaling

agent-chat runs at `replicas: 1` by default.
Two guards bound its load:

- **Per-user rate limit.**
  Each user is capped at `CHAT_RATE_LIMIT_PER_MINUTE` messages per rolling minute.
  The limiter has two implementations behind one port: an in-memory sliding window (process-local) and a Redis-backed sliding window (global), one sorted set per user under `continuo:agent-chat:ratelimit:<user>`.
  When `REDIS_ADDR` is set the Redis limiter is used so the per-user limit is enforced across all replicas; when unset the in-memory limiter applies and the limit is per-process.
  A transient Redis failure fails open (the message is allowed and the error logged) so a limiter outage cannot block legitimate users.
- **Concurrent-session cap.**
  Each instance serves at most `CHAT_MAX_CONCURRENT_SESSIONS` live `Chat` streams (each holds a goroutine and an upstream provider stream open).
  Connections beyond the cap are rejected with gRPC `ResourceExhausted`; the slot is released when a stream ends.

Before scaling agent-chat past one replica, set `REDIS_ADDR`/`REDIS_PASSWORD` so the rate limit stays global.

## Dependencies

| Dependency | How reached |
|---|---|
| `run-controller` | Via `continuo` CLI subprocess over public gRPC (port 50051) |
| `catalog` | Via `continuo` CLI subprocess over public gRPC (port 50052) |
| LLM provider | HTTPS egress through `egress-proxy` (`HTTP_PROXY`, `HTTPS_PROXY`, with `NO_PROXY` naming the stack's or release's own services); in the chart the agents' egress NetworkPolicy drops any other outbound connection |
| `continuo_agent_chat` Postgres | Direct connection via `POSTGRES_HOST`/`POSTGRES_DB`/`POSTGRES_USER`/`POSTGRES_PASSWORD` |
| Redis | Direct connection via `REDIS_ADDR` (optional; shared rate limiter only) |
| S3 | `PutObject` through the `pkg/objectstore` client as the `objectstore.Writer` role (optional, retention-job only); static credentials when both access keys are set, the AWS SDK's default credential chain otherwise |

agent-chat holds no direct gRPC stubs for `run-controller` or `catalog` and imports none of their source packages.
All system reads happen through the `continuo` CLI subprocess, which uses only those components' public interfaces.

## Reliability Notes

- The gRPC `AgentChat.Chat` stream is held open for the duration of a WebSocket connection.
  If the stream is interrupted, `ui` reconnects and the client resumes the thread; on reconnect the agent replays the stored message history.
- A pending tool confirmation can be resumed across a reconnect, but is never executed off a stale confirmation.
  When the stream drops while awaiting approval, the `pending_actions` row is left `pending` (not expired), and that tool call and the answer's later ones stay persisted without a result.
  On thread resume, if a still-`pending` action whose `ConfirmTTL` window has not passed exists, agent-chat re-emits its `confirm_request`; an approval arriving outside an in-flight turn then runs the tool, persists the result, runs the answer's later tool calls that have no result yet (asking again for a mutating one), and continues the turn, while a denial records the refusal and continues the same way.
  The mutating tool still runs only on a fresh, live, explicit approval — the resume just re-offers the confirmation instead of forcing the user to re-ask.
  An in-session interrupt (as opposed to a disconnect) still resolves the action as `expired`, and once the `ConfirmTTL` window passes a disconnected action is no longer resumable.
- Missing `LLM_PROVIDER`, `LLM_MODEL`, `POSTGRES_HOST`, `POSTGRES_DB`, `POSTGRES_USER` or `POSTGRES_PASSWORD` (and an invalid `DB_MAX_OPEN_CONNS` or `DB_MAX_IDLE_CONNS`) cause the process to exit before accepting any traffic (`pkg/config.Validator`).
  `LLM_API_KEY` is deliberately exempt: an empty key logs a startup warning and degrades chat (LLM calls fail) rather than crashing the process, so a missing key cannot crashloop the pod and time out a deploy.
- LLM provider errors are returned to the client as `error` ServerEvents; they do not crash the stream.
