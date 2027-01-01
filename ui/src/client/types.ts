import type { WireOperation } from '../server/shared/operation';
import type { ListedQuery, QueryTotals } from '../server/shared/queries';
import type { LiveNumbers } from '../server/shared/live-numbers';
import type { ApproverSource, AttemptStage, AttemptStageState, AttemptStatus, DependentsDropOutcome, HandoverReason, QueryListState, RunStatus, TaskStatus, WorkerCheck } from '../server/generated/vocabulary.gen';

// ScheduleSummary is one schedule name: its cron when it has one, how many
// models of the live release carry its tag, and its last run.
export interface ScheduleSummary {
  schedule_name: string;
  // The cron, "" when the schedule has none: it then runs only when someone starts it,
  // its version is 0 and its times are null.
  cron: string;
  timezone: string;     // IANA zone the cron is read in
  description: string;
  paused: boolean;      // nothing starts on its own while paused
  next_fire_at: string | null;  // null while paused, with no cron, or when the cron fires no more
  version: number;      // counts the edits of the cron, from 1
  updated_by: string;   // who made the latest edit of the cron
  updated_at: string | null;
  model_count: number;  // models of the live release with the schedule's tag
  cron_words: string;   // the cron in English words; "" when they cannot describe it
  has_active_run: boolean;
  last_run_at: string | null;
  // The status of the schedule's latest run, "" when it has never run. With
  // has_active_run, "cancelling" marks a run being stopped.
  last_run_status: RunStatus | '';
  last_run_id: string | null;  // null means never run
}

export interface SchedulesResponse {
  schedules: ScheduleSummary[];
}

// A cron read by the parser that fires it, from GET /api/schedules/cron-preview.
export interface CronPreview {
  cron_words: string;         // "" when the words cannot describe the cron
  next_fire_times: string[];  // its next three fires from now
}

export interface Task {
  task_id: string;
  project_name: string;
  schema_name: string;
  table_name: string;
  job_name: string;
  status: TaskStatus;
  attempt: number;  // 0-based number of the task's current attempt
  max_retries: number;
  created_at: string | null;
  // Why a pending task waits besides its upstreams: 'node_lease' while another
  // run's task writes its node. waiting_on_run_id is that run, null when no
  // task holds the node (the task is about to be granted it); waiting_since is
  // when the wait began. All three are null when the task waits for nothing.
  wait_reason?: string | null;
  waiting_on_run_id?: string | null;
  waiting_since?: string | null;
  // What the task does to its node, and why the run planned it that way
  // (null when the plan gave no reason).
  operation?: WireOperation;
  plan_reason?: string | null;
}

export interface GraphNode {
  node_id: string;     // "{project}.{schema}.{table}"
  node_type: string;   // a NodeType from src/server/generated/vocabulary.gen.ts, or "" when unknown
  schedule_name: string;
  // True for a node continuo builds that belongs to no schedule: a run started
  // by hand executes it, and any run whose task creates the table of a seed or of
  // a Python node again includes it only to rebuild it, as a view or materialized
  // view below that node. A rerun or rebase of that run rebuilds it again if the rebuild did not
  // finish. False on a run graph.
  dormant: boolean;
  // When the latest run with a run or full_refresh task of a dormant node was
  // created (a test of the node is not a run of it); null when it has no such
  // task, and on every node that is not dormant.
  last_run_at: string | null;
  status?: TaskStatus | null;
  // A run graph node's wait for its node's lease, as on Task; absent on a
  // schedule's topology graph.
  wait_reason?: string | null;
  waiting_on_run_id?: string | null;
  waiting_since?: string | null;
  // The node's operation and plan reason in a run graph, as on Task; absent on
  // a schedule's topology graph.
  operation?: WireOperation;
  plan_reason?: string | null;
}

// A dependency edge in execution order: `from` runs first, `to` reads its
// output. The server reverses catalog's DEPENDS_ON edge into this
// orientation, so depth, column, arrowhead and upstream/downstream all follow
// from it directly.
export interface GraphEdge {
  from_node_id: string;
  to_node_id: string;
}

export interface ScheduleGraph {
  nodes: GraphNode[];
  edges: GraphEdge[];
  promotion_seq?: number;
}

export interface RunSummary {
  run_id: string;
  schedule_name: string;
  status: RunStatus;
  created_at: string | null;
  completed_at: string | null;
  // Why the run failed when no task of it failed (stalled, empty_selection,
  // invalid_node_type); null otherwise.
  failure_reason?: string | null;
  // The release the run executed on; null when run-controller recorded none.
  release_id?: string | null;
}

export interface RunGraphNode {
  node_id: string;
  node_type: string;
  schedule_name: string;
  status: TaskStatus | null;
  // The task's wait for its node's lease, as on Task.
  wait_reason?: string | null;
  waiting_on_run_id?: string | null;
  waiting_since?: string | null;
  operation?: WireOperation;
  plan_reason?: string | null;
}

export interface RunGraph {
  nodes: RunGraphNode[];
  edges: GraphEdge[];
  // Drift fields from /api/runs/:run_id/graph (populated by RunService's
  // GetRunGraph). 0 means "drift unknown" — see drift-helpers.
  run_promotion_seq: number;
  latest_promotion_seq: number;
}

// One attempt of one task, from /api/runs/:id/attempts. `attempt` is
// 0-based; a value run-controller has not recorded yet is null.
export interface TaskAttempt {
  task_id: string;
  attempt: number;
  job_name: string;
  status: AttemptStatus;
  failure_class: string | null;
  failure_reason: string | null;
  dispatched_at: string | null;
  queued_at: string | null;
  started_at: string | null;
  finished_at: string | null;
  execution_seconds: number | null;
  error_message: string | null;
  log_s3_key: string | null;
  run_results_uri: string | null;
  // What a seed's dependents check found before its load; null on an attempt that ran
  // none.
  dependents_check?: DependentsCheck | null;
  // Where the attempt's time went, and where its pod ran; null on an attempt that was
  // refused, so never dispatched.
  telemetry: AttemptTelemetry | null;
}

// Where an attempt's time went: its stages, in the order they happened, which add up to
// whole_milliseconds when none is unknown. run-controller works them out.
// whole_milliseconds runs from the first moment known of the attempt to its end, or to now
// while it goes on. The page that watches an attempt while it runs puts what the attempt's
// pod tells in the place of what run-controller does not know yet (withLiveNumbers).
export interface AttemptTelemetry {
  stages: StageTime[];
  whole_milliseconds: number;
  // When run-controller recorded the attempt's end; null while the attempt goes on, and when
  // nobody recorded it: then whole_milliseconds stops at the last moment known.
  end_recorded_at: string | null;
  // The moments of the runtime, as the attempt's pod told them: when its main container
  // started, when the runtime handed over to the node's code, and when the runtime exited. null
  // for one it did not tell, or not yet. A server of an earlier version, which answers a page
  // while the ui is upgraded, leaves them out.
  main_container_started_at?: string | null;
  code_started_at?: string | null;
  runtime_exited_at?: string | null;
  pod_name: string | null;
  machine_name: string | null;
  // What the attempt's main container used: the CPU time of all its cores together, and
  // the most memory at once. run-controller knows them once the attempt has ended; null when
  // nobody measured them.
  cpu_time_milliseconds: number | null;
  memory_peak_bytes: number | null;
  // How much memory the main container could use, which run-controller knows once the attempt's
  // Job was created; null when nobody told it. A server of an earlier version, which answers a
  // page while the ui is upgraded, leaves it out.
  memory_limit_bytes?: number | null;
  // How many queries of the attempt ended, as its pod told; null when nothing is known of
  // its queries.
  query_count: number | null;
  // What the attempt's pod told last while it runs, on the page of its node and on the page of
  // its run. No answer of run-controller has it: the page adds it (withLiveNumbers).
  live?: LiveTelemetry;
}

// What the pod of an attempt told last while it runs: its live numbers, and the queries
// that ended so far, in the order they were sent (the slowest ones when there are many).
export interface LiveTelemetry extends LiveNumbers {
  queries: ListedQuery[];
}

// One stage of an attempt. milliseconds is the time spent in it so far while it is
// current, and null when it is unknown.
export interface StageTime {
  stage: AttemptStage;
  state: AttemptStageState;
  milliseconds: number | null;
}

// The query list of an attempt: what became of it, the queries it holds in the order they
// were sent (the slowest ones when the attempt sent more), how many the attempt sent, and
// those added up per kind. Nothing here holds the text of a query, which continuo never
// keeps.
export interface AttemptQueries {
  state: QueryListState;
  queries: ListedQuery[];
  total_count: number;
  totals: QueryTotals[];
}

export type { ListedQuery, QueryTotals };

// A dependents check's findings: the objects that depend on the seed (allowed
// marks the ones the load may drop) and, on a late-binding warehouse, what the
// drop after a successful load did to each object an operator acknowledged.
export interface DependentsCheck {
  drop_semantics: string;
  completeness: string;
  checked: boolean;
  dependents: DependentObject[];
  drops: DependentDrop[];
}

export interface DependentObject {
  schema: string;
  name: string;
  kind: string;
  owner: string;
  depth: number;
  allowed: boolean;
}

// What the drop after a seed's load did to one acknowledged object: dropped,
// skipped (it no longer reads the seed) or failed, with why.
export interface DependentDrop {
  schema: string;
  name: string;
  kind: string;
  outcome: DependentsDropOutcome;
  error: string;
}

export interface NodeRun {
  run_id: string;
  schedule_name: string;
  kind: string;             // cron | manual | rerun | rebase | single_node_run | promote_seed
  // The type the node has in the run's release, a NodeType from
  // src/server/generated/vocabulary.gen.ts; '' when the run names no release.
  node_type: string;
  run_status: RunStatus;    // the status of the run the task belongs to
  // Why the run built the node or chose its operation, such as a rebuild after the table it
  // reads was created again; null or absent when the run says nothing about it.
  plan_reason?: string | null;
  task_id: string;
  task_status: TaskStatus;
  attempt: number;          // 0-based number of the task's current attempt
  failure_class: string | null;   // why the latest attempt failed
  failure_reason: string | null;  // the specific failure within failure_class
  image_tag: string;
  operation: WireOperation;
  created_at: string | null;
  started_at: string | null;
  completed_at: string | null;
  error_message: string | null;
  log_s3_key: string | null;
  run_results_uri: string | null;
  // The objects (lowercased schema.name) a seed load stopped on because they
  // read the seed and no run rebuilds them; empty on every other task.
  blocking_objects?: string[];
  // Every attempt of the task, in attempt order; absent in the answer of a server
  // that does not send them.
  attempts?: TaskAttempt[];
}

// A view out of production since the table it reads was created again, by the
// load of a seed or the run of a Python node that replaces its table: missing
// (dropped) or stale (still there, defined over the old table). `since` is when
// the outage began, null when the server does not know. `seed_node_id` is that
// seed or Python node.
export interface NodeOutage {
  state: 'missing' | 'stale';
  since: string | null;
  seed_node_id: string;
  run_id: string;
}

// A node's history: one row per task that ran the node, with its run, the outage of the
// node's production object when it has one, and the medians of its last succeeded runs.
export interface NodeRunsResponse {
  tasks: NodeRun[];
  outage?: NodeOutage | null;
  medians?: NodeMedians;
}

// The median of one number, and how many runs have that number.
export interface Median {
  value: number;
  runs: number;
}

// The medians of a node's last succeeded runs, at most 10: runs says how many there are,
// each with the numbers of the attempt that succeeded. A median is null, and a stage is not
// there, when none of them has the number.
export interface NodeMedians {
  runs: number;
  stages: { stage: AttemptStage; milliseconds: Median }[];
  whole_milliseconds: Median | null;
  cpu_time_milliseconds: Median | null;
  memory_peak_bytes: Median | null;
}

// What one system spent in a run: the stages of known length added up, null when it has none,
// and whether a stage of its is unknown.
export interface RunSystemTime {
  milliseconds: number | null;
  unknown: boolean;
}

// The time of every attempt of the schedule's nodes in the runs of a TimedRun, added up and
// split by system.
export interface RunNodeTime {
  whole_milliseconds: number;
  continuo: RunSystemTime;
  kubernetes: RunSystemTime;
  runtime: RunSystemTime;
  warehouse: RunSystemTime;
  // The runtime and the warehouse together, of the attempts of which nobody told how the time
  // splits between the two; null when there are none.
  no_breakdown_milliseconds: number | null;
  // The part of the whole that went to stages of unknown length.
  unknown_milliseconds: number;
  // Whether the whole leaves a time out that nobody recorded.
  whole_incomplete: boolean;
}

// One time a schedule got to its end: the run in which every node of the schedule had
// succeeded, with the earlier runs it continues.
export interface TimedRun extends RunSummary {
  kind: string;
  // The failed or cancelled runs that this one, a rerun or a rebase, continues, the oldest
  // first.
  earlier_runs?: (RunSummary & { kind: string })[];
  // How long the schedule took in all these runs, without the time between them; null or
  // absent when the server does not say.
  length_milliseconds?: number | null;
  // The time of the schedule's nodes in all these runs, null when none of them started.
  node_time: RunNodeTime | null;
}

// The medians of a node's times over the runs of a SchedulePerformance in which an attempt of
// it succeeded, each with the latest such attempt: runs says in how many. A median is null when
// none of them has the number.
export interface NodeSystemMedians {
  project_name: string;
  schema_name: string;
  table_name: string;
  node_type: string;
  runs: number;
  whole_milliseconds: Median | null;
  continuo_milliseconds: Median | null;
  kubernetes_milliseconds: Median | null;
  runtime_milliseconds: Median | null;
  warehouse_milliseconds: Median | null;
  no_breakdown_milliseconds: Median | null;
}

// Where the time of a schedule went the last times it got to its end: one entry of runs for
// each time, the newest first, and the medians of each of its nodes over them, the slowest
// node first.
export interface SchedulePerformance {
  runs: TimedRun[];
  nodes: NodeSystemMedians[];
}

// One version of a node's data contract. catalog numbers a node's versions 1, 2, 3
// and so on, one for each promotion that changed its contract. same_as_version
// is the earlier version a revert repeats, null on any other version. The
// published YAML is on the current contract only.
export interface ContractVersion {
  unique_id: string;
  version: number;
  contract_hash: string;
  release_id: string;
  promoted_at: string | null;
  content_hash: string;
  is_current: boolean;
  same_as_version: number | null;
  continuo_contracts: string;
  ontology_version: string;
  document_yaml?: string;
}

// A node's current contract (null when it has none) and every version catalog
// kept of it, newest first.
export interface NodeDataContractResponse {
  contract: ContractVersion | null;
  versions: ContractVersion[];
}

// One path at which two versions of a contract differ. before_json and
// after_json hold the value at the path as JSON text, and are empty where that
// version has no value there.
export interface ContractFieldChange {
  path: string;
  before_json: string;
  after_json: string;
}

export interface NodeDataContractDiffResponse {
  changes: ContractFieldChange[];
}

export interface ScheduleTopologySummary {
  schedule_name: string;
  node_count: number;
  last_updated_at: string | null;
}

export interface TopologyListResponse {
  schedules: ScheduleTopologySummary[];
  // Dormant nodes of the live release, which no schedule lists.
  dormant_node_count: number;
}

// Who authored the release's commit. Resolved server-side from (repo, commit_sha)
// via GitHub. `login` (with `avatar_url` and profile `html_url`) is present when
// the commit email is linked to a GitHub account; otherwise only `name` — the
// git commit author metadata — is available. Absent when GitHub is not
// configured or the commit could not be resolved.
export interface ReleaseAuthor {
  login?: string;
  name?: string;
  avatar_url?: string;
  html_url?: string;
}

export interface ReleaseListItem {
  release_id: string;
  status: string; // received|compiling|parsing|checking_tables|seed_building|validating|promoted|rejected|superseded
  created_at: string;
  resolved_at: string | null;
  node_count: number;
  bootstrap: boolean;
  reject_reason?: string;
  repo?: string;
  commit_sha?: string;
  author?: ReleaseAuthor;
}

export interface ReleasesListResponse {
  releases: ReleaseListItem[];
  next_cursor: string;
}

export interface LiveRelease {
  live_release_id: string;
  node_count: number;
  updated_at: string;
}

export interface NodeValidationResult {
  node_id: string;
  status: string;
  stage: string;          // "compile" | "seed_build" | "validation"
  file_path?: string;     // offending source path; present for compile/seed
  dbt_log_uri?: string;
  // attempt_id names the node's attempt when it wrote its full log to the
  // customer's bucket: a node continuo keeps no copy of the log of (no
  // dbt_log_uri) opens that log through the worker by it.
  attempt_id?: string;
  duration_ms?: number;
  // node_type distinguishes a dbt test row ("dbt-test") from a model/seed/
  // snapshot row; a test row's status is worded as whether it binds, not
  // ok/failed. Absent on results predating the field, which read as a model.
  node_type?: string;
  // detail is the leg's own diagnostic for this node, shown in the Log column
  // above the node's log. The parse leg fills it with the parser's error text,
  // line and column included, since no Job ran; a failed validation node, or a
  // project's failed table check, has what its Job said of the failure.
  detail?: string;
}

// One release check warning: what may fail a later run of a node. It never
// stops a release.
export interface ReleaseWarning {
  node_id: string;
  message: string;
}

export interface ReleaseTransition {
  to: string;
  at: string;
}

// What a release's seed change does to the seed's table and the views read
// from it, as release-controller predicts it from the release's topology and,
// once the seed-build leg has probed the warehouse, from what it found there.
export interface ReleaseNotice {
  kind: string; // 'seed_reload'
  node_id: string;
  project: string;
  engine_family: 'schema_bound' | 'late_binding';
  change: 'rows' | 'columns';
  columns: { added: string[]; removed: string[]; retyped: string[] };
  load: { operation: string; drops_table: boolean; reason: string };
  // Views the seed's reload rebuilds in the same run.
  rebuilds: { node_id: string; materialized: string; operation: string; schedule: string }[];
  // Downstream nodes that pick the new table up on their own schedule; the
  // schedule is empty for a dormant node, which only a run by hand refreshes.
  refresh_on_schedule: { node_id: string; materialized: string; schedule: string }[];
  warehouse: {
    // False until the seed-build leg's dependents check ran to the end.
    checked: boolean;
    completeness: string;
    // Warehouse objects outside continuo that read the seed's table.
    outside_continuo: { object: string; kind: string; owner: string }[];
  };
  prediction: 'reloads' | 'stops' | 'refused';
  stop_reason: string;
  // The release skipped validation.
  unvalidated: boolean;
}

// A promote-seed run as GET /api/runs?release_id=&kind= lists it.
export interface ReleaseRun {
  run_id: string;
  schedule_name: string;
  status: RunStatus;
  kind: string;
  release_id: string | null;
  created_at: string | null;
  completed_at: string | null;
}

export interface ReleaseDetail {
  release_id: string;
  status: string;
  transitions: ReleaseTransition[];
  validation_node_ids: string[] | null;
  reject_reason: string;
  reject_detail?: string;
  failing_nodes: string[] | null;
  per_node_results: NodeValidationResult[] | null;
  image_tags: Record<string, string>;
  bootstrap: boolean;
  // How many rounds have run for this release. 1 for every release
  // that has not been retried; "Try again" increments it up to the 3-round cap.
  round: number;
  // The one project this candidate changes; every other entry in image_tags is
  // carried over from its production pointer. Empty when the release row
  // records none.
  changed_project?: string;
  // Where the change came from: the GitHub owner/name repo and the commit, and
  // the commit's page under the install's GitHub host, attached by the ui
  // server when both are recorded.
  repo?: string;
  commit_sha?: string;
  commit_url?: string;
  // How the release's artifact is parsed: 'dbt', 'python' or 'ontology'.
  // Decides the stages its release check passes through — only a dbt release
  // has a compile leg.
  manifest_kind?: string;
  // What the parse reported: milliseconds the parse took without its contract
  // stages, milliseconds those stages took, and how many contracts it wrote by
  // family (`dbt`, `python`; a family with none has no key). Absent until the
  // parse reports them, and absent on a release whose parse never did.
  parse_ms?: number;
  contracts_ms?: number;
  contracts_by_family?: Record<string, number>;
  // The seed reloads the release's seed changes cause. Absent on a release
  // recorded before notices existed.
  notices?: ReleaseNotice[];
  // The release check warnings of its nodes, in node-id order. Absent on the
  // answer of a release-controller that knows none.
  warnings?: ReleaseWarning[];
}

// One node of the live release, with the stats of its recent runs. A node
// that never ran has task_count 0 and null stats, last_status and last_run_at.
export interface NodeSummary {
  project_name: string;
  schema_name: string;
  table_name: string;
  task_count: number;
  success_rate_pct: number | null;
  median_duration_sec: number | null;
  p95_duration_sec: number | null;
  last_status: string | null;
  last_run_at: string | null;
  operation: WireOperation;
  // The task timeout in seconds the node's tasks get: its declared timeout in
  // the live release, else the install default (timeout_declared false).
  timeout_seconds: number;
  timeout_declared: boolean;
  // The node's type in the live release, such as dbt-model.
  node_type: string;
  // True for a node continuo builds that belongs to no schedule (a dormant
  // node).
  dormant: boolean;
}

export interface NodesResponse {
  total_count: number;
  nodes: NodeSummary[];
}

// The distinct project names of the nodes the node list lists, from GET
// /api/nodes/projects. Feeds the Nodes-tab and Remediation-tab project
// filters.
export interface ProjectsResponse {
  projects: string[];
}

// Where the user arrived at /node/:fqn from — drives the back link. search is the query
// string of the schedule's page, which names its open tab.
export type NodeDetailFrom =
  | { type: 'schedule'; name: string; mode: 'run' | 'latest'; search?: string }
  | { type: 'nodes' };

// One file a fix changes. content_uri and diff_uri address S3 objects
// holding the full corrected file and its unified diff. target_node_id names
// the specific resolved node this edit fixes, when a batched fix's
// edits map one-to-one to the nodes it resolves; absent when the edit is not
// attributable to a single node (e.g. a shared contract file).
export interface FileEditDTO {
  path: string;
  content_uri: string;
  diff_uri: string;
  target_node_id?: string;
}

// How a batched remediation try ended for one specific node it resolved.
// code is the handover_reason a node was handed over for when its outcome is
// not part of a verified fix; the server sends "" when the outcome carries no
// code. An absent or empty code reads as no code.
export interface NodeOutcomeDTO {
  status: string;
  reason: string;
  code?: HandoverReason | '';
}

// One pull request opened from a fix. A fix splits into one entry
// per owning project; project === '' is the legacy whole-fix group.
export interface PullRequestDTO {
  project: string;
  repo: string;
  branch: string;
  pr_url: string;
  pr_number: number;
  // pr_state is the terminal state from GitHub: "merged" or "rejected", or
  // "open"/"opening" while the PR has not yet closed, "" or "failed" while
  // no live PR exists for this project.
  pr_state: string;
  pr_opened_at: string;
  pr_opened_by: string;
  pr_closed_at: string;
}

// One fix's release check a batched try ran for one edited project, with
// the durable summary agent-remediation keeps of how it went. check_id is the
// release check's id. phase is '' until the reconciler first reads the
// release check, then queued | running | passed | failed. activated_at is
// when it left the release queue ('' while queued); error is the named
// per-node errors of a failed release check.
export interface ReleaseCheckDTO {
  project: string;
  kind: string;
  check_id: string;
  phase: '' | 'queued' | 'running' | 'passed' | 'failed';
  activated_at: string;
  error: string;
}

// Who must approve what a try did with one node: the node's owner, as
// source says where it was read from. source is 'bundle' (the owner the
// release's code bundle records), 'contract_file' (the team of the node's
// contract file in the repository) or 'none' (no owner was found, and owner is
// then '').
export interface ApproverDTO {
  node_id: string;
  owner: string;
  source: ApproverSource;
}

// The answer a person gave to a fix's check approval, as the gRPC read
// carries it: answer is the proto enum's name, answered_by who answered ('' when
// the ui knew no user) and answered_at an RFC3339 time.
export interface CheckApprovalDTO {
  answer: 'CHECK_APPROVAL_ANSWER_RUN_CHECK' | 'CHECK_APPROVAL_ANSWER_REJECT' | 'CHECK_APPROVAL_ANSWER_UNSPECIFIED';
  answered_by: string;
  answered_at: string;
}

export interface FixDTO {
  id: string;
  source: string;
  release_id: string;
  node_id: string;
  error_signature: string;
  // try is the try's number in its round, from 1; 0 is
  // the round's hand-over row, written once its tries are spent
  // (HAND_OVER_TRY).
  try: number;
  // Lifecycle of the try this row records. Three are in flight and carry no reviewable
  // fix yet: 'generating' while the fix is being produced,
  // 'awaiting_approval' while the drafts wait for a person to approve their
  // release check (the install's check approval), and 'verifying' while a
  // release check judges the produced fix through every stage a release
  // passes. The rest are terminal: 'proposed' (a fix ready for review),
  // 'skipped', 'failed', 'handed_over'.
  status: string;
  confidence: string;
  rationale: string;
  proposed_sql_uri: string;
  diff_uri: string;
  candidate_fix_sql_uri: string;
  candidate_fix_diff_uri: string;
  source_resolved: boolean;
  repo: string;
  commit_sha: string;
  file_path: string;
  model: string;
  created_at: string;
  pr_url: string;
  pr_number: number;
  pr_state: string;
  pr_opened_at: string;
  pr_opened_by: string;
  pr_closed_at: string;
  // release_check_id is the id of the first of release_checks; the
  // single-check view of them. Set while the try is 'verifying' and
  // still set on the 'proposed' or 'failed' row it became, so the release
  // check that decided a try is always reachable from it. Empty on a
  // try judged without one.
  release_check_id: string;
  // verify_error is why that release check rejected the fix — the reason a
  // python contract try reached 'failed'. Empty unless the release check
  // failed.
  verify_error: string;
  // Every file this fix changes. Absent or empty on a fix that has
  // no real repository source to edit — a candidate-only fix — in which case
  // the single-file diff_uri above still points at a previewable diff.
  edits?: FileEditDTO[];
  // round is the release's round this try
  // belongs to. Absent on a fix that names no round, which the
  // reader treats the same as round 1.
  round?: number;
  // resolved_node_ids lists every failing node this try addresses. Absent
  // or empty on a legacy single-node fix (or one from before batching
  // existed), in which case node_id — the representative (first resolved)
  // node — is the try's sole member. See fixNodeIds.
  resolved_node_ids?: string[];
  // node_outcomes carries how this try ended for each node it resolved,
  // keyed by node id. Absent or missing an entry for a legacy row or a node
  // the try did not record separately, in which case the fix's own
  // status/rationale describe that node too. See fixStatusForNode /
  // fixReasonForNode.
  node_outcomes?: Record<string, NodeOutcomeDTO>;
  // release_checks lists the release checks this try ran, one per
  // edited project that needed one. Empty on a fix judged without one,
  // or a legacy row that only ever tracked a single release_check_id.
  release_checks?: ReleaseCheckDTO[];
  // pull_requests is one entry per (fix, project) pull request; absent
  // or empty on a fix that never entered the PR lifecycle, or one from
  // before the per-project split existed — in which case the singular pr_*
  // fields above describe its one (legacy, project '') pull request. See
  // fixPullRequests.
  pull_requests?: PullRequestDTO[];
  // pr_projects is the sorted owning-project groups this fix's pull
  // requests split into; absent, or [''], for a legacy (unsplit) fix.
  // See fixPrProjects.
  pr_projects?: string[];
  // projects is every project this try touched — the failing nodes'
  // projects plus the edited ones, sorted — the same set the server's
  // `project` list filter matches a fix on. Absent from a fix
  // served by an agent-remediation that predates the field. See
  // fixProjects.
  projects?: string[];
  // approvers is who must approve what this try did with each node a
  // remediation settled at its end, the fixed and the handed-over nodes, one
  // entry per node sorted by node_id. Absent or empty on a try row with
  // no remediation id, one with no approvers recorded, or one served by an
  // agent-remediation that predates the field.
  approvers?: ApproverDTO[];
  // check_approval is the answer a person gave to this try's check approval,
  // kept whatever the try became; null or absent while nobody has answered
  // and on a try that never waited for one.
  check_approval?: CheckApprovalDTO | null;
}

// A fix's release check puts a remediation try's fix through every stage
// a release passes, without becoming the live release. verifies_release_id names the
// release whose fix it judges.
export interface ReleaseCheckDetail {
  check_id: string;
  status: string; // received|compiling|parsing|checking_tables|seed_building|validating|passed|failed
  changed_project: string;
  verifies_release_id: string;
  // round and try name the try whose fix the check judges.
  round: number;
  try: number;
  created_at: string;
  activated_at: string;
  finished_at: string;
  transitions: ReleaseTransition[];
  validation_node_ids: string[] | null;
  failing_nodes: string[] | null;
  fail_reason: string;
  fail_detail: string;
  per_node_results: NodeValidationResult[] | null;
  image_tags: Record<string, string>;
  manifest_kind: string;
  // What the parse reported, as on a release (see ReleaseDetail): absent until
  // the parse reports them, and absent on a release check whose parse never
  // did.
  parse_ms?: number;
  contracts_ms?: number;
  contracts_by_family?: Record<string, number>;
  // The release check warnings of its nodes, as on a release.
  warnings?: ReleaseWarning[];
}

// One row of a release's release-check list, newest first.
export interface ReleaseCheckSummary {
  check_id: string;
  status: string;
  project: string;
  // round and try name the try whose fix the check judges.
  round: number;
  try: number;
  created_at: string;
  activated_at: string;
  finished_at: string;
  fail_reason?: string;
}

// The one release check — a candidate release's or a fix's — that holds the
// release queue's single slot. verifies_release_id, round and try
// are present only when check_kind is 'fix'.
export interface ReleaseQueueActive {
  check_id: string;
  check_kind: 'candidate' | 'fix';
  status: string;
  project: string;
  since: string;
  verifies_release_id?: string;
  round?: number;
  try?: number;
}

export interface ReleaseQueueResponse {
  active: ReleaseQueueActive | null;
}

// A changed node upstream of what a rebase re-runs, as the rebase preview
// names it. downstream counts the live schedule's nodes below it;
// last_success_seconds is the duration of its latest successful run, null
// when it has never succeeded.
export interface ChangedUpstreamNode {
  project_name: string;
  schema_name: string;
  table_name: string;
  downstream: number;
  last_success_seconds: number | null;
}

// What a rebase of a failed or cancelled run would run on the live release
// (GET /api/runs/:id/rebase-preview). will_run splits into
// failed_or_skipped + new_nodes + changed_upstream + downstream, and
// will_run + inherited = total_nodes. changed_nodes lists every changed
// upstream node the include_changed_upstream option adds, whether or not the
// preview included them.
export interface RebasePreview {
  release_id: string;
  promotion_seq: number;
  total_nodes: number;
  will_run: number;
  failed_or_skipped: number;
  new_nodes: number;
  changed_upstream: number;
  downstream: number;
  inherited: number;
  changed_nodes: ChangedUpstreamNode[];
}

// WorkerCheckDTO is the last result of one of a worker's checks: check is a
// word of the worker_check vocabulary, checked_at when it last ended (null
// until it ran, for the pause, the policy file, the maximum Job size and the
// clock, which the worker watches rather than runs, and for a check that is
// off), running is true while it runs again, and off is true for a check the
// worker's settings switch off, whose problem says why.
export interface WorkerCheckDTO {
  check: WorkerCheck;
  passed: boolean;
  problem: string;
  checked_at: string | null;
  running: boolean;
  off: boolean;
}

// WorkerDTO is one worker's connection as GET /api/workers answers it, from
// execution-controller's WorkerQuery.ListWorkers. clock_offset_seconds is the
// worker's clock minus the database's (positive: ahead), null until the worker
// has reported it. ready is whether it takes work, failed_check the first
// check that keeps it from it, and checks the last result of each check.
export interface WorkerDTO {
  tenant_id: string;
  worker_id: string;
  connected: boolean;
  connected_since: string | null;
  disconnected_since: string | null;
  from_address: string;
  version: string;
  clock_offset_seconds: number | null;
  held_by_instance: string;
  ready: boolean;
  failed_check: string;
  takeovers: number;
  renewed_at: string | null;
  checks: WorkerCheckDTO[];
}

export interface WorkersResponse {
  workers: WorkerDTO[];
  read_at: string | null;
}
