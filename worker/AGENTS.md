# `worker`
One sentence per line, so git merges edits to different sentences.

`worker` — the component that runs continuo's Jobs where the data lives: every attempt execution-controller hands it ("What it runs" in `docs/arch/components/worker.md` lists them), from the Run intent to the sealed exit record.
`docs/arch/components/worker.md` states what the worker does, and a change to the worker updates it in the same pull request.
Its sections: the settings and what an invalid one does ("Configuration"), the connection to execution-controller ("Connection"), how it runs an attempt and what the exit record holds, within which budgets ("Attempts"), the files its Jobs read and write ("Staging") and how it stamps them and checks their stamps, and the shared-folder rule ("Stamps").
Its other sections: the line it writes in its own log for every recipe it receives and every decision it takes, whatever `LOG_LEVEL` says ("The local record"), its own metrics ("Metrics"), its `/status` endpoint ("Status endpoint") and how the chart, docker-compose and the e2e suite run it ("Deployment").
The steps of one attempt, from its launch in execution-controller to the report run-controller reads, are listed with the function and the file that take each, on both sides of the connection, in "Where an attempt flows" of the same file.

## Rules

- `service/*` imports no `adapters/*` package and no gRPC or proto package (`TestServiceHandlersDoNotImportAdapters` guards `worker/service`), and `domain/*` carries no `json:` tag.
- Every message of the worker connection holds its whole meaning in its own fields.
- The worker speaks the protocol `pkg/workerprotocol.ProtocolVersion` names, and a change to the messages or the service of `pkg/proto/worker/v1` raises it (`TestTheWorkerContractChangesOnlyWithItsProtocolVersion`).
- "Worker port" in `docs/arch/components/execution-controller.md` states the current protocol version and what each older one lacks, which is why execution-controller refuses a worker that speaks only an older one.
- It never decides what an ending means, and never chooses its tenant: the tenant is the one its certificate names.
- It writes only the names of the Secrets and keys a recipe names (`secretKeyRef`), and never reads a value.
- The files a Job reads and writes go through the worker by the ids its recipe names, and the recipe never says where a file is stored, which only execution-controller knows.
- It reads a Run's recipe only with `pkg/recipe/recipepb.FromProto`, the mapping execution-controller encodes it with (`recipepb.ToProto`).
- Its stamp key never leaves it: it stamps every output it hands over and serves an input a container with a Secret reads only once its stamp matches (`domain/stamp`, `domain/rules`), and continuo's side keeps the stamps but can neither make nor check one ("Stamps" in `docs/arch/components/worker.md`).
- It decides which inputs must match their stamp, and whether a recipe keeps the shared-folder rule, from the recipe alone (`domain/rules`), knowing nothing of dbt or node kinds.
- The test of `pkg/recipe/recipepb` fills every field of `recipe.Recipe` by reflection and sends it over the wire, so a field the mapping forgets fails it.
- `pkg/recipe/testdata` holds a golden recipe of each kind of attempt the worker runs, which execution-controller's tests write, and `adapters/k8sjobs/testdata/<case>.job.json` the Job the worker builds from each (`TestTheJobOfEachGoldenRecipeIsItsGoldenJob`, which `-update` rewrites), so a change to a recipe or to `k8sjobs.JobOf` shows in a golden Job.
- `pkg/workerprotocol/testdata/endings.json` is the table of the Kubernetes endings the worker handles, and of the worker's end of an attempt once its pod succeeded, before the Job's `Complete` condition: the word the worker describes it by, its text, the failure reason and the message the attempt reports.
- `domain/attempt` holds the worker's word and text to that table, and the table holds `execution-controller/domain/model` to the same reason and message from the worker's exit record (`ExitRecord.Facts`, `TestTheWorkersWordGivesTheTablesFailureReasonAndMessage`).
- One state is left out of that table: a pod that succeeded on its own whose Job the Job controller then marked `DeadlineExceeded`, which the worker reads as `none` (`attempt.Observation.Ending`, tested in `domain/attempt`), since the pod finished its work.
- A missing or invalid setting stops it at startup, naming the variable, and the log never repeats a proxy setting it refused.
- It reads its Jobs and their pods from its watch's copy (`ports.Jobs.Observe`), so following them sends the API server no request, and reads them live (`ports.Jobs.ObserveLive`) only where the copy cannot answer and before a step that cannot be undone: the choice to end an attempt by deleting its Job, a Delete tried again after a note or a Delete that failed or after a restart, sealing an exit record, a Stop's choice between ending an attempt and keeping its result, and the end of a Stop's wait.

## What execution-controller counts on

"Connection" and "Attempts" in `docs/arch/components/worker.md` state each of these in full; execution-controller decides attempts on them, so a change to one changes execution-controller too.
- It is the only part of continuo that talks to Kubernetes: execution-controller holds no Kubernetes access, so every Job, pod and log of an attempt is the worker's to create, follow, end and delete.
- Every Job and pod the worker creates carries `continuo.dev/worker=<WORKER_ID>` (`recipe.WorkerLabel`); a Job it adopts for a Claim gets the label on the Job, and its pods, which carry none, are read live.
- It always closes its connection before it opens a new one, so a message on an older connection after a newer one took the lease comes from a second process holding its key, a takeover.
- It acts on no Welcome or intent whose epoch is older than the highest it has seen (`domain/epoch.Guard`) and closes the connection that carried it, so an instance that lost the worker's lease cannot act through it.
- After every Welcome it sends its snapshot first, whole and in order, ending with SnapshotDone, listing every attempt it holds, so an accepted attempt the snapshot leaves out lost its Job.
- It acts on intents one at a time, in number order, and on no intent after a Stop or a StopRun until no pod of what it stops can run, so a Run numbered after a Stop never starts beside a pod the Stop is still ending.
- Its "done up to" stays below an intent whose answer is not settled (`domain/attempt.Ledger`): a Run, a Claim or a StopRun answered by a record with no Job until that record is stored, a Claim that waits for the Jobs to be listed, and a Stop or a StopRun until no pod of it can run.
- A Run sent again for an attempt whose Job the worker follows, or whose record it sealed, is answered as before, before any check: reported accepted, or its sealed record sent again (`run_sent_again`).
- Any other Run that reaches it after its start-by time, by its own clock, starts no Job, refused `start_by_passed`, and no creation try starts after the start-by time.
- While its clock is more than `workerprotocol.ClockOffsetLimit` off the database's, it refuses with `clock_off` every Run that is not sent again for an attempt it follows or sealed.
- Every pod of its Jobs gets the termination grace period `workerprotocol.PodStopGrace`, which execution-controller adds to a Job's deadline before it settles an attempt of a worker that stays offline.
- An attempt whose container ended before a Stop reached the worker keeps its own result, and one the worker stopped ends `stopped`, so execution-controller judges a stop by the exit record's ending, never by comparing two clocks.
- A Claim creates no Job: the worker answers with what it holds of the attempt; with no Job of its own for it, it adopts the Job the Claim names (`protocol.Claim.Adoptable`, `ports.Jobs.Adopt`: a Job of that name with no `continuo.dev/worker` label, every named label and an active deadline, patched, conditioned on its `resourceVersion`, with the worker's label and notes, `continuo-worker/adopted=true` and the time-to-live of the worker's own Jobs; a patch refused for a change since the read is tried again from the read, so an adoption that lost the race to another of the same attempt finds the Job adopted), and with neither it answers with a record whose ending is `unknown_attempt`.
- An adoption Kubernetes refuses keeps the Claim pending, with "done up to" held below it, and is tried again at each check.
- A Stop or a StopRun of an attempt whose Claim waits to adopt its Job adopts the Job first, trying again until Kubernetes lets it, so the stop never misses a Job the Claim adopts later; a Job adopted for the attempt already is adopted again with its notes, so a check and a stop that answer one Claim at once agree.
- A Run, other than one sent again, whose recipe breaks one of the worker's rules (`domain/rules.Rules.Check`: an image with no sha256 digest, an image outside `WORKER_ALLOWED_IMAGES`, a deadline over `WORKER_MAX_DEADLINE_SECONDS`, the shared-folder rule) creates no Job and is answered by a record whose ending is `refused` and whose refusal is the rule's `worker_refusal` word, which execution-controller fails `recipe_refused`.
- It seals the exit record of an attempt that has a Job on that Job before it sends it, and sends every record until execution-controller answers ExitStored, so a restarted worker sends a sealed record again and is sent again the intent of a record it held only in memory.

## Tests

Its tests run with `make test-go COMPONENT=worker`, which includes the tests tagged `integration`; those start containers, so they need Docker.
`adapters/k8sjobs` is tested against a real Kubernetes API server: etcd and kube-apiserver, each in a container (`apiserver_test.go`), at the Kubernetes version of the e2e kind cluster and the etcd version kubeadm pairs with it (`KUBERNETES_VERSION` and `ETCD_VERSION` in `scripts/lib/versions.sh`), with no controller manager and no kubelet.
The adapter runs there as a ServiceAccount bound to the Role the chart gives the worker, read from `deploy/continuo/templates/worker/deployment.yaml`, and any request the API server refuses for want of a permission fails the test.
`golden_test.go` holds the Job of every golden recipe to its golden Job (`TestTheJobOfEachGoldenRecipeIsItsGoldenJob`), and `pod_security_test.go` runs each through Kubernetes' own Pod Security evaluator at the Restricted level (`TestThePodOfEachGoldenRecipesJobMeetsTheRestrictedPodSecurityStandard`).
`adapter_integration_test.go` tests there that the Job of every golden recipe is one the API server accepts, and `Create`: it creates, adopts a Job of the name that carries the recipe's labels and was made for the same attempt, answers a Job with other labels, or made for another attempt, `ErrNameTaken` and returns the Job's own creation time.
It tests there `Seal`, `Judge` and `MarkStored`, read back by `List`, the largest record the budgets allow included, while an unbounded record is refused.
It tests there `Adopt` (`TestTheAdapterKeepsTheAdoptContract`, `adopt_integration_test.go`): the contract `service/ports/jobstest.RunAdoptContract`, which the attempt owner's fake keeps too (`TestFakeJobsKeepsTheAdoptContract`).
It tests there `List` (only the Jobs labelled with the worker's id, a note that does not parse listed as absent), `Delete` (in the foreground; a Job that is gone is no error) and `Watch` (a change of a Job, or of a pod labelled with the worker's id, reaches `Changes`).
It tests there a Job of a recipe with outputs, whose outputs `List` reads back with a sealed record that says what became of each file.
No kubelet and no Job controller run there, so a test that needs a Job's pod, or a container that starts or ends, writes them as admin, as those two would (`kubelet_test.go`).
It tests there that `Observe` reads the watch's copy with no request (one check of 50 held Jobs, a container's end once its change arrived) and reads live a Job the copy does not hold, that every read lists a Job's pods by name, that the API server keeps the worker's Job to one pod and one completion, which `attempt.Observation.Ended` counts on, and the requests the attempt owner over the adapter sends for one attempt from its Run to its sealed record and for one the worker ends itself (`watch_copy_integration_test.go`).
`BenchmarkACheckOf50HeldJobs` (`observe_bench_test.go`) measures one check of 50 held Jobs there, with the worker's own rate limit, and reports the requests it sends.
`service/ports/jobstest` holds the contract of the reads of `ports.Jobs`, which the adapter keeps there (`TestTheAdapterKeepsTheReadContract`) and the attempt owner's fake keeps in its unit tests (`TestFakeJobsKeepsTheReadContract`).
`adapter_test.go` reads client-go's fake clientset: the log `ReadLog` returns, which is a kubelet's alone (the e2e suite reads the pods of real Jobs), how `Observe` maps a pod's containers, and the addresses `PodAddresses` returns.
The e2e suite tests the worker on the real stack (`tests/e2e/README.md` describes each test): its connection (`worker_connection_test.go`, `worker_proxy_test.go`) and the break-on-purpose tests of a running attempt (`worker_reconnect_test.go`).
In `worker_jobs_test.go` it tests a Job name another attempt's Job holds (`TestE2E_Worker_AJobNameAnotherAttemptHoldsFailsTheAttemptWithoutARetry`) and a refusal whose exit record never reached execution-controller (`TestE2E_Worker_ARefusalNeverStoredIsSentAgainAndRefusedAgain`).
It tests there too a finished Job kept for the debugging window, then deleted (`TestE2E_Worker_AJobIsKeptForTheDebuggingWindowOnceItsRecordIsStored`).
