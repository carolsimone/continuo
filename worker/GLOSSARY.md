# worker

The worker runs each attempt's Job in its own cluster, following the recipe execution-controller sends, and reports how the attempt ended. It is the only part of continuo that talks to Kubernetes, and it never decides what an ending means. The shared words (worker, worker connection, recipe, intent, exit record, refusal, secret role, stamp, start-up check, live output, masking, customer bucket) are in the root `GLOSSARY.md`.

## Language

**Job network policy**:
The NetworkPolicy that limits where the pod of a worker's Job, and of its check Jobs, may connect: the cluster's DNS, the worker's file port, its telemetry port and the warehouse, never the Kubernetes API server or a cloud metadata address. It selects every pod the worker labels `continuo.dev/job-network`, so the worker's network policy check runs under it and proves the cluster enforces it.
_Avoid_: firewall, egress rules (alone), sandbox

**Blocked connection**:
A connection from a Job's pod that the cluster's network does not let through, whether it answers with an error or stays silent. A new pod's first connections can be blocked until the network knows the pod's address.
_Avoid_: refused connection (a refusal is the worker's answer), rejected connection (a rejection is the end of a candidate release that failed)

**Telemetry port**:
The worker's port that takes the node telemetry of its Jobs' pods, and only that of a live pod of one of its own Jobs, which the pod proves with its pod token.
_Avoid_: OTLP endpoint, collector, metrics port (the worker's own metrics are on that one)

**Paused worker**:
A worker its tenant has paused with its pause switch (the key `paused` of its settings ConfigMap): its running Jobs finish, it takes no new Run, and its own check Jobs keep their schedule.
_Avoid_: drained worker, disabled worker, suspended worker

**Snapshot**:
What a worker sends right after Welcome on every connection: one progress message for every attempt it holds, the sealed exit record of each one execution-controller has not stored, then SnapshotDone. It is the worker's view of its own Jobs, which execution-controller compares with its own records before it sends any intent.
_Avoid_: state dump, sync, inventory (a release's snapshot is a **Release**, in the root `GLOSSARY.md`)

**StopRun**:
An intent that asks the worker to end every attempt of one run and to refuse any later Run of it (a Run sent again for an attempt the worker follows or sealed is answered as before). The worker deletes the run's Jobs, waits until their pods are gone, and answers each attempt with its exit record.
_Avoid_: cancel (a person or run-controller cancels a run; the StopRun is how execution-controller tells the worker), kill, abort

**Claim**:
An intent that asks the worker what it holds of one attempt, naming the Job an execution-controller of an earlier version created for it, which the worker adopts when it holds no Job of its own for the attempt. It creates no Job; the worker answers with the attempt's progress and exit record, or with the ending `unknown_attempt`.
_Avoid_: query, lookup, probe

**Staging**:
Moving the files a recipe names into a Job's pod before any container that reads them starts, and the files the Job wrote back out after its last container ends.
_Avoid_: hydration, file sync, sidecar

**Shared-folder rule**:
The worker's rule that a scratch folder a container with a secret role reads is written only by containers that carry every one of its secret roles, or by the worker's own steps: the stage steps and `mask-setup`, the copy of `mask` and continuo-dbt into the pod. The worker refuses a recipe that breaks it, outside a Job that runs a fix's code, with `folder_refused`, before any Job exists. It is one of the worker's rules, beside the rule that a container with a secret role reads only a file that matches its stamp, the rule that a recipe asks for a stamp only on an output that the worker or containers with a secret role write (refused with `stamp_refused`, in every Job), the rule that a container with a secret role runs under the `mask` that `mask-setup` copied (refused with `mask_missing`, in every Job), and the rules on a recipe's images, deadline and secret roles.
_Avoid_: folder policy, mount rule, policy file (the tenant's own list)

**Policy file**:
The tenant's own list, in a ConfigMap of its cluster that continuo's side cannot change, of the image repositories that may receive each secret role and the commands each may run there. It is an allow list: a role it does not name goes to no container. The worker checks every container that carries a role against it, reading the command past continuo's wrappers, and refuses a recipe that breaks it with `policy_refused`; without a file that reads, the worker is not ready and refuses every Run with `not_ready`.
_Avoid_: policy (alone: the network policy and the admission policy are other things), rules file, customer rules, allow list (alone), allow list file

**Admission policy**:
Rules that Kubernetes itself checks on every Job created in the worker's namespace, whoever creates it: the chart's ValidatingAdmissionPolicy, which repeats the worker's rules that a Job shows by itself (the Job ServiceAccount with no token for the Kubernetes API, the Restricted settings, only scratch folders, the Secrets of the Job's own project and the pod token in the main container, a deadline of at least a second and at most the maximum, images by digest from the allowed repositories), and refuses any later change to a Job's pod template or deadline. A worker that is broken, or broken into, still cannot create a Job outside them.
_Avoid_: policy (alone), webhook, policy file (the tenant's own list)

**Local record**:
The lines the worker writes in its own log, in its own cluster, for every recipe it receives (its digest, its project, and each container's image, secret roles and command) and every decision it takes on one: accepted, refused with its rule, sent again and answered as before, Job created, Job not created, Job creation cut by the worker's stop, Job found when the worker starts, Job deleted. A company's own security tools read them to check what ran without asking continuo.
_Avoid_: audit log (the ui's audit lines are another thing), journal, trail

**File folder**:
The worker's own folder in its pod, where it keeps the copies of the inputs its Jobs read, the buffers of the inputs it checks, the outputs it holds, the failed-log copies and the log backups. It lasts as long as the worker's pod.
_Avoid_: worker's disk, disk folder, file dir

**Log backup**:
The copy of a full log the worker keeps in its file folder until the customer bucket holds the full log.
_Avoid_: disk copy, spooled log
