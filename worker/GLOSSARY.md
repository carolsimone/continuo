# worker

The worker runs each attempt's Job in its own cluster, following the recipe execution-controller sends, and reports how the attempt ended. It never decides what an ending means. The shared words (worker, worker connection, recipe, intent, exit record, refusal, secret role, stamp, start-up check, live output, masking, customer bucket) are in the root `GLOSSARY.md`.

## Language

**Policy file**:
The tenant's own list, kept in its own cluster, of which images may receive each secret role and which commands they may run. Anything it does not list is refused.
_Avoid_: policy (alone), rules file, allow list (alone)

**Paused worker**:
A worker its tenant has paused: its running Jobs finish, and it starts no new one.
_Avoid_: drained worker, disabled worker, suspended worker

**Staging**:
Moving the files a recipe names into a Job's pod before its first container starts, and the files the Job wrote back out after its last container ends.
_Avoid_: hydration, file sync, sidecar
