{{- define "continuo.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "continuo.labels" -}}
helm.sh/chart: {{ include "continuo.chart" . }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
app.kubernetes.io/instance: {{ .Release.Name | quote }}
app.kubernetes.io/part-of: {{ include "continuo.name" . }}
{{- end -}}

{{- define "continuo.selectorLabels" -}}
app.kubernetes.io/instance: {{ .root.Release.Name | quote }}
app.kubernetes.io/name: {{ .name }}
{{- end -}}

{{/* Continuo-owned image ref. Call: include "continuo.image" (dict "root" $ "name" "run-controller") */}}
{{- define "continuo.image" -}}
{{- $tag := default .root.Chart.AppVersion .root.Values.global.imageTag -}}
{{- include "continuo.pinnedImage" (dict "root" .root "name" .name "tag" $tag) -}}
{{- end -}}

{{/* The reference of the continuo image continuo-<name> at tag:
     <registry>/<prefix>/continuo-<name>:<tag>, followed by @<digest> when
     files/image-digests.yaml records a digest of the image for exactly that
     tag. A published chart carries a digest for each continuo image, which the
     release workflow writes at the release's tag
     (scripts/release/pin-image-digests.sh), so a moved tag cannot change what
     runs; an image rendered at any other tag, such as a global.imageTag
     override, is named by that tag alone. A copy of the image in another
     registry (global.imageRegistry) keeps the digest. With no registry
     (global.imageRegistry: "", images side-loaded onto the nodes) the image
     is named by tag alone too: a side-loaded image has no registry digest a
     node can match. Call:
     include "continuo.pinnedImage" (dict "root" $ "name" "run-controller" "tag" "v1.2.3") */}}
{{- define "continuo.pinnedImage" -}}
{{- $repo := printf "%s/continuo-%s" .root.Values.global.imageRepositoryPrefix .name -}}
{{- if .root.Values.global.imageRegistry -}}
{{- $repo = printf "%s/%s" .root.Values.global.imageRegistry $repo -}}
{{- end -}}
{{- $recorded := (.root.Files.Get "files/image-digests.yaml" | fromYaml).images | default dict -}}
{{- $pin := get $recorded .name | default dict -}}
{{- if and .root.Values.global.imageRegistry $pin.digest (eq (toString $pin.tag) (toString .tag)) -}}
{{- printf "%s:%s@%s" $repo .tag $pin.digest -}}
{{- else -}}
{{- printf "%s:%s" $repo .tag -}}
{{- end -}}
{{- end -}}

{{/* The validation image for the SRE-selected engine. Engine name maps to
     the external continuo-python-runtime-<engine> image, released from
     github.com/carolsimone/continuo-python-runtime; validation.imageTag pins its
     version independently of the chart appVersion — that image releases from
     its own repository. The engine is part of the image NAME so the tag
     position stays free for an @sha256:<digest> immutable pin. The $supported
     list is the set of engines with a published library + image.

     validation.imageTag is optional in the schema (not `required`): an
     existing release upgraded without merging the new chart defaults (e.g.
     `helm upgrade --reuse-values`) has no way to supply it, and a hard
     schema requirement would abort that upgrade before this template — or
     the upgrade NOTES — ever renders. A YAML `imageTag: null` override
     collapses to the same "key absent" state, since Helm drops a key whose
     override value is null before merging, so both cases fall back to
     CONTINUO_VALIDATION_DEFAULT_TAG below.

     A present-but-empty string ("") is different: it survives the merge, so
     it is a real, deliberate misconfiguration rather than an absent key, and
     the schema's `minLength: 1` already rejects it wherever the schema sees
     the merged value. This `fail` is the backstop for the one case the
     schema cannot see: `helm upgrade --reuse-values` re-supplying an
     already-stored empty string.

     scripts/check-validation-image-pin.sh renders this template with
     validation.imageTag unset to assert CONTINUO_VALIDATION_DEFAULT_TAG
     below stays in sync with values.yaml's default — keep them equal.

     An explicit validation.imageTag override also gets a capability gate,
     the same fail-closed treatment as validation.engine above. Three known-bad
     ranges are refused, each because the pinned runner cannot run what
     continuo already sends it: v0.0.x-v0.3.x predate python-csv
     support (added in v0.4.0) — that runner ignores the "kind"/"csv_source"
     contract fields, so a csv node with a mismatched header would promote
     unvalidated; v0.4.x predate check_binds (dbt-test bind checks, added in
     v0.5.0) — that runner does not run the "kind: check_binds" nodes emitted
     for a changed dbt test, so a release with a changed test would promote its
     bind unvalidated; v0.5.x-v0.14.x predate the dependents_check and
     build_from_prod ops (added in v0.15.0) — execution-controller runs
     dependents_check before every seed load that creates its table again and
     build_from_prod for every unchanged upstream a release check builds, so
     each such load and release check would fail. Together the three gates
     refuse every tag below v0.15.0. A
     tag that isn't even shaped like "vX.Y.Z" (optionally "@sha256:<digest>")
     can't be compared against those ranges at all, so it fails closed the same
     way rather than rendering a chart that may silently skip validation. */}}
{{- define "continuo.validation.image" -}}
{{- $eng := .Values.validation.engine | default "postgres" -}}
{{- $supported := list "postgres" "trino" "duckdb" -}}
{{- if not (has $eng $supported) -}}
{{- fail (printf "validation.engine=%q is not available: only %s have a published continuo-python-runtime image today. Adding an engine means publishing its continuo-python-runtime-<engine> library + image; it ALSO means you (the operator) must supply that engine's own warehouse connection (set validation.createWarehouseSecret=false and provide a Secret with THAT engine's keys — e.g. the trino library reads TRINO_*, not POSTGRES_*) and configure your dbt team images with that engine's dbt profile. See the validation: block in values.yaml." $eng (join ", " $supported)) -}}
{{- end -}}
{{- $tag := "" -}}
{{- if hasKey .Values.validation "imageTag" -}}
{{- $tag = .Values.validation.imageTag -}}
{{- if not $tag -}}
{{- fail "validation.imageTag is set to an empty string; unset the key entirely to use the chart's default continuo-python-runtime-<engine> image tag, or set a real value (\"vX.Y.Z\" or \"vX.Y.Z@sha256:<digest>\")" -}}
{{- end -}}
{{- $bareTag := regexReplaceAll "@.*$" $tag "" -}}
{{- if not (regexMatch "^v[0-9]+\\.[0-9]+\\.[0-9]+$" $bareTag) -}}
{{- fail (printf "validation.imageTag=%q is not shaped like a released continuo-python-runtime tag (\"vX.Y.Z\" or \"vX.Y.Z@sha256:<digest>\"); the chart cannot tell whether an unparseable tag predates python-csv validation support (added in v0.4.0), so it refuses to render rather than risk silently skipping the csv header check. Re-pin to a real vX.Y.Z tag." $tag) -}}
{{- end -}}
{{- if regexMatch "^v0\\.[0-3]\\." $bareTag -}}
{{- fail (printf "validation.imageTag=%q predates python-csv validation support (added in v0.4.0): topology-controller already accepts \"kind: python-csv\" nodes and emits csv_source, but this runner ignores that field and reports success without checking the file's header, so a csv node with a mismatched header would promote unvalidated. Re-pin validation.imageTag to \"v0.27.0\" or later, or drop the override to track the chart's default." $tag) -}}
{{- end -}}
{{- if regexMatch "^v0\\.4\\." $bareTag -}}
{{- fail (printf "validation.imageTag=%q predates check_binds (dbt-test bind checks, added in v0.5.0): topology-controller already emits \"kind: check_binds\" nodes for a changed dbt test, but this runner does not run them and would report success without checking that the test binds, so a release with a changed test would promote its bind unvalidated. Re-pin validation.imageTag to \"v0.27.0\" or later, or drop the override to track the chart's default." $tag) -}}
{{- end -}}
{{- if regexMatch "^v0\\.([5-9]|1[0-4])\\." $bareTag -}}
{{- fail (printf "validation.imageTag=%q predates the dependents_check and build_from_prod ops (added in v0.15.0): execution-controller runs dependents_check before every seed load that creates its table again and build_from_prod for every unchanged upstream a release check builds, and this runner knows neither op, so each such load and release check would fail. Re-pin validation.imageTag to \"v0.27.0\" or later, or drop the override to track the chart's default." $tag) -}}
{{- end -}}
{{- if regexMatch "^v0\\.1[56]\\." $bareTag -}}
{{- fail (printf "validation.imageTag=%q predates the report-mode dependents check that exits 0 by itself (added in v0.17.0): execution-controller runs a seed's dependents check in report mode as its one plain command, and this runner exits 2 there when it cannot run the check, which fails the seed's load. Re-pin validation.imageTag to \"v0.27.0\" or later, or drop the override to track the chart's default." $tag) -}}
{{- end -}}
{{- if regexMatch "^v0\\.17\\." $bareTag -}}
{{- fail (printf "validation.imageTag=%q predates validation building its SQL in the pod (added in v0.18.0): the worker stages each changed node's compiled SQL or spec as a local file with the list of upstream tables to read from the candidate schema, and this runner reads neither, so every release check of a changed dbt or Python node would fail. Re-pin validation.imageTag to \"v0.27.0\" or later, or drop the override to track the chart's default." $tag) -}}
{{- end -}}
{{- if regexMatch "^v0\\.18\\.0$" $bareTag -}}
{{- fail (printf "validation.imageTag=%q predates finding a candidate schema without creating it (added in v0.18.1): a fix's release check runs the fix's nodes with the project's verify login (worker.secretRoles warehouse_verify), which may create no schema, and on Postgres this runner runs CREATE SCHEMA before every node, which Postgres refuses to such a login even when the schema is there, so every fix's release check would fail. Re-pin validation.imageTag to \"v0.27.0\" or later, or drop the override to track the chart's default." $tag) -}}
{{- end -}}
{{- if regexMatch "^v0\\.18\\." $bareTag -}}
{{- fail (printf "validation.imageTag=%q predates the tables_exist op (added in v0.19.0): before a release check plans its candidate build, the worker runs a Job per project that asks with the project's login which of the tables the check may copy production holds, and this runner knows no such op, so every release check that copies a table would fail. Re-pin validation.imageTag to \"v0.27.0\" or later, or drop the override to track the chart's default." $tag) -}}
{{- end -}}
{{- if regexMatch "^v0\\.19\\." $bareTag -}}
{{- fail (printf "validation.imageTag=%q predates the check_seed op (added in v0.20.0): a release check builds a changed seed's candidate table with no rows and runs the seed's check, which confirms the table holds no row and checks each value of the seed's CSV against its column's type, and this runner knows no such op, so every release check of a changed seed would fail. Re-pin validation.imageTag to \"v0.27.0\" or later, or drop the override to track the chart's default." $tag) -}}
{{- end -}}
{{- if regexMatch "^v0\\.2[0-6]\\." $bareTag -}}
{{- fail (printf "validation.imageTag=%q predates the ops around a team's own dbt (added in v0.27.0): in a release check the project's own dbt builds the table of each changed model and snapshot, between the ops write_empty_sql, copy_if_exists and read_columns, and this runner knows none of them, so every release check of a changed model or snapshot would fail. Re-pin validation.imageTag to \"v0.27.0\" or later, or drop the override to track the chart's default." $tag) -}}
{{- end -}}
{{- else -}}
{{- $tag = "v0.27.0" -}}{{/* CONTINUO_VALIDATION_DEFAULT_TAG — must equal values.yaml's validation.imageTag default */}}
{{- end -}}
{{- include "continuo.pinnedImage" (dict "root" . "name" (printf "python-runtime-%s" $eng) "tag" $tag) -}}
{{- end -}}

{{/* LOG_LEVEL for every component, from global.logLevel, rendered as given. The
     components match the level without regard to case and treat an unset or
     empty one as info; any other name stops every component at startup, so the
     render fails on it first. $accepted is pkg/config.AcceptedLogLevels, and
     pkg/streams' TestChartLogLevelsMatchTheComponents pins the two lists to each
     other. The shared ConfigMap includes this helper, so every install runs the
     check. */}}
{{- define "continuo.logLevel" -}}
{{- $level := .Values.global.logLevel | default "info" -}}
{{- $accepted := list "debug" "info" "warn" "warning" "error" -}}
{{- if not (has (lower $level) $accepted) -}}
{{- fail (printf "global.logLevel=%q is not a log level the components accept: use one of %s, in any case (INFO, Info and info all work). A component given another level refuses to start." $level (join ", " $accepted)) -}}
{{- end -}}
{{- $level -}}
{{- end -}}

{{- define "continuo.podSecurityContext" -}}
runAsNonRoot: true
seccompProfile:
  type: RuntimeDefault
{{- end -}}

{{- define "continuo.containerSecurityContext" -}}
allowPrivilegeEscalation: false
readOnlyRootFilesystem: true
capabilities:
  drop: ["ALL"]
{{- end -}}

{{/* "true" when the chart records continuo's image digests
     (files/image-digests.yaml), as a published chart and one a deploy pinned
     do; the source tree's record is empty, and names every image by tag. With
     a record, an image renders by digest at the tag the record names, and
     continuo.worker.jobImagesPinned fails the render when an image a worker's
     Job runs renders by tag alone. */}}
{{- define "continuo.imageDigestsRecorded" -}}
{{- not (empty ((.Files.Get "files/image-digests.yaml" | fromYaml).images)) -}}
{{- end -}}

