{{- define "continuo.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{/* The chart's base name. Every name the chart gives an object, including
     every Secret it creates (<fullname>-credentials, <fullname>-postgresql,
     ...), starts with it, and every template names something, so the
     reserved-prefix checks below run here on every render. */}}
{{- define "continuo.fullname" -}}
{{- $name := "" -}}
{{- if .Values.fullnameOverride -}}
{{- $name = .Values.fullnameOverride | trunc 63 | trimSuffix "-" -}}
{{- else if contains .Chart.Name .Release.Name -}}
{{- $name = .Release.Name | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- $name = printf "%s-%s" .Release.Name .Chart.Name | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- if or (eq $name "continuo-api") (hasPrefix "continuo-api-" $name) -}}
{{- fail (printf "the chart fullname %q (the release name, or fullnameOverride) is inside the reserved \"continuo-api-\" prefix: every Secret the chart creates is named <fullname>-<suffix>, and a python-api node's data contract may name any Secret starting with \"continuo-api-\", so it could receive the chart's datastore and platform credentials. Choose a release name or fullnameOverride that neither equals \"continuo-api\" nor starts with \"continuo-api-\"." $name) -}}
{{- end -}}
{{- include "continuo.assertSecretValuesOutsideApiPrefix" . -}}
{{- $name -}}
{{- end -}}

{{/* A python-api node's data contract may name one Secret whose name starts with
     "continuo-api-" (secret_ref), which the worker attaches to the node's
     pod as environment variables when its project's api_secret role lists
     it. The prefix is reserved for those operator-created API Secrets, so a
     Secret the chart is told to use for its own credentials, or for a
     project's role that maps to a Secret (each role of worker.secretRoles but
     api_secret, which lists them), must not carry it. */}}
{{- define "continuo.assertSecretValuesOutsideApiPrefix" -}}
{{- $v := .Values -}}
{{- $names := dict
      "postgresql.auth.existingSecret" $v.postgresql.auth.existingSecret
      "externalDatabase.existingSecret" $v.externalDatabase.existingSecret
      "redis.auth.existingSecret" $v.redis.auth.existingSecret
      "externalRedis.existingSecret" $v.externalRedis.existingSecret
      "neo4j.auth.existingSecret" $v.neo4j.auth.existingSecret
      "externalNeo4j.existingSecret" $v.externalNeo4j.existingSecret
      "minio.auth.existingSecret" $v.minio.auth.existingSecret
      "s3.existingSecret" $v.s3.existingSecret
      "auth.existingSecret" $v.auth.existingSecret
      "llm.existingSecret" $v.llm.existingSecret
      "github.existingSecret" $v.github.existingSecret
      "ingress.tls.secretName" $v.ingress.tls.secretName
      "worker.pki.existingSecret" (dig "pki" "existingSecret" "" ($v.worker | default dict))
      "worker.registration.existingSecret" (dig "registration" "existingSecret" "" ($v.worker | default dict)) -}}
{{- range $project, $roles := (dig "secretRoles" dict ($v.worker | default dict) | default dict) -}}
{{- range $role, $mapping := ($roles | default dict) -}}
{{- if kindIs "map" $mapping -}}
{{- $_ := set $names (printf "worker.secretRoles.%s.%s.secret" $project $role) (get $mapping "secret" | default "") -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- range $key := keys $names | sortAlpha -}}
{{- $name := get $names $key | default "" | toString -}}
{{- if hasPrefix "continuo-api-" $name -}}
{{- fail (printf "%s=%q is inside the reserved \"continuo-api-\" prefix: a python-api node's data contract may name any Secret starting with \"continuo-api-\", so it could receive these credentials. Rename the Secret outside that prefix." $key $name) -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{- define "continuo.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "continuo.labels" -}}
helm.sh/chart: {{ include "continuo.chart" . }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/part-of: {{ include "continuo.name" . }}
{{- end -}}

{{- define "continuo.selectorLabels" -}}
app.kubernetes.io/instance: {{ .root.Release.Name }}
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
{{- fail (printf "validation.imageTag=%q predates python-csv validation support (added in v0.4.0): topology-controller already accepts \"kind: python-csv\" nodes and emits csv_source, but this runner ignores that field and reports success without checking the file's header, so a csv node with a mismatched header would promote unvalidated. Re-pin validation.imageTag to \"v0.4.0\" or later, or drop the override to track the chart's default." $tag) -}}
{{- end -}}
{{- if regexMatch "^v0\\.4\\." $bareTag -}}
{{- fail (printf "validation.imageTag=%q predates check_binds (dbt-test bind checks, added in v0.5.0): topology-controller already emits \"kind: check_binds\" nodes for a changed dbt test, but this runner does not run them and would report success without checking that the test binds, so a release with a changed test would promote its bind unvalidated. Re-pin validation.imageTag to \"v0.5.0\" or later, or drop the override to track the chart's default." $tag) -}}
{{- end -}}
{{- if regexMatch "^v0\\.([5-9]|1[0-4])\\." $bareTag -}}
{{- fail (printf "validation.imageTag=%q predates the dependents_check and build_from_prod ops (added in v0.15.0): execution-controller runs dependents_check before every seed load that creates its table again and build_from_prod for every unchanged upstream a release check builds, and this runner knows neither op, so each such load and release check would fail. Re-pin validation.imageTag to \"v0.15.0\" or later, or drop the override to track the chart's default." $tag) -}}
{{- end -}}
{{- if regexMatch "^v0\\.1[56]\\." $bareTag -}}
{{- fail (printf "validation.imageTag=%q predates the report-mode dependents check that exits 0 by itself (added in v0.17.0): execution-controller runs a seed's dependents check in report mode as its one plain command, and this runner exits 2 there when it cannot run the check, which fails the seed's load. Re-pin validation.imageTag to \"v0.20.0\" or later, or drop the override to track the chart's default." $tag) -}}
{{- end -}}
{{- if regexMatch "^v0\\.17\\." $bareTag -}}
{{- fail (printf "validation.imageTag=%q predates validation building its SQL in the pod (added in v0.18.0): the worker stages each changed node's compiled SQL or spec as a local file with the list of upstream tables to read from the candidate schema, and this runner reads neither, so every release check of a changed dbt or Python node would fail. Re-pin validation.imageTag to \"v0.20.0\" or later, or drop the override to track the chart's default." $tag) -}}
{{- end -}}
{{- if regexMatch "^v0\\.18\\.0$" $bareTag -}}
{{- fail (printf "validation.imageTag=%q predates finding a candidate schema without creating it (added in v0.18.1): a fix's release check runs the fix's nodes with the project's verify login (worker.secretRoles warehouse_verify), which may create no schema, and on Postgres this runner runs CREATE SCHEMA before every node, which Postgres refuses to such a login even when the schema is there, so every fix's release check would fail. Re-pin validation.imageTag to \"v0.20.0\" or later, or drop the override to track the chart's default." $tag) -}}
{{- end -}}
{{- if regexMatch "^v0\\.18\\." $bareTag -}}
{{- fail (printf "validation.imageTag=%q predates the tables_exist op (added in v0.19.0): before a release check plans its candidate build, the worker runs a Job per project that asks with the project's login which of the tables the check may copy production holds, and this runner knows no such op, so every release check that copies a table would fail. Re-pin validation.imageTag to \"v0.20.0\" or later, or drop the override to track the chart's default." $tag) -}}
{{- end -}}
{{- if regexMatch "^v0\\.19\\." $bareTag -}}
{{- fail (printf "validation.imageTag=%q predates the check_seed op (added in v0.20.0): a release check builds a changed seed's candidate table with no rows and runs the seed's check, which confirms the table holds no row and checks each value of the seed's CSV against its column's type, and this runner knows no such op, so every release check of a changed seed would fail. Re-pin validation.imageTag to \"v0.20.0\" or later, or drop the override to track the chart's default." $tag) -}}
{{- end -}}
{{- else -}}
{{- $tag = "v0.20.0" -}}{{/* CONTINUO_VALIDATION_DEFAULT_TAG — must equal values.yaml's validation.imageTag default */}}
{{- end -}}
{{- include "continuo.pinnedImage" (dict "root" . "name" (printf "python-runtime-%s" $eng) "tag" $tag) -}}
{{- end -}}

{{/* Name of the warehouse Secret the chart builds for the bundled quickstart
     (validation.createWarehouseSecret=true): <release>-warehouse-validation,
     for the warehouse login credentials.postgres.warehouse, which no Job reads
     until worker.secretRoles maps it as a project's warehouse role. Any other
     engine, or an external Postgres, fails the render: the warehouse, its
     logins and their Secrets are then the company's. */}}
{{- define "continuo.validation.warehouseSecretName" -}}
{{- $v := .Values -}}
{{- $eng := $v.validation.engine | default "postgres" -}}
{{- if ne $eng "postgres" -}}
  {{- fail (printf "validation.createWarehouseSecret=true only works with validation.engine=postgres: the generated Secret carries POSTGRES_* keys, which the %q engine library does not read. Set validation.createWarehouseSecret=false and map each project's login Secret, with that engine's keys (e.g. trino reads TRINO_HOST/TRINO_CATALOG), in worker.secretRoles." $eng) -}}
{{- end -}}
{{- if not $v.postgresql.enabled -}}
  {{- fail "validation.createWarehouseSecret needs the bundled Postgres: set validation.createWarehouseSecret=false and map each project's warehouse login Secret in worker.secretRoles (deploy/WAREHOUSE-LOGINS.md)" -}}
{{- end -}}
{{- printf "%s-warehouse-validation" (include "continuo.fullname" .) -}}
{{- end -}}

{{- define "continuo.configMapName" -}}
{{- printf "%s-config" (include "continuo.fullname" .) | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "continuo.credentialsSecretName" -}}
{{- printf "%s-credentials" (include "continuo.fullname" .) | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "continuo.dbtCommandsConfigMapName" -}}
{{- printf "%s-dbt-commands" (include "continuo.fullname" .) | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "continuo.cancelConfigMapName" -}}
{{- printf "%s-cancel-config" (include "continuo.fullname" .) | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "continuo.projectReposConfigMapName" -}}
{{- printf "%s-project-repos" (include "continuo.fullname" .) | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "continuo.ciAuthConfigMapName" -}}
{{- printf "%s-ci-auth" (include "continuo.fullname" .) | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "continuo.agentRemediationFilesConfigMapName" -}}
{{- printf "%s-agent-remediation-files" (include "continuo.fullname" .) | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{/* agentRemediation.files, the install's remediation files as
     {<file name>: <content>}: an empty map when none is set, also for a
     release without an agentRemediation block (helm upgrade --reuse-values
     from an older chart) or with `files: null`. JSON object. */}}
{{- define "continuo.agentRemediation.files" -}}
{{- toJson (get (.Values.agentRemediation | default dict) "files" | default dict) -}}
{{- end -}}

{{/* The folder agent-remediation reads the install's remediation files from,
     for its components entry (the argument): the entry's
     AGENT_REMEDIATION_FILES_DIR, else agent-remediation's
     defaultFilesDir (lint.sh reads it from config.go and renders a mount
     there with no variable set), without a trailing slash, so that a
     mountPath compares to it once its own trailing slash is trimmed.
     Call: include "continuo.agentRemediation.filesDir" $svc */}}
{{/* "true" when an enabled agent-remediation reads the chart's project map,
     <fullname>-project-repos: one of its ConfigMap volumes has an empty
     configMap.name and is not the remediation-files volume mounted at the
     folder of the remediation files. This is the rule deployment.yaml uses to
     pick the chart ConfigMap an empty-named volume mounts. A volume that names
     a ConfigMap of the operator's own reads no chart map. */}}
{{- define "continuo.agentRemediation.readsChartProjectMap" -}}
{{- range $svc := .Values.components }}
{{- if and (eq $svc.name "agent-remediation") $svc.enabled }}
{{- $folder := include "continuo.agentRemediation.filesDir" $svc }}
{{- range $volume := $svc.volumes }}
{{- if and (hasKey $volume "configMap") (not (dig "configMap" "name" "" $volume)) }}
{{- $filesVolume := false }}
{{- if eq $volume.name "remediation-files" }}
{{- range $svc.volumeMounts }}{{ if and (eq .name $volume.name) (eq (toString .mountPath | trimSuffix "/") $folder) }}{{ $filesVolume = true }}{{ end }}{{ end }}
{{- end }}
{{- if not $filesVolume }}true{{ end }}
{{- end }}
{{- end }}
{{- end }}
{{- end }}
{{- end -}}

{{- define "continuo.agentRemediation.filesDir" -}}
{{- toString (get (.env | default dict) "AGENT_REMEDIATION_FILES_DIR") | default "/etc/continuo-remediation-files" | trimSuffix "/" -}}
{{- end -}}

{{/* Fails the render when agentRemediation.files is set and the
     agent-remediation components entry svc would not show the files to the
     component, naming the entry and what is wrong. The files reach the component
     only when the entry has a volume remediation-files that is a
     ConfigMap volume with an empty configMap.name, which mounts the chart's
     own ConfigMap and is the only form that puts the ConfigMap's digest
     (checksum/agent-remediation-files) on the pod template: with any name,
     the chart's own included, a changed file would not roll agent-remediation,
     which would keep serving the files it read at startup. It also needs a
     volumeMounts entry of that volume with no subPath at the folder
     agent-remediation reads ("continuo.agentRemediation.filesDir"). An
     operator's own components list, or an older chart's list that `helm upgrade
     --reuse-values` keeps, may miss any of these; without files set nothing is
     checked, so such a list still renders.
     Call: include "continuo.agentRemediation.assertFilesMount" (dict "root" $ "svc" $svc) */}}
{{- define "continuo.agentRemediation.assertFilesMount" -}}
{{- $root := .root -}}
{{- $svc := .svc -}}
{{- if (include "continuo.agentRemediation.files" $root | fromJson) -}}
{{- $volumeName := "remediation-files" -}}
{{- $set := "agentRemediation.files is set, but" -}}
{{- $volume := dict -}}
{{- $found := false -}}
{{- range $svc.volumes }}{{ if eq .name $volumeName }}{{ $volume = . }}{{ $found = true }}{{ end }}{{ end }}
{{- if not $found -}}
{{- fail (printf "%s components[%s] has no volume %s, so agent-remediation would never read the files; a release upgraded with --reuse-values keeps an older chart's components list, so upgrade once with your values file or --reset-then-reuse-values; with your own components list, add that volume, its volumeMounts entry and AGENT_REMEDIATION_FILES_DIR as the chart's values.yaml has them" $set $svc.name $volumeName) -}}
{{- end -}}
{{- if not (hasKey $volume "configMap") -}}
{{- fail (printf "%s components[%s].volumes[%s] is not a ConfigMap volume, so the files reach no pod; make it configMap: {name: \"\"}, which mounts the chart's ConfigMap of the files" $set $svc.name $volumeName) -}}
{{- end -}}
{{- $chartConfigMap := include "continuo.agentRemediationFilesConfigMapName" $root -}}
{{- $configMap := toString (get ($volume.configMap | default dict) "name") -}}
{{- if eq $configMap $chartConfigMap -}}
{{- fail (printf "%s components[%s].volumes[%s] names the chart's ConfigMap %s, and a named ConfigMap gets no digest on the pod template, so a changed file would not roll agent-remediation and it would keep serving the old files; leave its configMap.name empty, which mounts the same ConfigMap with its digest" $set $svc.name $volumeName $configMap) -}}
{{- end -}}
{{- if $configMap -}}
{{- fail (printf "%s components[%s].volumes[%s] names the ConfigMap %s, your own, so the files reach no pod; leave its configMap.name empty to mount the chart's ConfigMap of the files, or keep your files in %s and leave agentRemediation.files empty" $set $svc.name $volumeName $configMap $configMap) -}}
{{- end -}}
{{- $dir := include "continuo.agentRemediation.filesDir" $svc -}}
{{- $mounts := list -}}
{{- range $svc.volumeMounts }}{{ if eq .name $volumeName }}{{ $mounts = append $mounts . }}{{ end }}{{ end }}
{{- if not $mounts -}}
{{- fail (printf "%s components[%s] has no volumeMounts entry for the volume %s, so the files reach no container; mount it at %s, the folder AGENT_REMEDIATION_FILES_DIR names" $set $svc.name $volumeName $dir) -}}
{{- end -}}
{{- $mounted := false -}}
{{- $subPath := "" -}}
{{- $paths := list -}}
{{- range $mounts -}}
{{- $paths = append $paths (toString .mountPath) -}}
{{- if eq (toString .mountPath | trimSuffix "/") $dir -}}
{{- if or .subPath .subPathExpr -}}
{{- $subPath = toString (.subPath | default .subPathExpr) -}}
{{- else -}}
{{- $mounted = true -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- if not $mounted -}}
{{- if $subPath -}}
{{- fail (printf "%s components[%s] mounts the volume %s at %s with subPath %s, which mounts one entry of the ConfigMap rather than the folder of files; remove the subPath" $set $svc.name $volumeName $dir $subPath) -}}
{{- end -}}
{{- fail (printf "%s components[%s] mounts the volume %s at %s, and AGENT_REMEDIATION_FILES_DIR is %s, so agent-remediation would never read the files; mount the volume at the folder AGENT_REMEDIATION_FILES_DIR names, or set the variable to the mount's path" $set $svc.name $volumeName (join ", " $paths) $dir) -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{/* Fails the render on a remediation file agent-remediation would refuse at
     startup, naming the file. It reads each file line by line, as the YAML
     loader does:
     - The file is split into fragments at every line that starts with the
       marker `---` followed by a blank, a carriage return or the end of the
       line; the marker and that one character are dropped, so a comment or a
       document written on the marker's line stays at the start of the next
       fragment.
     - A fragment's content ends at its first `...` end marker line (`...`
       followed by a blank, a carriage return or the end of the line) or its
       first directive line (one that starts with %). What follows, up to the
       next marker, may hold only blank lines, comments, end markers and
       directives, or the render fails quoting the line. A % line is text, not
       a directive, when the content before it does not parse on its own: it
       continues a quoted string. Directive lines belong to the document the
       next marker starts, so a directive with no marker after it fails the
       render, and the directives are read with that document: fromYaml then
       refuses what the loader refuses, a version other than %YAML 1.1, a
       second %YAML, a repeated %TAG handle or an unknown directive.
     - The content of the first fragment is a document only when it holds more
       than blank lines and comments, so a file may start with comments,
       directives or a marker, and a file of comments alone holds no
       document; an end marker before any document fails the render. The
       content of every later fragment is a document, and one that holds only
       blank lines and comments (a trailing marker, two markers in a row, a
       marker that a directive follows) is an empty document, which the loader
       refuses, so the render fails naming its number.
     Every other document must parse as a YAML mapping whose kind is flow,
     type or fixture and whose version is a number in $supportedVersions, the
     versions agent-remediation loads (pkg/deploycheck pins them to its
     flow.SupportedVersion). fromYaml reads a number as float64 and a
     quoted "1" as a string, so the version is compared as a number only when
     it is one. fromYaml also keeps the last of two keys of one mapping, which
     the loader refuses, so the lines of each document that start with kind or
     version and a colon, the top-level keys written in block style, are
     counted, and two fail the render naming the document; a duplicate key
     below the top level or written in flow style ({kind: a, kind: b}) is not
     seen here, and a line of a quoted string that starts with `kind: ` at the
     start of the line counts. The rest of each file is checked by
     agent-remediation at startup and by `remediation-check files`. The
     loader's reading of each of these shapes is pinned by
     TestLoad_EmptyDocuments, TestLoad_Directives and
     TestLoad_RefusesADuplicateKey in agent-remediation/adapters/remediationfile;
     lint.sh renders the same shapes, and TestLoad_AgreesWithTheChartsFixtures
     loads its fixture files.
     Call: include "continuo.agentRemediation.assertRemediationFiles" $ */}}
{{- define "continuo.agentRemediation.assertRemediationFiles" -}}
{{- $supportedVersions := list 1 -}}
{{- $supported := join ", " $supportedVersions -}}
{{- range $name, $content := (include "continuo.agentRemediation.files" . | fromJson) -}}
{{- $file := printf "agentRemediation.files[%s]" $name -}}
{{- $fragments := regexSplit "(?m)^---(?:[ \t\r]|$)" (toString $content) -1 -}}
{{- $docs := list -}}
{{- $carry := "" -}}
{{- range $i, $fragment := $fragments -}}
{{- $body := list -}}
{{- $suffix := list -}}
{{- range $line := splitList "\n" $fragment -}}
{{- if $suffix -}}
{{- $suffix = append $suffix $line -}}
{{- else if regexMatch "^\\.\\.\\.(?:[ \t\r]|$)" $line -}}
{{- $suffix = list $line -}}
{{- else if hasPrefix "%" $line -}}
{{- $before := join "\n" $body -}}
{{- $directive := not (trim (regexReplaceAll "(?m)^[ \t]*#.*$" $before "")) -}}
{{- if not $directive -}}
{{- $parsed := fromYaml $before -}}
{{- $directive = not (and (hasKey $parsed "Error") (eq (len $parsed) 1)) -}}
{{- end -}}
{{- if $directive -}}
{{- $suffix = list $line -}}
{{- else -}}
{{- $body = append $body $line -}}
{{- end -}}
{{- else -}}
{{- $body = append $body $line -}}
{{- end -}}
{{- end -}}
{{- $bodyText := join "\n" $body -}}
{{- $blank := not (trim (regexReplaceAll "(?m)^[ \t]*#.*$" $bodyText "")) -}}
{{- $directives := list -}}
{{- range $line := $suffix -}}
{{- if not (regexMatch "^(?:[ \t\r]*(?:#.*)?|%.*|\\.\\.\\.(?:[ \t\r]+(?:#.*)?)?)$" $line) -}}
{{- fail (printf "%s: %q: only blank lines, comments and directives may follow a ... end marker or a %% directive before the next --- marker, and agent-remediation refuses anything else there; start each document with a --- marker" $file $line) -}}
{{- end -}}
{{- if or $directives (hasPrefix "%" $line) -}}
{{- $directives = append $directives $line -}}
{{- end -}}
{{- end -}}
{{- if and (eq $i 0) $blank $suffix -}}
{{- if not (hasPrefix "%" (first $suffix)) -}}
{{- fail (printf "%s: a ... end marker comes before any document, and agent-remediation refuses that; remove it" $file) -}}
{{- end -}}
{{- end -}}
{{- if and $directives (eq (add1 $i) (len $fragments)) -}}
{{- fail (printf "%s: the directive %s has no --- marker after it, and agent-remediation refuses that; start the document it is for with a --- marker, or remove the directive" $file (trim (first $directives))) -}}
{{- end -}}
{{- if not (and $blank (eq $i 0)) -}}
{{- $text := $bodyText -}}
{{- if $carry -}}
{{- $text = printf "%s\n---\n%s" $carry $bodyText -}}
{{- end -}}
{{- $docs = append $docs (dict "text" $text "body" $bodyText "empty" $blank) -}}
{{- end -}}
{{- $carry = join "\n" $directives -}}
{{- end -}}
{{- range $i, $d := $docs -}}
{{- if $d.empty -}}
{{- fail (printf "%s document %d is empty: no content follows its --- marker before the next marker or the end of the file, and agent-remediation refuses an empty document; remove the marker" $file (add1 $i)) -}}
{{- end -}}
{{- $text := $d.text -}}
{{- $where := $file -}}
{{- if gt (len $docs) 1 -}}
{{- $where = printf "%s document %d" $where (add1 $i) -}}
{{- end -}}
{{- $doc := fromYaml $text -}}
{{- if and (hasKey $doc "Error") (eq (len $doc) 1) -}}
{{- fail (printf "%s: does not parse as a YAML mapping: %s" $where $doc.Error) -}}
{{- end -}}
{{- range $key := list "kind" "version" -}}
{{- $count := len (regexFindAll (printf "(?m)^%s[ \t]*:(?:[ \t\r]|$)" $key) $d.body -1) -}}
{{- if gt $count 1 -}}
{{- fail (printf "%s document %d: %s is defined %d times, and agent-remediation refuses a key that one mapping defines twice; keep one" $file (add1 $i) $key $count) -}}
{{- end -}}
{{- end -}}
{{- if not (hasKey $doc "kind") -}}
{{- fail (printf "%s: has no kind (flow, type or fixture)" $where) -}}
{{- end -}}
{{- if not (has (toString $doc.kind) (list "flow" "type" "fixture")) -}}
{{- fail (printf "%s: kind %s is not flow, type or fixture" $where (toJson $doc.kind)) -}}
{{- end -}}
{{- if not (hasKey $doc "version") -}}
{{- fail (printf "%s: has no version (supported: %s)" $where $supported) -}}
{{- end -}}
{{- $version := $doc.version -}}
{{- if not (or (kindIs "float64" $version) (kindIs "int" $version) (kindIs "int64" $version)) -}}
{{- fail (printf "%s: version %s is not a number (supported: %s)" $where (toJson $version) $supported) -}}
{{- end -}}
{{- $known := false -}}
{{- range $supportedVersions -}}
{{- if eq (toString .) (toString $version) -}}{{- $known = true -}}{{- end -}}
{{- end -}}
{{- if not $known -}}
{{- fail (printf "%s: version %s is not supported (supported: %s)" $where (toString $version) $supported) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{- /* The CI-auth file the ui reads; also hashed into the ui pod template.
       ciAuth and each of its keys are optional in the schema, so a release
       upgraded with `helm upgrade --reuse-values` from a chart without ciAuth
       (or a `ciAuth: null` override) still renders: issuer defaults to GitHub
       Actions, audience to the origin of auth.publicUrl, bindings to none,
       which the ui treats as no CI access. */ -}}
{{- define "continuo.ciAuth.json" -}}
{{- $ci := .Values.ciAuth | default dict -}}
{{- $audience := $ci.audience -}}
{{- if not $audience -}}
{{-   $u := urlParse .Values.auth.publicUrl -}}
{{-   $audience = printf "%s://%s" $u.scheme $u.host -}}
{{- end -}}
{{- $issuer := default "https://token.actions.githubusercontent.com" $ci.issuer | trimSuffix "/" -}}
{{- dict "issuer" $issuer "audience" $audience "bindings" (default (dict) $ci.bindings) | toJson -}}
{{- end -}}

{{/* Job/Secret name carrying a fixed discriminator (what the object IS, e.g.
     "-db-init-migrate") and, optionally, a "-r<N>" revision suffix. Builds
     the FULL suffix (discriminator, or discriminator+revision) FIRST and
     truncates the base fullname to (63 - len(fullSuffix)) before
     concatenating — reserving room for BOTH parts, not just the revision.
     A plain `printf base+discriminator | trunc 63` (or truncating the
     revision alone against an already-discriminated base) can drop the
     discriminator for a long release name, letting two differently-named
     Jobs (e.g. db-init-migrate and minio-bucket-init) collide on the same
     truncated name. trimSuffix "-" on the truncated base avoids a stray "--".
     Call: include "continuo.jobName" (dict "root" $ "discriminator" "-db-init-migrate" "revisioned" true) */}}
{{- define "continuo.jobName" -}}
{{- $suffix := .discriminator -}}
{{- if .revisioned -}}
{{- $suffix = printf "%s-r%d" .discriminator (int .root.Release.Revision) -}}
{{- end -}}
{{- $base := include "continuo.fullname" .root | trunc (int (sub 63 (len $suffix))) | trimSuffix "-" -}}
{{- printf "%s%s" $base $suffix -}}
{{- end -}}

{{/* Migration Job name: revision-suffixed when the bundled Postgres makes it a
     regular resource (hooks would deadlock); stable when it is a hook (BYO). */}}
{{- define "continuo.migrateJobName" -}}
{{- include "continuo.jobName" (dict "root" . "discriminator" "-db-init-migrate" "revisioned" .Values.postgresql.enabled) -}}
{{- end -}}

{{/* Hook Secret carrying the migrate Job's inline postgres password (see
     templates/db-init-migrate-hook-secret.yaml); always stable-named, since
     it is deleted (hook-succeeded) rather than accumulated across revisions
     like the revision-suffixed bundled-Postgres migrate Job is. */}}
{{- define "continuo.migrateHookSecretName" -}}
{{- include "continuo.jobName" (dict "root" . "discriminator" "-db-init-migrate-creds" "revisioned" false) -}}
{{- end -}}

{{/* streams-init Job name: revision-suffixed when the bundled Redis makes it a
     regular resource (a hook would run before Redis exists); stable when it is
     a hook (BYO). */}}
{{- define "continuo.streamsInitJobName" -}}
{{- include "continuo.jobName" (dict "root" . "discriminator" "-streams-init" "revisioned" .Values.redis.enabled) -}}
{{- end -}}

{{/* Hook Secret carrying the streams-init hook's inline Redis password (see
     templates/streams-init-job.yaml); stable-named, since it is deleted
     (hook-succeeded) rather than accumulated across revisions. */}}
{{- define "continuo.streamsInitHookSecretName" -}}
{{- include "continuo.jobName" (dict "root" . "discriminator" "-streams-init-creds" "revisioned" false) -}}
{{- end -}}

{{/* ------- datastore names & endpoints ------- */}}

{{- define "continuo.postgresql.fullname" -}}
{{- printf "%s-postgresql" (include "continuo.fullname" .) | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- define "continuo.redis.fullname" -}}
{{- printf "%s-redis" (include "continuo.fullname" .) | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- define "continuo.neo4j.fullname" -}}
{{- printf "%s-neo4j" (include "continuo.fullname" .) | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- define "continuo.minio.fullname" -}}
{{- printf "%s-minio" (include "continuo.fullname" .) | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- define "continuo.dex.fullname" -}}
{{- printf "%s-dex" (include "continuo.fullname" .) | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "continuo.postgresql.host" -}}
{{- if .Values.postgresql.enabled -}}
{{- include "continuo.postgresql.fullname" . -}}
{{- else -}}
{{- required "externalDatabase.host is required when postgresql.enabled=false" .Values.externalDatabase.host -}}
{{- end -}}
{{- end -}}

{{- define "continuo.postgresql.port" -}}
{{- if .Values.postgresql.enabled -}}5432{{- else -}}{{ .Values.externalDatabase.port }}{{- end -}}
{{- end -}}

{{- define "continuo.postgresql.username" -}}
{{- if .Values.postgresql.enabled -}}{{ .Values.postgresql.auth.username }}{{- else -}}{{ .Values.externalDatabase.username }}{{- end -}}
{{- end -}}

{{- define "continuo.db.sslMode" -}}
{{- if .Values.postgresql.enabled -}}disable{{- else -}}{{ .Values.externalDatabase.sslMode }}{{- end -}}
{{- end -}}

{{/*
Install-wide Postgres pool limits for the Go components. 0, and an absent
database block (an upgrade with --reuse-values), leave every component on its own
default, so the ConfigMap omits the key. Rendering fails when the idle limit
exceeds the open limit, and when an idle limit is set without an open limit: the
chart cannot know each component's own default open limit, and an idle limit
above it would stop that component from starting.
*/}}
{{- define "continuo.db.pool" -}}
{{- $db := .Values.database | default dict -}}
{{- $pool := $db.pool | default dict -}}
{{- $open := $pool.maxOpenConns | default 0 | int -}}
{{- $idle := $pool.maxIdleConns | default 0 | int -}}
{{- if and (gt $open 0) (gt $idle $open) -}}
{{- fail (printf "database.pool.maxIdleConns (%d) must not exceed database.pool.maxOpenConns (%d)" $idle $open) -}}
{{- end -}}
{{- if and (gt $idle 0) (eq $open 0) -}}
{{- fail (printf "database.pool.maxIdleConns (%d) is set without database.pool.maxOpenConns: set database.pool.maxOpenConns together with maxIdleConns" $idle) -}}
{{- end -}}
{{- dict "open" $open "idle" $idle | toJson -}}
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

{{/* llm.baseUrl without a trailing slash, or "" for the provider's public
address. The agents add /v1/... to it, so a root whose path ends in /v1 would
request /v1/v1/..., and openai-compatible has no public address. The render
fails on either, on anything but an http(s) URL with a host, which the agents
refuse to start on, and on a user:password@, ?query or #fragment, which would
send requests to the wrong place or expose a credential in the Deployment.
Tolerates a release whose values hold no llm block or no llm.baseUrl. */}}
{{- define "continuo.llm.baseUrl" -}}
{{- $llm := .Values.llm | default dict -}}
{{- $provider := $llm.provider | default "anthropic" -}}
{{- $raw := $llm.baseUrl | default "" | toString | trim -}}
{{- if and (not $raw) (eq $provider "openai-compatible") -}}
{{- fail "llm.provider=openai-compatible needs llm.baseUrl: the server root of the OpenAI-compatible server, without /v1, e.g. https://api.mistral.ai, https://openrouter.ai/api or http://vllm.ai.svc:8000" -}}
{{- end -}}
{{- if $raw -}}
{{- $root := regexReplaceAll "/+$" $raw "" -}}
{{- $u := urlParse $root -}}
{{- if not (and (has $u.scheme (list "http" "https")) $u.host) -}}
{{- fail (printf "llm.baseUrl=%q must be an http or https URL with a host, e.g. http://vllm.ai.svc:8000" $raw) -}}
{{- end -}}
{{- if or $u.userinfo $u.query $u.fragment (regexMatch "[?#]" $raw) -}}
{{- fail (printf "llm.baseUrl=%q must be a bare server root: no user:password@, ?query or #fragment (put the key in llm.apiKey)" $raw) -}}
{{- end -}}
{{- if regexMatch "/v1$" $u.path -}}
{{- fail (printf "llm.baseUrl=%q ends in /v1: give the server root without it (e.g. %s://%s), because the agents add /v1/... themselves" $raw $u.scheme $u.host) -}}
{{- end -}}
{{- $root -}}
{{- end -}}
{{- end -}}

{{/* Environment the chart sets on agent-chat and agent-remediation from values.
It is injected by deployment.yaml rather than carried by the `components` entries,
so an overridden or reused `components` list cannot drop it: LLM_BASE_URL from
llm.baseUrl and, while egress-proxy renders ("continuo.egress.proxyEnabled"),
HTTP_PROXY and HTTPS_PROXY naming it and the NO_PROXY of
"continuo.egress.noProxy", which send the agents' outbound HTTP and gRPC calls
through it. With egress.enabled=false, or with an allowlist that holds nothing
(no proxy renders), the agents get no proxy variable. Emits YAML list items with
no indentation; empty when nothing is set. */}}
{{- define "continuo.agent.env" -}}
{{- $baseUrl := include "continuo.llm.baseUrl" . -}}
{{- if $baseUrl }}
- name: LLM_BASE_URL
  value: {{ $baseUrl | quote }}
{{- end }}
{{- if eq (include "continuo.egress.proxyEnabled" .) "true" }}
- name: HTTP_PROXY
  value: {{ include "continuo.egress.proxyUrl" . | quote }}
- name: HTTPS_PROXY
  value: {{ include "continuo.egress.proxyUrl" . | quote }}
- name: NO_PROXY
  value: {{ include "continuo.egress.noProxy" . | quote }}
{{- end }}
{{- end -}}

{{/* Fails the render when an agent's `components[].env` or `components[].secretEnv`
names a variable the chart manages for it, which would render a second entry for
the same variable or route the agent around the chart's settings: LLM_BASE_URL
always; while egress.enabled is true the proxy variables HTTP_PROXY,
HTTPS_PROXY and NO_PROXY in upper or lower case, and S3_ENDPOINT_URL, which
would replace the shared ConfigMap's value that the egress-proxy allowlist and
NO_PROXY are built from. While egress.enabled is true a GITHUB_BASE_URL in
secretEnv fails it too: the allowlist is built from the `env` value
("continuo.egress.githubBaseUrl") and cannot read a Secret. So does an
LLM_PROVIDER in secretEnv, or in env with any value but the placeholder
__LLM_PROVIDER__ (which deployment.yaml replaces with llm.provider): the
allowlist admits the provider of llm.provider, so another one would be refused.
Call: include "continuo.agent.assertEnv" (dict "root" $ "svc" $svc) */}}
{{- define "continuo.agent.assertEnv" -}}
{{- $svc := .svc -}}
{{- $reserved := dict "LLM_BASE_URL" "the chart sets it from llm.baseUrl; set llm.baseUrl instead" -}}
{{- $secretReserved := dict -}}
{{- if eq (include "continuo.egress.enabled" .root) "true" -}}
{{- range (list "HTTP_PROXY" "HTTPS_PROXY" "NO_PROXY" "http_proxy" "https_proxy" "no_proxy") -}}
{{- $_ := set $reserved . "while egress.enabled is true the chart manages the agents' proxy variables and their outbound traffic goes through egress-proxy; remove it, or set egress.enabled=false to manage their proxy yourself" -}}
{{- end -}}
{{- $_ := set $reserved "S3_ENDPOINT_URL" "while egress.enabled is true the chart sets it for every component from s3.endpointUrl (or the bundled MinIO), and egress-proxy's allowlist is built from that value; set s3.endpointUrl instead" -}}
{{- $_ := set $secretReserved "GITHUB_BASE_URL" "the egress-proxy allowlist is built from components[name=agent-remediation].env.GITHUB_BASE_URL and cannot read a Secret; set it in env instead, or set egress.enabled=false" -}}
{{- $_ := set $secretReserved "LLM_PROVIDER" "while egress.enabled is true the egress-proxy allowlist admits the provider of llm.provider; set llm.provider instead" -}}
{{- $env := $svc.env | default dict -}}
{{- $llmProvider := get $env "LLM_PROVIDER" | toString -}}
{{- if and (hasKey $env "LLM_PROVIDER") (ne $llmProvider "__LLM_PROVIDER__") -}}
{{- fail (printf "components[name=%s].env sets LLM_PROVIDER=%q: while egress.enabled is true the egress-proxy allowlist admits the provider of llm.provider; set llm.provider instead, and leave LLM_PROVIDER at __LLM_PROVIDER__" $svc.name $llmProvider) -}}
{{- end -}}
{{- end -}}
{{- range $key, $_ := ($svc.env | default dict) -}}
{{- if hasKey $reserved $key -}}
{{- fail (printf "components[name=%s].env sets %s: %s" $svc.name $key (get $reserved $key)) -}}
{{- end -}}
{{- end -}}
{{- range $secret := ($svc.secretEnv | default (list)) -}}
{{- $name := $secret.name | toString -}}
{{- $why := get $reserved $name | default (get $secretReserved $name) -}}
{{- if $why -}}
{{- fail (printf "components[name=%s].secretEnv sets %s: %s" $svc.name $name $why) -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{/* Fails the render when a component's `components[].env` or
`components[].secretEnv` names one of the variables in $reserved below, which
the chart sets for every component on the shared ConfigMap: an entry's own
variable would win over the ConfigMap's, so that component would run with
another setting than the rest of the install. REDIS_ACL_MODE comes from
credentials.redis.mode. It also fails the render on a VALIDATION_IMAGE in
secretEnv, or in env with any value but the placeholder __VALIDATION_IMAGE__
(which deployment.yaml replaces with "continuo.validation.image"): the image
comes from validation.engine and validation.imageTag, whose gate refuses a
runner that cannot run what continuo sends it, so any other value would run a
runner the gate never saw.
Call: include "continuo.component.assertEnv" (dict "root" $ "svc" $svc) */}}
{{- define "continuo.component.assertEnv" -}}
{{- $svc := .svc -}}
{{- $validationImage := "the chart sets it from validation.engine and validation.imageTag, whose gate refuses a runner older than v0.15.0; set those instead, and leave VALIDATION_IMAGE at __VALIDATION_IMAGE__" -}}
{{- $reserved := dict "REDIS_ACL_MODE" "the chart sets it from credentials.redis.mode; set credentials.redis.mode instead, and remove the variable from the entry" -}}
{{- $env := $svc.env | default dict -}}
{{- range $key, $_ := $env -}}
{{- if hasKey $reserved $key -}}
{{- fail (printf "components[name=%s].env sets %s: %s" $svc.name $key (get $reserved $key)) -}}
{{- end -}}
{{- end -}}
{{- $image := get $env "VALIDATION_IMAGE" | toString -}}
{{- if and (hasKey $env "VALIDATION_IMAGE") (ne $image "__VALIDATION_IMAGE__") -}}
{{- fail (printf "components[name=%s].env sets VALIDATION_IMAGE=%q: %s" $svc.name $image $validationImage) -}}
{{- end -}}
{{- range $secret := ($svc.secretEnv | default (list)) -}}
{{- $name := $secret.name | toString -}}
{{- if hasKey $reserved $name -}}
{{- fail (printf "components[name=%s].secretEnv sets %s: %s" $svc.name $name (get $reserved $name)) -}}
{{- end -}}
{{- if eq $name "VALIDATION_IMAGE" -}}
{{- fail (printf "components[name=%s].secretEnv sets VALIDATION_IMAGE: %s" $svc.name $validationImage) -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{/* "true" unless egress.enabled is false. A values file without an egress
block (for example after helm upgrade --reuse-values) runs the proxy with its
defaults. */}}
{{- define "continuo.egress.enabled" -}}
{{- $e := .Values.egress | default dict -}}
{{- if and (hasKey $e "enabled") (kindIs "bool" $e.enabled) (not $e.enabled) -}}false{{- else -}}true{{- end -}}
{{- end -}}

{{/* The name of the ConfigMap that holds the egress-proxy allowlist. */}}
{{- define "continuo.egressProxy.configMapName" -}}
{{- printf "%s-egress-proxy" (include "continuo.fullname" .) | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{/* "true" when the argument, a host name without a port, is an IP address
literal: dotted IPv4, or IPv6 with or without brackets. Otherwise empty.
Call: include "continuo.egress.isIP" $host */}}
{{- define "continuo.egress.isIP" -}}
{{- $h := . | toString -}}
{{- if or (contains ":" $h) (hasPrefix "[" $h) (regexMatch "^[0-9]+(\\.[0-9]+){3}$" $h) -}}true{{- end -}}
{{- end -}}

{{/* "true" when the last label of the argument, a host name without a port, is
all digits or "0x" followed by hex digits. Resolvers read such a name as part of
a numeric IPv4 address (127.1, 2130706433, 0x7f.1), so it is no host name.
Otherwise empty. Call: include "continuo.egress.numericHost" $host */}}
{{- define "continuo.egress.numericHost" -}}
{{- $last := . | toString | lower | trimSuffix "." | splitList "." | last -}}
{{- if or (regexMatch "^[0-9]+$" $last) (regexMatch "^0x[0-9a-f]*$" $last) -}}true{{- end -}}
{{- end -}}

{{/* The GITHUB_BASE_URL of the agent-remediation entry in `components`, or the
public GitHub API when there is none. It reads the entry's `env` only: while
egress is on, a GITHUB_BASE_URL in `secretEnv` fails the render
("continuo.agent.assertEnv"). */}}
{{- define "continuo.egress.githubBaseUrl" -}}
{{- $url := "https://api.github.com" -}}
{{- range .Values.components -}}
{{- if and (eq .name "agent-remediation") .env .env.GITHUB_BASE_URL -}}
{{- $url = .env.GITHUB_BASE_URL | toString -}}
{{- end -}}
{{- end -}}
{{- $url -}}
{{- end -}}

{{/* Why a host name is no entry the proxy takes, or empty when it is one. The
argument is a dict with "host" (lower- or mixed-case, one trailing dot already
removed, no port) and "wildcard" (whether a "*" first label is allowed). The
reason reads as the rest of a sentence that starts with the entry. It never
fails the render: callers fail with the reason (egress.allowedDomains,
egress.privateDomains, and the URLs of "continuo.egress.assertUrlHost") or leave
out a codeload host derived from a GitHub Enterprise name. The rules are the proxy's: at
most 253 characters in labels of 1-63 letters, digits and inner hyphens; a "*"
first label needs at least two labels after it; no IP address and no name whose
last label is all digits or "0x" and hex digits (127.1, 2130706433).
Call: include "continuo.egress.hostProblem" (dict "host" $h "wildcard" true) */}}
{{- define "continuo.egress.hostProblem" -}}
{{- $host := .host | toString -}}
{{- $reason := "" -}}
{{- if not $host -}}
{{- $reason = "has no host" -}}
{{- else if gt (len $host) 253 -}}
{{- $reason = "is a host name longer than 253 characters" -}}
{{- else if or (include "continuo.egress.isIP" $host) (include "continuo.egress.numericHost" $host) -}}
{{- $reason = "is an IP address or reads as one (its last label is all digits or 0x and hex digits); entries name hosts" -}}
{{- else if eq $host "*" -}}
{{- $reason = "is a bare wildcard, which would admit every host" -}}
{{- else if and (contains "*" $host) (not .wildcard) -}}
{{- $reason = "holds a wildcard, which a host name here cannot" -}}
{{- else if and (contains "*" $host) (not (hasPrefix "*." $host)) -}}
{{- $reason = "uses \"*\" other than as the whole first label" -}}
{{- else -}}
{{- $names := trimPrefix "*." $host -}}
{{- if and (hasPrefix "*." $host) (lt (len (splitList "." $names)) 2) -}}
{{- $reason = "is a wildcard with fewer than two labels after it, which would admit a whole top-level domain" -}}
{{- else -}}
{{- range $label := splitList "." $names -}}
{{- if and (not $reason) (not (regexMatch "^[A-Za-z0-9]([A-Za-z0-9-]{0,61}[A-Za-z0-9])?$" $label)) -}}
{{- $reason = printf "holds the label %q, which is not 1-63 letters, digits and inner hyphens" $label -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- $reason -}}
{{- end -}}

{{/* One allowlist entry, as JSON, from a URL: the host lower-cased and without
its port or one trailing dot (an IPv6 address keeps its brackets); the URL's
port, read in base 10 as written (443 for https and 80 for http when it names
none or an empty one); allowPrivate; "portOk", whether the port is in 1-65535;
and "usable", false for an entry the proxy would refuse: a host that is an IP
address or no host name by the rules of "continuo.egress.hostProblem" (an
underscore, a missing host as in a URL without a scheme, a wildcard), or a port
outside 1-65535. The URL itself is not checked here: "continuo.egress.assertUrlHost"
and "continuo.egress.directDestinations" fail the render on what is not usable.
Call: include "continuo.egress.urlEntry" (dict "url" $u "allowPrivate" true) | fromJson */}}
{{- define "continuo.egress.urlEntry" -}}
{{- $u := urlParse (.url | toString) -}}
{{- $host := $u.host -}}
{{- $port := ternary 443 80 (eq $u.scheme "https") -}}
{{- if regexMatch ":[0-9]+$" $host -}}
{{- $port = regexFind "[0-9]+$" $host | atoi -}}
{{- $host = regexReplaceAll ":[0-9]+$" $host "" -}}
{{- else -}}
{{- $host = trimSuffix ":" $host -}}
{{- end -}}
{{- $host = lower $host | trimSuffix "." -}}
{{- $portOk := and (ge $port 1) (le $port 65535) -}}
{{- $usable := and $portOk (not (include "continuo.egress.hostProblem" (dict "host" $host "wildcard" false))) -}}
{{- dict "host" $host "port" $port "allowPrivate" .allowPrivate "portOk" $portOk "usable" $usable | toJson -}}
{{- end -}}

{{/* The URLs the agents call whose address comes from values, as a JSON list of
{key, url}: llm.baseUrl when set, the GITHUB_BASE_URL of agent-remediation's
`components` entry (the public GitHub API when it has none), and s3.endpointUrl
when minio.enabled=false. "key" names the setting in error messages. The
allowlist admits the host of each one that is a host name; each one whose host
is an IP address is a direct destination. */}}
{{- define "continuo.egress.urlSources" -}}
{{- $out := list -}}
{{- with include "continuo.llm.baseUrl" . }}{{ $out = append $out (dict "key" "llm.baseUrl" "url" .) }}{{ end -}}
{{- $out = append $out (dict "key" "components[name=agent-remediation].env.GITHUB_BASE_URL" "url" (include "continuo.egress.githubBaseUrl" .)) -}}
{{- if not .Values.minio.enabled }}{{ $out = append $out (dict "key" "s3.endpointUrl" "url" (include "continuo.s3.endpointUrl" .)) }}{{ end -}}
{{- $out | toJson -}}
{{- end -}}

{{/* Fails the render when a URL the agents call, one of
"continuo.egress.urlSources", names a host egress-proxy cannot admit and that is
no IP address (an underscore, a wildcard, a name that reads as a number, no
host at all), or a port outside 1-65535: the agent would be sent to a proxy that
refuses every call. The message names the setting, the value and the fix. A host
that is an IP address passes here: the agents reach it directly, and
"continuo.egress.directDestinations" checks it and its port.
Call: include "continuo.egress.assertUrlHost" (dict "key" $key "url" $url "entry" $urlEntry) */}}
{{- define "continuo.egress.assertUrlHost" -}}
{{- $e := .entry -}}
{{- $shown := printf "%s=%q" .key (.url | toString) -}}
{{- if and (not $e.usable) (not (include "continuo.egress.isIP" $e.host)) -}}
{{- $problem := include "continuo.egress.hostProblem" (dict "host" $e.host "wildcard" false) -}}
{{- if not $e.host -}}
{{- fail (printf "%s has no host. Give an http or https URL with a host name or an IP address, e.g. https://host.example.com" $shown) -}}
{{- else if include "continuo.egress.numericHost" $e.host -}}
{{- fail (printf "%s names the host %q, which reads as an IP address written in another form than four decimal octets (its last label is all digits or 0x and hex digits), which egress-proxy cannot admit. Write the IPv4 address as four decimal octets, e.g. 10.0.0.7, which the agents then reach directly, or use a host name" $shown $e.host) -}}
{{- else if $problem -}}
{{- fail (printf "%s names a host egress-proxy cannot admit: %q %s. Use a DNS host name of letters, digits and inner hyphens (no underscore), or an IP address, which the agents then reach directly" $shown $e.host $problem) -}}
{{- else -}}
{{- fail (printf "%s has a port outside 1-65535" $shown) -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{/* One allowlist entry, as JSON, from an egress.allowedDomains or
egress.privateDomains entry: "host" or "host:port" (port 443 when omitted). The
entry is checked as written, and the render fails naming the key and the entry
unless it is a string holding a DNS name (by the rules of
"continuo.egress.hostProblem", with a trailing dot allowed) and an optional
port, with no scheme, path, query, fragment, user:password@ or whitespace. The
port is a whole number from 1 to 65535 without a leading zero: ":0443" is
refused rather than read in a base the writer did not mean. Case is folded after the
check.
Call: include "continuo.egress.domainEntry" (dict "value" . "key" "allowedDomains" "allowPrivate" false) */}}
{{- define "continuo.egress.domainEntry" -}}
{{- $key := printf "egress.%s" .key -}}
{{- $shown := toJson .value -}}
{{- $hint := "Write a host name, optionally with a port: api.example.com, api.example.com:8443 or *.example.com." -}}
{{- if not (kindIs "string" .value) -}}
{{- fail (printf "%s entry %s is not a string. %s" $key $shown $hint) -}}
{{- end -}}
{{- $raw := .value -}}
{{- if not $raw -}}
{{- fail (printf "%s entry %s is empty. %s" $key $shown $hint) -}}
{{- end -}}
{{- if regexMatch "\\s" $raw -}}
{{- fail (printf "%s entry %s holds whitespace. %s" $key $shown $hint) -}}
{{- end -}}
{{- if regexMatch "[/?#@\\\\]" $raw -}}
{{- fail (printf "%s entry %s holds a scheme, path, query, fragment or user:password@, which an entry names none of. %s" $key $shown $hint) -}}
{{- end -}}
{{- if or (hasPrefix "[" $raw) (gt (len (splitList ":" $raw)) 2) -}}
{{- fail (printf "%s entry %s has more than one colon or is an IPv6 address; entries name hosts, not IP addresses. An IP address, which egress-proxy never admits, belongs in egress.directDestinations ({cidr, ports}). %s" $key $shown $hint) -}}
{{- end -}}
{{- $parts := splitList ":" $raw -}}
{{- $host := first $parts -}}
{{- $port := 443 -}}
{{- if eq (len $parts) 2 -}}
{{- $p := last $parts -}}
{{- if not (regexMatch "^[0-9]{1,5}$" $p) -}}
{{- fail (printf "%s entry %s has a port that is not a whole number from 1 to 65535. %s" $key $shown $hint) -}}
{{- end -}}
{{- if and (gt (len $p) 1) (hasPrefix "0" $p) -}}
{{- fail (printf "%s entry %s has a port with a leading zero, which other tools read as octal; write the port without one. %s" $key $shown $hint) -}}
{{- end -}}
{{- $port = atoi $p -}}
{{- if or (lt $port 1) (gt $port 65535) -}}
{{- fail (printf "%s entry %s has a port outside 1-65535. %s" $key $shown $hint) -}}
{{- end -}}
{{- end -}}
{{- $host = $host | trimSuffix "." -}}
{{- $problem := include "continuo.egress.hostProblem" (dict "host" $host "wildcard" true) -}}
{{- if or (include "continuo.egress.isIP" $host) (include "continuo.egress.numericHost" $host) -}}
{{- fail (printf "%s entry %s %s. An IP address, which egress-proxy never admits, belongs in egress.directDestinations ({cidr, ports}). %s" $key $shown $problem $hint) -}}
{{- else if $problem -}}
{{- fail (printf "%s entry %s %s. %s" $key $shown $problem $hint) -}}
{{- end -}}
{{- dict "host" (lower $host) "port" $port "allowPrivate" .allowPrivate | toJson -}}
{{- end -}}

{{/* The egress-proxy allowlist, a JSON list of {host, port, allowPrivate}
ordered by host and then port (the order of the key "<host>:<port, zero-padded
to five digits>"), so that equal settings render equal lists. It holds what the
agents call: the LLM (llm.baseUrl, else the provider's public API), the
GITHUB_BASE_URL of agent-remediation's `components` entry with the codeload host
archive downloads redirect to, s3.endpointUrl when the bundled MinIO is off, and
the entries of egress.allowedDomains and egress.privateDomains. The hosts an
operator configured (llm.baseUrl, a GitHub Enterprise host, s3.endpointUrl) and
egress.privateDomains may resolve to private addresses. A URL whose host is an
IP address is left out: the agents reach it directly. So is one on localhost,
which is loopback: the agents never send it to a proxy, and egress-proxy never
connects to loopback. A URL whose host the proxy
would refuse as a name, or whose port is outside 1-65535, fails the render
("continuo.egress.assertUrlHost"). A codeload host that is no valid name (the
GitHub Enterprise name is too long to prefix) is left out. Two entries for one
host and port merge, allowing private addresses if either does. The list is
empty when nothing is left. */}}
{{- define "continuo.egress.allowlist" -}}
{{- $e := .Values.egress | default dict -}}
{{- $entries := list -}}
{{- $llm := .Values.llm | default dict -}}
{{- if not (include "continuo.llm.baseUrl" .) -}}
{{- if eq ($llm.provider | default "anthropic") "openai" -}}
{{- $entries = append $entries (dict "host" "api.openai.com" "port" 443 "allowPrivate" false) -}}
{{- else -}}
{{- $entries = append $entries (dict "host" "api.anthropic.com" "port" 443 "allowPrivate" false) -}}
{{- end -}}
{{- end -}}
{{- range $source := include "continuo.egress.urlSources" . | fromJsonArray -}}
{{- $entry := include "continuo.egress.urlEntry" (dict "url" $source.url "allowPrivate" true) | fromJson -}}
{{- $github := hasSuffix ".GITHUB_BASE_URL" $source.key -}}
{{- if and $github (eq $entry.host "api.github.com") (eq (int $entry.port) 443) -}}
{{- $entries = append $entries (dict "host" "api.github.com" "port" 443 "allowPrivate" false) -}}
{{- $entries = append $entries (dict "host" "codeload.github.com" "port" 443 "allowPrivate" false) -}}
{{- else if ne $entry.host "localhost" -}}
{{- include "continuo.egress.assertUrlHost" (dict "key" $source.key "url" $source.url "entry" $entry) -}}
{{- if $entry.usable -}}
{{- $entries = append $entries (dict "host" $entry.host "port" (int $entry.port) "allowPrivate" true) -}}
{{- $codeloadHost := printf "codeload.%s" $entry.host -}}
{{- if and $github (not (include "continuo.egress.hostProblem" (dict "host" $codeloadHost "wildcard" false))) }}{{ $entries = append $entries (dict "host" $codeloadHost "port" (int $entry.port) "allowPrivate" true) }}{{ end -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- range ($e.allowedDomains | default list) -}}
{{- $entries = append $entries (include "continuo.egress.domainEntry" (dict "value" . "key" "allowedDomains" "allowPrivate" false) | fromJson) -}}
{{- end -}}
{{- range ($e.privateDomains | default list) -}}
{{- $entries = append $entries (include "continuo.egress.domainEntry" (dict "value" . "key" "privateDomains" "allowPrivate" true) | fromJson) -}}
{{- end -}}
{{- $merged := dict -}}
{{- range $entries -}}
{{- $port := int .port -}}
{{- $key := printf "%s:%05d" .host $port -}}
{{- $allow := .allowPrivate -}}
{{- with get $merged $key }}{{ $allow = or $allow .allowPrivate }}{{ end -}}
{{- $_ := set $merged $key (dict "host" .host "port" $port "allowPrivate" $allow) -}}
{{- end -}}
{{- $out := list -}}
{{- range $key := keys $merged | sortAlpha -}}
{{- $out = append $out (get $merged $key) -}}
{{- end -}}
{{- $out | toJson -}}
{{- end -}}

{{/* "true" when the proxy renders: egress.enabled is not false and the
allowlist holds at least one entry, because the proxy refuses to start on an
empty one. The setting alone is "continuo.egress.enabled". */}}
{{- define "continuo.egress.proxyEnabled" -}}
{{- if and (eq (include "continuo.egress.enabled" .) "true") (include "continuo.egress.allowlist" . | fromJsonArray) -}}true{{- else -}}false{{- end -}}
{{- end -}}

{{/* The URL the agents name in HTTP_PROXY and HTTPS_PROXY: the egress-proxy
Service and its proxy port. */}}
{{- define "continuo.egress.proxyUrl" -}}http://egress-proxy:3128{{- end -}}

{{/* A CIDR read as written, as JSON: "family" (4 or 6), "prefix" (its prefix
length), "bits" (the address as 32 or 128 characters "0" and "1") and
"problem", empty when the argument is a CIDR this chart takes and otherwise why
not, as the rest of a sentence that starts with the CIDR. It takes an IPv4
address of four decimal octets 0-255 without leading zeros, or an IPv6 address
of eight groups of one to four hex digits in which one "::" may stand for groups
of zeros (no brackets, embedded IPv4 address or zone), then "/" and a prefix
length in decimal without a leading zero, at most 32 or 128, with no bit of the
address set past it. Call: include "continuo.egress.parseCidr" $cidr | fromJson */}}
{{- define "continuo.egress.parseCidr" -}}
{{- $raw := . | toString -}}
{{- $problem := "" -}}
{{- $family := 0 -}}
{{- $bits := "" -}}
{{- $prefix := 0 -}}
{{- $parts := splitList "/" $raw -}}
{{- $addr := first $parts -}}
{{- if not $raw -}}
{{- $problem = "is empty" -}}
{{- else if ne (len $parts) 2 -}}
{{- $problem = "is not one address and one prefix length, as in 203.0.113.10/32" -}}
{{- else if not (regexMatch "^(0|[1-9][0-9]{0,2})$" (last $parts)) -}}
{{- $problem = "has a prefix length that is not a whole number written in decimal without a leading zero" -}}
{{- else if regexMatch "^[0-9.]+$" $addr -}}
{{- $family = 4 -}}
{{- $octets := splitList "." $addr -}}
{{- if ne (len $octets) 4 -}}
{{- $problem = "is not an IPv4 address of four decimal octets" -}}
{{- else -}}
{{- range $octets -}}
{{- if and (not $problem) (or (not (regexMatch "^(0|[1-9][0-9]{0,2})$" .)) (gt (atoi .) 255)) -}}
{{- $problem = printf "has the octet %q, which is not a number from 0 to 255 written without a leading zero" . -}}
{{- end -}}
{{- if not $problem }}{{ $bits = printf "%s%08b" $bits (atoi .) }}{{ end -}}
{{- end -}}
{{- end -}}
{{- else if and (contains ":" $addr) (regexMatch "^[0-9A-Fa-f:]+$" $addr) -}}
{{- $family = 6 -}}
{{- $halves := splitList "::" (lower $addr) -}}
{{- $groups := list -}}
{{- if gt (len $halves) 2 -}}
{{- $problem = "has more than one \"::\"" -}}
{{- else if eq (len $halves) 2 -}}
{{- $left := list -}}
{{- $right := list -}}
{{- if first $halves }}{{ $left = splitList ":" (first $halves) }}{{ end -}}
{{- if last $halves }}{{ $right = splitList ":" (last $halves) }}{{ end -}}
{{- $given := add (len $left) (len $right) -}}
{{- if gt $given 7 -}}
{{- $problem = "has more than eight groups" -}}
{{- else -}}
{{- $groups = $left -}}
{{- range until (int (sub 8 $given)) }}{{ $groups = append $groups "0" }}{{ end -}}
{{- $groups = concat $groups $right -}}
{{- end -}}
{{- else -}}
{{- $groups = splitList ":" (lower $addr) -}}
{{- if ne (len $groups) 8 }}{{ $problem = "does not have eight groups and no \"::\" stands for missing ones" }}{{ end -}}
{{- end -}}
{{- range $groups -}}
{{- if and (not $problem) (not (regexMatch "^[0-9a-f]{1,4}$" .)) -}}
{{- $problem = printf "has the group %q, which is not one to four hex digits" . -}}
{{- end -}}
{{- end -}}
{{- if not $problem -}}
{{- $hex := dict "0" "0000" "1" "0001" "2" "0010" "3" "0011" "4" "0100" "5" "0101" "6" "0110" "7" "0111" "8" "1000" "9" "1001" "a" "1010" "b" "1011" "c" "1100" "d" "1101" "e" "1110" "f" "1111" -}}
{{- range $groups -}}
{{- range (printf "000%s" . | trunc -4 | splitList "") }}{{ $bits = printf "%s%s" $bits (get $hex .) }}{{ end -}}
{{- end -}}
{{- end -}}
{{- else -}}
{{- $problem = "is not an IPv4 or IPv6 address (IPv6 is written in hex groups, without brackets, an embedded IPv4 address or a zone)" -}}
{{- end -}}
{{- if not $problem -}}
{{- $prefix = atoi (last $parts) -}}
{{- $max := ternary 32 128 (eq $family 4) -}}
{{- if gt $prefix $max -}}
{{- $problem = printf "has a prefix length above %d" $max -}}
{{- else if not (regexMatch "^0*$" (substr $prefix $max $bits)) -}}
{{- $problem = "has address bits set past its prefix length; write the first address of the range" -}}
{{- end -}}
{{- end -}}
{{- dict "family" $family "prefix" $prefix "bits" $bits "problem" $problem | toJson -}}
{{- end -}}

{{/* "true" when two CIDRs parsed by "continuo.egress.parseCidr" share an
address: same family, and equal bits up to the shorter prefix length.
Otherwise empty. Call: include "continuo.egress.cidrsOverlap" (dict "a" $a "b" $b) */}}
{{- define "continuo.egress.cidrsOverlap" -}}
{{- if eq (int .a.family) (int .b.family) -}}
{{- $m := min (int .a.prefix) (int .b.prefix) | int -}}
{{- if eq (substr 0 $m .a.bits) (substr 0 $m .b.bits) }}true{{ end -}}
{{- end -}}
{{- end -}}

{{/* The address ranges no direct destination may overlap: the unspecified
network, loopback, link-local (where cloud metadata services answer) and the
other cloud metadata addresses, none of which egress-proxy connects to either;
and IPv4-mapped IPv6 addresses, which stand for IPv4 ones and are written as
those instead. A NAT64 address (64:ff9b::/96) stands for the IPv4 address in its
last 32 bits and is judged by it ("continuo.egress.neverDirectHit"). A JSON list
of {cidr, what}. */}}
{{- define "continuo.egress.neverDirect" -}}
{{- list
    (dict "cidr" "0.0.0.0/8" "what" "the unspecified network")
    (dict "cidr" "127.0.0.0/8" "what" "loopback")
    (dict "cidr" "169.254.0.0/16" "what" "link-local, where cloud metadata services answer")
    (dict "cidr" "100.100.100.200/32" "what" "a cloud metadata address")
    (dict "cidr" "168.63.129.16/32" "what" "a cloud metadata address")
    (dict "cidr" "::/128" "what" "the unspecified address")
    (dict "cidr" "::1/128" "what" "loopback")
    (dict "cidr" "fe80::/10" "what" "link-local")
    (dict "cidr" "fd00:ec2::/32" "what" "a cloud metadata range")
    (dict "cidr" "fd20:ce::254/128" "what" "a cloud metadata address")
    (dict "cidr" "::ffff:0:0/96" "what" "IPv4-mapped IPv6, which stands for IPv4 addresses; write the IPv4 address itself")
  | toJson -}}
{{- end -}}

{{/* The first range of "continuo.egress.neverDirect" a parsed CIDR overlaps,
as JSON {cidr, what}, or {} when there is none. A CIDR that overlaps
64:ff9b::/96 is judged by the IPv4 range its last 32 bits stand for, and one
wider than that /96 always hits it. "never" is the neverDirect list with each
entry's parsed CIDR in "parsed".
Call: include "continuo.egress.neverDirectHit" (dict "c" $parsed "never" $never) | fromJson */}}
{{- define "continuo.egress.neverDirectHit" -}}
{{- $c := .c -}}
{{- $hit := dict -}}
{{- range .never -}}
{{- if and (not $hit) (include "continuo.egress.cidrsOverlap" (dict "a" $c "b" .parsed)) -}}
{{- $hit = dict "cidr" .cidr "what" .what -}}
{{- end -}}
{{- end -}}
{{- $nat64 := include "continuo.egress.parseCidr" "64:ff9b::/96" | fromJson -}}
{{- if and (not $hit) (include "continuo.egress.cidrsOverlap" (dict "a" $c "b" $nat64)) -}}
{{- if lt (int $c.prefix) 96 -}}
{{- $hit = dict "cidr" "64:ff9b::/96" "what" "NAT64, which stands for every IPv4 address, loopback and link-local ones among them" -}}
{{- else -}}
{{- $v4 := dict "family" 4 "prefix" (sub (int $c.prefix) 96) "bits" (substr 96 128 $c.bits) -}}
{{- $inner := include "continuo.egress.neverDirectHit" (dict "c" $v4 "never" .never) | fromJson -}}
{{- if $inner.cidr }}{{ $hit = dict "cidr" "64:ff9b::/96" "what" (printf "NAT64, here of %s: %s" $inner.cidr $inner.what) }}{{ end -}}
{{- end -}}
{{- end -}}
{{- $hit | toJson -}}
{{- end -}}

{{/* Destinations the agents reach without the proxy, as a JSON list of
{cidr, ports, host?}. The chart reads it only while egress.enabled is true
(egress-proxy/configmap.yaml checks it then, whatever else renders). It holds:
- each egress.directDestinations entry. It is checked as written and the render
  fails naming the key and the entry unless it is an object with exactly "cidr"
  and "ports"; cidr a string the rules of "continuo.egress.parseCidr" take,
  with a prefix length of at least 1, overlapping no range of
  "continuo.egress.neverDirect"; ports a non-empty list of whole numbers from 1
  to 65535 (a number, not a string). cidr is lower-cased, ports deduplicated.
- every IP address the agents are given, as a /32 or /128 on its port, with
  "host" the address for NO_PROXY, because egress-proxy admits host names only:
  the host of a URL of "continuo.egress.urlSources"; the host of an address
  of "continuo.egress.givenAddresses" ("continuo.egress.addressIP"); and the
  externalDatabase.host (with postgresql.enabled=false) or externalRedis.host
  (with redis.enabled=false) that is an IP address outside the private ranges
  ("continuo.egress.privateRanges"), on externalDatabase.port or
  externalRedis.port. An external datastore at a private address needs no entry:
  the agents' NetworkPolicy admits the private ranges on its port.
  The render fails, naming the setting, on an address that is not one by those
  rules, that lies in a range of "continuo.egress.neverDirect" other than
  loopback, or whose port is outside 1-65535. A loopback address is left out:
  the agents' own pod answers it and no proxy is ever used for it. So is the
  unspecified address (0.0.0.0, ::) in a givenAddresses value, which names no
  destination but a listen address.
Call: include "continuo.egress.directDestinations" $ | fromJsonArray */}}
{{- define "continuo.egress.directDestinations" -}}
{{- $e := .Values.egress | default dict -}}
{{- $listed := $e.directDestinations | default list -}}
{{- if not (kindIs "slice" $listed) -}}
{{- fail (printf "egress.directDestinations must be a list of {cidr, ports} entries, got %s" (toJson $listed)) -}}
{{- end -}}
{{- $never := list -}}
{{- range include "continuo.egress.neverDirect" . | fromJsonArray -}}
{{- $never = append $never (dict "cidr" .cidr "what" .what "parsed" (include "continuo.egress.parseCidr" .cidr | fromJson)) -}}
{{- end -}}
{{- $hint := "Write each entry as {cidr: <address>/<prefix length>, ports: [<port>, ...]}, e.g. {cidr: 203.0.113.10/32, ports: [5432]}" -}}
{{- $out := list -}}
{{- range $entry := $listed -}}
{{- $shown := printf "egress.directDestinations entry %s" (toJson $entry) -}}
{{- if not (kindIs "map" $entry) -}}
{{- fail (printf "%s is not an object with cidr and ports. %s" $shown $hint) -}}
{{- end -}}
{{- if ne (keys $entry | sortAlpha | join ",") "cidr,ports" -}}
{{- fail (printf "%s must have exactly the keys cidr and ports. %s" $shown $hint) -}}
{{- end -}}
{{- if not (kindIs "string" $entry.cidr) -}}
{{- fail (printf "%s has a cidr that is not a string. %s" $shown $hint) -}}
{{- end -}}
{{- $c := include "continuo.egress.parseCidr" $entry.cidr | fromJson -}}
{{- if $c.problem -}}
{{- fail (printf "%s: its cidr %q %s. %s" $shown $entry.cidr $c.problem $hint) -}}
{{- end -}}
{{- if eq (int $c.prefix) 0 -}}
{{- fail (printf "%s: its cidr %q has a prefix length of 0, which takes in every address; list the ranges the agents need" $shown $entry.cidr) -}}
{{- end -}}
{{- $hit := include "continuo.egress.neverDirectHit" (dict "c" $c "never" $never) | fromJson -}}
{{- if $hit.cidr -}}
{{- fail (printf "%s: its cidr %q overlaps %s (%s), which the agents never reach directly; list narrower ranges that leave it out" $shown $entry.cidr $hit.cidr $hit.what) -}}
{{- end -}}
{{- if not (kindIs "slice" $entry.ports) -}}
{{- fail (printf "%s has ports that are not a list. %s" $shown $hint) -}}
{{- end -}}
{{- if not $entry.ports -}}
{{- fail (printf "%s has an empty ports list; a NetworkPolicy rule without ports admits every port. %s" $shown $hint) -}}
{{- end -}}
{{- $ports := list -}}
{{- range $p := $entry.ports -}}
{{- if not (include "continuo.egress.isPort" $p) -}}
{{- fail (printf "%s has the port %s, which is not a whole number from 1 to 65535. %s" $shown (toJson $p) $hint) -}}
{{- end -}}
{{- $ports = append $ports (atoi (toString $p)) -}}
{{- end -}}
{{- $out = append $out (dict "cidr" (lower $entry.cidr) "ports" (uniq $ports)) -}}
{{- end -}}
{{- $sources := list -}}
{{- range $source := include "continuo.egress.urlSources" . | fromJsonArray -}}
{{- $u := include "continuo.egress.urlEntry" (dict "url" $source.url "allowPrivate" true) | fromJson -}}
{{- if include "continuo.egress.isIP" $u.host -}}
{{- $shown := printf "%s=%q" $source.key $source.url -}}
{{- $sources = append $sources (dict "shown" $shown "ip" (trimAll "[]" $u.host) "port" (int $u.port) "portOk" $u.portOk "portProblem" (printf "%s has a port outside 1-65535" $shown) "listen" false "datastore" false) -}}
{{- end -}}
{{- end -}}
{{- range $given := include "continuo.egress.givenAddresses" . | fromJsonArray -}}
{{- $a := include "continuo.egress.addressIP" $given.value | fromJson -}}
{{- if $a.ip -}}
{{- $shown := printf "%s=%q" $given.key (toString $given.value) -}}
{{- $port := atoi $a.port -}}
{{- $sources = append $sources (dict "shown" $shown "ip" $a.ip "port" $port "portOk" (and (ge $port 1) (le $port 65535)) "portProblem" (printf "%s has a port outside 1-65535" $shown) "listen" true "datastore" false) -}}
{{- end -}}
{{- end -}}
{{- $datastores := list -}}
{{- if not .Values.postgresql.enabled }}{{ $datastores = append $datastores (dict "key" "externalDatabase" "values" (.Values.externalDatabase | default dict)) }}{{ end -}}
{{- if not .Values.redis.enabled }}{{ $datastores = append $datastores (dict "key" "externalRedis" "values" (.Values.externalRedis | default dict)) }}{{ end -}}
{{- range $ds := $datastores -}}
{{- $host := $ds.values.host | default "" | toString -}}
{{- if include "continuo.egress.isIP" $host -}}
{{- $portOk := include "continuo.egress.isPort" $ds.values.port -}}
{{- $sources = append $sources (dict "shown" (printf "%s.host=%q" $ds.key $host) "ip" (trimAll "[]" $host | lower) "port" (atoi (toString $ds.values.port)) "portOk" (not (empty $portOk)) "portProblem" (printf "%s.port=%s is not a port: the agents reach %s.host=%q directly on it, so it must be a whole number from 1 to 65535" $ds.key (toJson $ds.values.port) $ds.key $host) "listen" false "datastore" true) -}}
{{- end -}}
{{- end -}}
{{- $private := list -}}
{{- range include "continuo.egress.privateRanges" . | fromJsonArray -}}
{{- $private = append $private (include "continuo.egress.parseCidr" . | fromJson) -}}
{{- end -}}
{{- range $s := $sources -}}
{{- $c := include "continuo.egress.parseCidr" (printf "%s/%s" $s.ip (ternary "128" "32" (contains ":" $s.ip))) | fromJson -}}
{{- if $c.problem -}}
{{- fail (printf "%s: its host %s %s. Write an IPv4 address as four decimal octets 0-255 without leading zeros, or use a DNS host name, which egress-proxy admits" $s.shown $s.ip $c.problem) -}}
{{- end -}}
{{- $hit := include "continuo.egress.neverDirectHit" (dict "c" $c "never" $never) | fromJson -}}
{{- $listenAddress := and $s.listen (regexMatch "^0+$" $c.bits) -}}
{{- if and $hit.cidr (ne $hit.what "loopback") (not $listenAddress) -}}
{{- fail (printf "%s: its host %s lies in %s (%s), which the agents never reach" $s.shown $s.ip $hit.cidr $hit.what) -}}
{{- end -}}
{{- $privateDatastore := false -}}
{{- if $s.datastore -}}
{{- range $private }}{{ if include "continuo.egress.cidrsOverlap" (dict "a" $c "b" .) }}{{ $privateDatastore = true }}{{ end }}{{ end -}}
{{- end -}}
{{- if not (or $hit.cidr $privateDatastore) -}}
{{- if not $s.portOk -}}
{{- fail $s.portProblem -}}
{{- end -}}
{{- $out = append $out (dict "cidr" (printf "%s/%d" $s.ip (ternary 128 32 (contains ":" $s.ip))) "ports" (list (int $s.port)) "host" $s.ip) -}}
{{- end -}}
{{- end -}}
{{- uniq $out | toJson -}}
{{- end -}}

{{/* The addresses the agents are given through values, as a JSON list of
{key, value}, "key" the setting that gave it: the global.*GrpcAddr values, and
every value in the `components` env of agent-chat and agent-remediation. */}}
{{- define "continuo.egress.givenAddresses" -}}
{{- $given := list -}}
{{- $g := .Values.global | default dict -}}
{{- range $key := list "runControllerGrpcAddr" "catalogGrpcAddr" "agentRemediationGrpcAddr" "agentChatGrpcAddr" "deadLetterControllerGrpcAddr" "releaseControllerGrpcAddr" -}}
{{- $given = append $given (dict "key" (printf "global.%s" $key) "value" (get $g $key)) -}}
{{- end -}}
{{- range $svc := .Values.components -}}
{{- if has $svc.name (list "agent-chat" "agent-remediation") -}}
{{- range $key, $val := ($svc.env | default dict) -}}
{{- $given = append $given (dict "key" (printf "components[name=%s].env.%s" $svc.name $key) "value" $val) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- $given | toJson -}}
{{- end -}}

{{/* The IP address and port of an address whose host is an IP address, as JSON
{ip, port}, "port" the digits as written: an http or https URL (port 443 for
https and 80 for http when it names none; a user:password@ is ignored) or a
host:port value, an IPv6 address in brackets in either. An IPv4 address is four
dot-separated runs of digits, checked further by "continuo.egress.parseCidr".
{} for any other value. Call: include "continuo.egress.addressIP" $value | fromJson */}}
{{- define "continuo.egress.addressIP" -}}
{{- $v := . | toString -}}
{{- $hostport := $v -}}
{{- $default := "" -}}
{{- if regexMatch "^https?://" $v -}}
{{- $authority := regexReplaceAll "^https?://([^/?#]*).*$" $v "${1}" -}}
{{- $hostport = regexReplaceAll "^.*@" $authority "" -}}
{{- $default = ternary "443" "80" (hasPrefix "https:" $v) -}}
{{- end -}}
{{- $ip := "" -}}
{{- $port := "" -}}
{{- if regexMatch "^\\[[^\\]]*\\](:[0-9]+)?$" $hostport -}}
{{- $ip = regexReplaceAll "^\\[([^\\]]*)\\].*$" $hostport "${1}" -}}
{{- $port = regexFind "[0-9]+$" (regexFind "\\]:[0-9]+$" $hostport) -}}
{{- else if regexMatch "^[0-9]+(\\.[0-9]+){3}(:[0-9]+)?$" $hostport -}}
{{- $ip = regexReplaceAll ":[0-9]+$" $hostport "" -}}
{{- $port = regexFind "[0-9]+$" (regexFind ":[0-9]+$" $hostport) -}}
{{- end -}}
{{- $port = $port | default $default -}}
{{- if and $ip $port -}}{{ dict "ip" (lower $ip) "port" $port | toJson }}{{- else -}}{}{{- end -}}
{{- end -}}

{{/* The private address ranges, as a JSON list of CIDRs: the ranges
"continuo.egress.privatePeers" admits an external datastore on. */}}
{{- define "continuo.egress.privateRanges" -}}
{{- list "10.0.0.0/8" "100.64.0.0/10" "172.16.0.0/12" "192.168.0.0/16" "fc00::/7" | toJson -}}
{{- end -}}

{{/* The lower-cased host and the port of an address an agent is given, as
"host:port": an http or https URL (without its user:password@; port 443 for
https and 80 for http when it names none) or a host:port value. Empty for any
other value, and for a URL whose host is a bracketed IPv6 address.
Call: include "continuo.egress.addressHostPort" $value */}}
{{- define "continuo.egress.addressHostPort" -}}
{{- $v := . | toString -}}
{{- if regexMatch "^https?://" $v -}}
{{- $authority := regexReplaceAll "^https?://([^/?#]*).*$" $v "${1}" -}}
{{- $hostport := regexReplaceAll "^.*@" $authority "" -}}
{{- $host := regexReplaceAll ":[0-9]*$" $hostport "" | lower -}}
{{- $port := regexFind "[0-9]+$" (regexFind ":[0-9]+$" $hostport) | default (ternary "443" "80" (hasPrefix "https:" $v)) -}}
{{- if and $host (not (hasPrefix "[" $host)) }}{{ printf "%s:%s" $host $port }}{{ end -}}
{{- else if regexMatch "^[A-Za-z0-9.-]+:[0-9]+$" $v -}}
{{- lower $v -}}
{{- end -}}
{{- end -}}

{{/* "true" when the allowlist admits "host" on "port" with private addresses,
as egress-proxy matches it: an entry that allows private addresses and names the
host, or is a "*.d" entry for a host below d, on the same port. Otherwise empty.
An in-cluster name resolves to a private address, which the proxy refuses for
an entry that does not allow private addresses. The port is read in base 10.
Call: include "continuo.egress.allowlistAdmits" (dict "host" $h "port" $p "allowlist" $allowlist) */}}
{{- define "continuo.egress.allowlistAdmits" -}}
{{- $host := lower .host -}}
{{- $port := .port | toString | atoi -}}
{{- $hit := false -}}
{{- range .allowlist -}}
{{- if and .allowPrivate (eq (int .port) $port) (or (eq .host $host) (and (hasPrefix "*." .host) (hasSuffix (trimPrefix "*" .host) $host))) }}{{ $hit = true }}{{ end -}}
{{- end -}}
{{- if $hit }}true{{ end -}}
{{- end -}}

{{/* The names of every Service the chart can render for a workload (each
`components` entry, egress-proxy, the worker's file port, and the bundled
Postgres, Redis, Neo4j, MinIO and Dex) in the forms a client may use: <name>, <name>.<namespace>,
<name>.<namespace>.svc and <name>.<namespace>.svc.cluster.local, as a JSON list.
They are pods of the release's namespace. */}}
{{- define "continuo.egress.releaseServiceHosts" -}}
{{- $ns := .Release.Namespace -}}
{{- $services := list "egress-proxy" -}}
{{- range .Values.components }}{{ $services = append $services (.name | toString | lower) }}{{ end -}}
{{- if eq (include "continuo.worker.enabled" .) "true" }}{{ $services = append $services "worker" }}{{ end -}}
{{- $services = concat $services (list (include "continuo.postgresql.fullname" .) (include "continuo.redis.fullname" .) (include "continuo.neo4j.fullname" .) (include "continuo.minio.fullname" .) (include "continuo.dex.fullname" .)) -}}
{{- $local := list -}}
{{- range uniq $services -}}
{{- $local = concat $local (list . (printf "%s.%s" . $ns) (printf "%s.%s.svc" . $ns) (printf "%s.%s.svc.cluster.local" . $ns)) -}}
{{- end -}}
{{- $local | toJson -}}
{{- end -}}

{{/* The in-cluster addresses the agents are given and reach directly, other
than the release's own Services ("continuo.egress.releaseServiceHosts"), as a
JSON list of {key, host, port}, "port" the digits as written and "key" the
setting that gave it. An address is in-cluster when its host has no dot or ends
in .svc or .svc.cluster.local; it comes from a global.*GrpcAddr value, or from an
http(s) URL or host:port value in the `components` env of agent-chat or
agent-remediation. One the allowlist admits on that port
("continuo.egress.allowlistAdmits") is left out: the proxy carries it. An
address with another host goes through the proxy, which admits it only when the
allowlist does. */}}
{{- define "continuo.egress.inClusterDirect" -}}
{{- $local := include "continuo.egress.releaseServiceHosts" . | fromJsonArray -}}
{{- $allowlist := include "continuo.egress.allowlist" . | fromJsonArray -}}
{{- $out := list -}}
{{- $seen := dict -}}
{{- range include "continuo.egress.givenAddresses" . | fromJsonArray -}}
{{- $hostPort := include "continuo.egress.addressHostPort" .value -}}
{{- $host := regexReplaceAll ":[0-9]+$" $hostPort "" -}}
{{- $port := regexFind "[0-9]+$" $hostPort -}}
{{- if and $hostPort (not (hasKey $seen $hostPort)) (or (not (contains "." $host)) (regexMatch "\\.svc(\\.cluster\\.local)?$" $host)) -}}
{{- $_ := set $seen $hostPort true -}}
{{- if not (or (has $host $local) (include "continuo.egress.allowlistAdmits" (dict "host" $host "port" $port "allowlist" $allowlist))) -}}
{{- $out = append $out (dict "key" .key "host" $host "port" $port) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- $out | toJson -}}
{{- end -}}

{{/* The namespaces other than the release's that hold an address of
"continuo.egress.inClusterDirect" (a host <name>.<namespace>.svc, optionally
followed by .cluster.local), as a JSON list of {namespace, ports} ordered by
namespace, the ports numbers without duplicates. The agents' NetworkPolicy
admits the pods of each such namespace on those ports. The render fails on a
port that is not from 1 to 65535. */}}
{{- define "continuo.egress.otherNamespaceDestinations" -}}
{{- $byNamespace := dict -}}
{{- range include "continuo.egress.inClusterDirect" . | fromJsonArray -}}
{{- $name := trimSuffix ".cluster.local" .host -}}
{{- $labels := splitList "." (trimSuffix ".svc" $name) -}}
{{- $ns := last $labels -}}
{{- if and (hasSuffix ".svc" $name) (ge (len $labels) 2) (ne $ns $.Release.Namespace) (regexMatch "^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$" $ns) -}}
{{- $port := atoi .port -}}
{{- if or (lt $port 1) (gt $port 65535) -}}
{{- fail (printf "%s gives the agents the in-cluster address %s:%s, whose port is not from 1 to 65535" .key .host .port) -}}
{{- end -}}
{{- $_ := set $byNamespace $ns (append (get $byNamespace $ns | default list) $port | uniq) -}}
{{- end -}}
{{- end -}}
{{- $out := list -}}
{{- range $ns := keys $byNamespace | sortAlpha -}}
{{- $out = append $out (dict "namespace" $ns "ports" (get $byNamespace $ns)) -}}
{{- end -}}
{{- $out | toJson -}}
{{- end -}}

{{/* NO_PROXY for the agents while egress-proxy renders. Their Go HTTP and gRPC
clients send every host and port it does not cover to egress-proxy, which admits
only the hosts and ports on its allowlist, so it lists, comma-separated:
- localhost, 127.0.0.1 and ::1;
- the release's own Services in every form ("continuo.egress.releaseServiceHosts"),
  on every port. These are in the release's namespace and a direct connection
  reaches them on any port, so they stay here whatever the allowlist says;
- every other in-cluster address the agents reach directly
  ("continuo.egress.inClusterDirect"), as "host:port", which Go matches on that
  port only;
- the addresses they reach directly ("continuo.egress.directDestinations"):
  every IP address they are given, and the CIDR of each
  egress.directDestinations entry, which Go matches as a range. */}}
{{- define "continuo.egress.noProxy" -}}
{{- $entries := concat (list "localhost" "127.0.0.1" "::1") (include "continuo.egress.releaseServiceHosts" . | fromJsonArray) -}}
{{- range include "continuo.egress.inClusterDirect" . | fromJsonArray -}}
{{- $entries = append $entries (printf "%s:%s" .host .port) -}}
{{- end -}}
{{- range include "continuo.egress.directDestinations" . | fromJsonArray -}}
{{- $entries = append $entries (.host | default .cidr) -}}
{{- end -}}
{{- uniq $entries | join "," -}}
{{- end -}}

{{/* "true" when the argument is a port as values hold one: a number (not a
string) whose decimal text is a whole number from 1 to 65535 without a leading
zero. Otherwise empty. Call: include "continuo.egress.isPort" $value */}}
{{- define "continuo.egress.isPort" -}}
{{- $text := toString . -}}
{{- if and (has (kindOf .) (list "int" "int64" "float64")) (regexMatch "^[1-9][0-9]{0,4}$" $text) (le (atoi $text) 65535) -}}true{{- end -}}
{{- end -}}

{{/* NetworkPolicy egress rule for name resolution: port 53, UDP and TCP, to
any pod in any namespace (the cluster DNS) and to link-local addresses (a
node-local DNS cache, or a cloud resolver at 169.254.169.254). Emits one YAML
list item with no indentation. */}}
{{- define "continuo.egress.dnsRule" -}}
- to:
    - namespaceSelector: {}
    - ipBlock:
        cidr: 169.254.0.0/16
  ports:
    - protocol: UDP
      port: 53
    - protocol: TCP
      port: 53
{{- end -}}

{{/* The private address ranges as NetworkPolicy peers (10.0.0.0/8,
100.64.0.0/10, 172.16.0.0/12, 192.168.0.0/16 and fc00::/7), less the cloud
metadata addresses inside them (100.100.100.200, fd00:ec2::/32 and
fd20:ce::254), which egress-proxy refuses too. Emits YAML list items with no
indentation. */}}
{{- define "continuo.egress.privatePeers" -}}
- ipBlock:
    cidr: 10.0.0.0/8
- ipBlock:
    cidr: 100.64.0.0/10
    except: [100.100.100.200/32]
- ipBlock:
    cidr: 172.16.0.0/12
- ipBlock:
    cidr: 192.168.0.0/16
- ipBlock:
    cidr: "fc00::/7"
    except: ["fd00:ec2::/32", "fd20:ce::254/128"]
{{- end -}}

{{/* The ports of the external Postgres (externalDatabase.port, with
postgresql.enabled=false) and the external Redis (externalRedis.port, with
redis.enabled=false), as a JSON list of numbers without duplicates; empty while
both are bundled, as pods of the release namespace. The agents' NetworkPolicy
admits them to the private ranges and to the pods of every namespace. The
render fails on a port that is not one by "continuo.egress.isPort". */}}
{{- define "continuo.egress.externalDatastorePorts" -}}
{{- $given := list -}}
{{- if not .Values.postgresql.enabled -}}
{{- $given = append $given (dict "key" "externalDatabase.port" "port" (.Values.externalDatabase | default dict).port) -}}
{{- end -}}
{{- if not .Values.redis.enabled -}}
{{- $given = append $given (dict "key" "externalRedis.port" "port" (.Values.externalRedis | default dict).port) -}}
{{- end -}}
{{- $ports := list -}}
{{- range $given -}}
{{- if not (include "continuo.egress.isPort" .port) -}}
{{- fail (printf "%s=%s is not a port: the agents' NetworkPolicy admits the external datastore on it, so it must be a whole number from 1 to 65535" .key (toJson .port)) -}}
{{- end -}}
{{- $ports = append $ports (atoi (toString .port)) -}}
{{- end -}}
{{- uniq $ports | toJson -}}
{{- end -}}

{{- define "continuo.redis.host" -}}
{{- if .Values.redis.enabled -}}
{{- include "continuo.redis.fullname" . -}}
{{- else -}}
{{- required "externalRedis.host is required when redis.enabled=false" .Values.externalRedis.host -}}
{{- end -}}
{{- end -}}

{{- define "continuo.redis.port" -}}
{{- if .Values.redis.enabled -}}6379{{- else -}}{{ .Values.externalRedis.port }}{{- end -}}
{{- end -}}

{{/* The REDIS_URL that replaces __REDIS_URL__ in a component's env. It carries
     no password: the components that read it (ui, topology-controller) read the
     password from REDIS_PASSWORD or REDIS_PASSWORD_FILE. */}}
{{- define "continuo.redis.url" -}}
{{- printf "redis://%s:%s" (include "continuo.redis.host" .) (include "continuo.redis.port" .) -}}
{{- end -}}

{{- define "continuo.neo4j.uri" -}}
{{- if .Values.neo4j.enabled -}}
{{- printf "bolt://%s:7687" (include "continuo.neo4j.fullname" .) -}}
{{- else -}}
{{- required "externalNeo4j.uri is required when neo4j.enabled=false" .Values.externalNeo4j.uri -}}
{{- end -}}
{{- end -}}

{{- define "continuo.neo4j.username" -}}
{{- if .Values.neo4j.enabled -}}neo4j{{- else -}}{{ .Values.externalNeo4j.username }}{{- end -}}
{{- end -}}

{{- define "continuo.s3.endpointUrl" -}}
{{- if .Values.minio.enabled -}}
{{- printf "http://%s:9000" (include "continuo.minio.fullname" .) -}}
{{- else -}}
{{- required "s3.endpointUrl is required when minio.enabled=false" .Values.s3.endpointUrl -}}
{{- end -}}
{{- end -}}

{{- define "continuo.s3.bucket" -}}
{{- if .Values.minio.enabled -}}{{ .Values.minio.bucket }}{{- else -}}{{ required "s3.bucket is required when minio.enabled=false" .Values.s3.bucket }}{{- end -}}
{{- end -}}

{{- define "continuo.s3.region" -}}
{{- if .Values.minio.enabled -}}us-east-1{{- else -}}{{ required "s3.region is required when minio.enabled=false" .Values.s3.region }}{{- end -}}
{{- end -}}

{{- define "continuo.s3.env" -}}{{ .Values.s3.env }}{{- end -}}

{{/*
Components whose process reads or writes object storage and therefore needs the S3
credentials. The deployment template injects AWS_ACCESS_KEY_ID /
AWS_SECRET_ACCESS_KEY for these from here, not from each component's `secretEnv`
entry: `components` is a list, Helm replaces lists wholesale, and an operator
upgrading with their own copy of values.yaml would otherwise carry an older entry
that silently lacks the refs. Endpoint, bucket and region reach every pod through
the shared ConfigMap and need no per-component wiring.
*/}}
{{- /*
Components whose code connects to Redis at boot: the seven Go components read
REDIS_HOST/REDIS_PORT or REDIS_ADDR from the shared ConfigMap, while ui and
topology-controller read the REDIS_URL their `components` entry carries. In
bundled mode each of them is gated on Redis answering PING. Listed here rather
than inferred from a component's `env`, which only names the URL-reading half and
lives in the replaceable `components` list. scripts/install-test/assert-redis-gate.py
pins this list to the components whose source imports a Redis client.
*/ -}}
{{- define "continuo.redis.clientComponents" -}}
["run-controller","catalog","agent-chat","execution-controller","ui","topology-controller","release-controller","remediation","agent-remediation","dead-letter-controller"]
{{- end -}}

{{- define "continuo.s3.credentialComponents" -}}
["run-controller","catalog","topology-controller","execution-controller","release-controller","remediation","agent-remediation","agent-chat","worker"]
{{- end -}}

{{- define "continuo.auth.issuerUrl" -}}
{{- if .Values.dex.enabled -}}
{{- printf "http://%s:5556/dex" (include "continuo.dex.fullname" .) -}}
{{- else -}}
{{- required "auth.issuerUrl is required when dex.enabled=false" .Values.auth.issuerUrl -}}
{{- end -}}
{{- end -}}

{{- define "continuo.auth.clientId" -}}
{{- if .Values.dex.enabled -}}continuo-ui{{- else -}}{{ required "auth.clientId is required when dex.enabled=false" .Values.auth.clientId }}{{- end -}}
{{- end -}}

{{- define "continuo.auth.operatorEmails" -}}
{{- if .Values.auth.operatorEmails -}}
{{- .Values.auth.operatorEmails -}}
{{- else if .Values.dex.enabled -}}
{{- .Values.dex.demoUser.email -}}
{{- end -}}
{{- end -}}

{{/* ------- pod/container hardening ------- */}}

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

{{/* Stable generated password: reuse the value already stored in the live
     Secret (lookup) so upgrades never rotate it; generate on first install.
     `helm template`/`--dry-run` cannot lookup and will show a fresh random —
     harmless, install/upgrade is what matters.
     Call: include "continuo.generatedSecret" (dict "root" $ "secretName" "x" "key" "password") */}}
{{- define "continuo.generatedSecret" -}}
{{- $existing := lookup "v1" "Secret" .root.Release.Namespace .secretName -}}
{{- if and $existing (hasKey $existing.data .key) -}}
{{- index $existing.data .key | b64dec -}}
{{- else -}}
{{- randAlphaNum 32 -}}
{{- end -}}
{{- end -}}

{{/* Which Secret holds a credential group. Resolution order per group:
     bundled datastore secret (generated or its own existingSecret) →
     external existingSecret → chart credentials Secret (inline values). */}}
{{- define "continuo.secretName" -}}
{{- $v := .root.Values -}}
{{- if eq .ref "redisLogin" -}}
  {{- $login := include "continuo.redis.login" (dict "root" .root "svc" .svc.name) | fromJson -}}
  {{- if $v.redis.enabled -}}
    {{- /* The bundled Redis's ACL file holds the hash of each password, so
           the chart generates them all; existingSecret is not used. */ -}}
    {{- include "continuo.loginsSecretName" .root -}}
  {{- else if $login.existingSecret -}}
    {{- $login.existingSecret -}}
  {{- else -}}
    {{- fail (printf "credentials.redis.logins.%s.existingSecret is required: create the login %s with its rule from deploy/redis-acl-rules.acl and a Secret holding its password (deploy/CREDENTIALS.md)" .svc.name $login.username) -}}
  {{- end -}}
{{- else if eq .ref "postgresLogin" -}}
  {{- $login := include "continuo.postgres.login" (dict "root" .root "svc" .svc.name) | fromJson -}}
  {{- if $login.existingSecret -}}
    {{- $login.existingSecret -}}
  {{- else if $v.postgresql.enabled -}}
    {{- include "continuo.loginsSecretName" .root -}}
  {{- else -}}
    {{- fail (printf "credentials.postgres.%s.existingSecret is required: create the login %s and a Secret holding its password (deploy/CREDENTIALS.md)" .svc.name $login.username) -}}
  {{- end -}}
{{- else if eq .ref "postgres" -}}
  {{- if $v.postgresql.enabled -}}
    {{- default (include "continuo.postgresql.fullname" .root) $v.postgresql.auth.existingSecret -}}
  {{- else if $v.externalDatabase.existingSecret -}}
    {{- $v.externalDatabase.existingSecret -}}
  {{- else -}}
    {{- include "continuo.credentialsSecretName" .root -}}
  {{- end -}}
{{- else if eq .ref "redis" -}}
  {{- if $v.redis.enabled -}}
    {{- default (include "continuo.redis.fullname" .root) $v.redis.auth.existingSecret -}}
  {{- else if $v.externalRedis.existingSecret -}}
    {{- $v.externalRedis.existingSecret -}}
  {{- else -}}
    {{- include "continuo.credentialsSecretName" .root -}}
  {{- end -}}
{{- else if eq .ref "neo4j" -}}
  {{- if $v.neo4j.enabled -}}
    {{- default (include "continuo.neo4j.fullname" .root) $v.neo4j.auth.existingSecret -}}
  {{- else if $v.externalNeo4j.existingSecret -}}
    {{- $v.externalNeo4j.existingSecret -}}
  {{- else -}}
    {{- include "continuo.credentialsSecretName" .root -}}
  {{- end -}}
{{- else if or (eq .ref "s3AccessKeyId") (eq .ref "s3SecretAccessKey") -}}
  {{- if $v.minio.enabled -}}
    {{- default (include "continuo.minio.fullname" .root) $v.minio.auth.existingSecret -}}
  {{- else if $v.s3.existingSecret -}}
    {{- $v.s3.existingSecret -}}
  {{- else -}}
    {{- include "continuo.credentialsSecretName" .root -}}
  {{- end -}}
{{- else if eq .ref "authClientSecret" -}}
  {{- if $v.dex.enabled -}}
    {{- include "continuo.dex.fullname" .root -}}
  {{- else if $v.auth.existingSecret -}}
    {{- $v.auth.existingSecret -}}
  {{- else -}}
    {{- include "continuo.credentialsSecretName" .root -}}
  {{- end -}}
{{- else if eq .ref "llm" -}}
  {{- default (include "continuo.credentialsSecretName" .root) $v.llm.existingSecret -}}
{{- else if or (eq .ref "githubToken") (eq .ref "githubAppPrivateKey") -}}
  {{- default (include "continuo.credentialsSecretName" .root) $v.github.existingSecret -}}
{{- else if eq .ref "objectEncryption" -}}
  {{- default (include "continuo.objectEncryptionSecretName" .root) $v.objectEncryption.existingSecret -}}
{{- else -}}
{{- fail (printf "unknown secretEnv ref %q" .ref) -}}
{{- end -}}
{{- end -}}

{{/* Which key inside that Secret. */}}
{{- define "continuo.secretKey" -}}
{{- $v := .root.Values -}}
{{- if eq .ref "redisLogin" -}}
  {{- $login := include "continuo.redis.login" (dict "root" .root "svc" .svc.name) | fromJson -}}
  {{- if $v.redis.enabled -}}{{ printf "redis-%s" .svc.name }}{{- else -}}{{ $login.key }}{{- end -}}
{{- else if eq .ref "postgresLogin" -}}
  {{- $login := include "continuo.postgres.login" (dict "root" .root "svc" .svc.name) | fromJson -}}
  {{- if $login.existingSecret -}}{{ $login.key }}{{- else -}}{{ printf "postgres-%s" .svc.name }}{{- end -}}
{{- else if eq .ref "postgres" -}}
  {{- if $v.postgresql.enabled -}}
    {{- if $v.postgresql.auth.existingSecret -}}{{ $v.postgresql.auth.existingSecretPasswordKey }}{{- else -}}password{{- end -}}
  {{- else if $v.externalDatabase.existingSecret -}}
    {{- $v.externalDatabase.existingSecretPasswordKey -}}
  {{- else -}}postgres-password{{- end -}}
{{- else if eq .ref "redis" -}}
  {{- if $v.redis.enabled -}}
    {{- if $v.redis.auth.existingSecret -}}{{ $v.redis.auth.existingSecretPasswordKey }}{{- else -}}password{{- end -}}
  {{- else if $v.externalRedis.existingSecret -}}{{ $v.externalRedis.existingSecretPasswordKey }}
  {{- else -}}redis-password{{- end -}}
{{- else if eq .ref "neo4j" -}}
  {{- if $v.neo4j.enabled -}}
    {{- if $v.neo4j.auth.existingSecret -}}{{ $v.neo4j.auth.existingSecretPasswordKey }}{{- else -}}password{{- end -}}
  {{- else if $v.externalNeo4j.existingSecret -}}{{ $v.externalNeo4j.existingSecretPasswordKey }}
  {{- else -}}neo4j-password{{- end -}}
{{- else if eq .ref "s3AccessKeyId" -}}
  {{- if $v.minio.enabled -}}
    {{- if $v.minio.auth.existingSecret -}}{{ $v.minio.auth.existingSecretAccessKeyIdKey }}{{- else -}}access-key-id{{- end -}}
  {{- else if $v.s3.existingSecret -}}{{ $v.s3.existingSecretAccessKeyIdKey }}
  {{- else -}}s3-access-key-id{{- end -}}
{{- else if eq .ref "s3SecretAccessKey" -}}
  {{- if $v.minio.enabled -}}
    {{- if $v.minio.auth.existingSecret -}}{{ $v.minio.auth.existingSecretSecretKeyKey }}{{- else -}}secret-access-key{{- end -}}
  {{- else if $v.s3.existingSecret -}}{{ $v.s3.existingSecretSecretKeyKey }}
  {{- else -}}s3-secret-access-key{{- end -}}
{{- else if eq .ref "authClientSecret" -}}
  {{- if $v.dex.enabled -}}client-secret
  {{- else if $v.auth.existingSecret -}}{{ $v.auth.existingSecretClientSecretKey }}
  {{- else -}}auth-oidc-client-secret{{- end -}}
{{- else if eq .ref "llm" -}}
  {{- if $v.llm.existingSecret -}}{{ $v.llm.existingSecretApiKeyKey }}{{- else -}}llm-api-key{{- end -}}
{{- else if eq .ref "githubToken" -}}
  {{- if $v.github.existingSecret -}}{{ $v.github.existingSecretTokenKey }}{{- else -}}github-token{{- end -}}
{{- else if eq .ref "githubAppPrivateKey" -}}
  {{- if $v.github.existingSecret -}}{{ $v.github.existingSecretAppPrivateKeyKey }}{{- else -}}github-app-private-key{{- end -}}
{{- else if eq .ref "objectEncryption" -}}
  {{- if $v.objectEncryption.existingSecret -}}{{ $v.objectEncryption.existingSecretKey }}{{- else -}}object-encryption-key{{- end -}}
{{- else -}}
{{- fail (printf "unknown secretEnv ref %q" .ref) -}}
{{- end -}}
{{- end -}}

{{/* ------- credential delivery ------- */}}

{{/* The variables continuo's components read as credentials, each also as
     <VAR>_FILE (a path to a file holding the value). JSON list. */}}
{{- define "continuo.credentialVariables" -}}
["POSTGRES_PASSWORD","REDIS_PASSWORD","NEO4J_PASSWORD","AWS_ACCESS_KEY_ID","AWS_SECRET_ACCESS_KEY","LLM_API_KEY","GITHUB_TOKEN","GITHUB_APP_PRIVATE_KEY","AUTH_OIDC_CLIENT_SECRET","OBJECT_ENCRYPTION_KEY"]
{{- end -}}

{{/* Directory a pod in file delivery mounts its credential files at, one file
     per variable, named after it. */}}
{{- define "continuo.credentialDir" -}}/var/run/secrets/continuo{{- end -}}

{{/* The continuo database each Postgres-backed component keeps, by its short
     name in db/migrate-all.sh's DATABASES. Owned by the chart rather than read
     from a component's env.POSTGRES_DB, which lives in the replaceable `components`
     list: the migrate Job migrates, and grants on, every database, whether its
     component is enabled or not. pkg/deploycheck pins it to DATABASES. JSON
     object. */}}
{{- define "continuo.postgres.componentDatabases" -}}
{"run-controller":"run_controller","execution-controller":"execution","release-controller":"release","remediation":"remediation","agent-remediation":"agent_remediation","agent-chat":"agent_chat","dead-letter-controller":"dead_letter"}
{{- end -}}

{{/* A component's Postgres login, credentials.postgres.<svc> over its defaults
     (username continuo_<svc with - as _>, no existingSecret, key password),
     which also cover a release with no credentials.postgres block (helm
     upgrade --reuse-values from an older chart). JSON object {username,
     existingSecret, key}.
     Call: include "continuo.postgres.login" (dict "root" $ "svc" "<component>") */}}
{{- define "continuo.postgres.login" -}}
{{- $defaults := dict "username" (printf "continuo_%s" (.svc | replace "-" "_")) "existingSecret" "" "key" "password" -}}
{{- $given := dig "postgres" .svc dict (.root.Values.credentials | default dict) | default dict -}}
{{- toJson (merge (deepCopy $given) $defaults) -}}
{{- end -}}

{{/* CONTINUO_PG_LOGINS for the migrate Job: "<database short name>=<login>"
     for every database, separated by spaces. */}}
{{- define "continuo.postgres.loginsEnv" -}}
{{- $root := . -}}
{{- $pairs := list -}}
{{- range $svc, $db := (include "continuo.postgres.componentDatabases" . | fromJson) -}}
{{- $pairs = append $pairs (printf "%s=%s" $db (include "continuo.postgres.login" (dict "root" $root "svc" $svc) | fromJson).username) -}}
{{- end -}}
{{- join " " $pairs -}}
{{- end -}}

{{/* The bundled quickstart's warehouse login, owner of
     validation.warehouseDatabase. */}}
{{- define "continuo.postgres.warehouseLogin" -}}
{{- dig "postgres" "warehouse" "username" "continuo_warehouse" (.Values.credentials | default dict) -}}
{{- end -}}

{{/* How components sign in to Redis: "perComponent" (each its own login) or
     "shared" (the one Redis password), from credentials.redis.mode;
     perComponent for a release with no such key. Fails the render on any other
     value. */}}
{{- define "continuo.redis.mode" -}}
{{- $mode := dig "redis" "mode" "perComponent" (.Values.credentials | default dict) -}}
{{- if not (has $mode (list "perComponent" "shared")) -}}
{{- fail (printf "credentials.redis.mode is %q: it must be perComponent or shared" (toString $mode)) -}}
{{- end -}}
{{- $mode -}}
{{- end -}}

{{/* The Redis logins in perComponent mode: streams-init and every component in
     "continuo.redis.clientComponents". JSON list of names. */}}
{{- define "continuo.redis.loginNames" -}}
{{- toJson (prepend (include "continuo.redis.clientComponents" . | fromJsonArray) "streams-init") -}}
{{- end -}}

{{/* A Redis login, credentials.redis.logins.<name> over its defaults
     (username continuo_<name with - as _>, continuo_redis_migrate for
     streams-init; no existingSecret; key password). JSON object {username,
     existingSecret, key}.
     Call: include "continuo.redis.login" (dict "root" $ "svc" "<name>") */}}
{{- define "continuo.redis.login" -}}
{{- $username := printf "continuo_%s" (.svc | replace "-" "_") -}}
{{- if eq .svc "streams-init" -}}{{- $username = "continuo_redis_migrate" -}}{{- end -}}
{{- $defaults := dict "username" $username "existingSecret" "" "key" "password" -}}
{{- $given := dig "redis" "logins" .svc dict (.root.Values.credentials | default dict) | default dict -}}
{{- toJson (merge (deepCopy $given) $defaults) -}}
{{- end -}}

{{/* The bundled Redis's ACL file: the default user off, and one line per
     login with the SHA-256 of its password and its rule from
     files/redis-acl-rules.json.
     Call: include "continuo.redis.aclFile" (dict "root" $ "passwords" <name -> password>) */}}
{{- define "continuo.redis.aclFile" -}}
{{- $rules := dict -}}
{{- range $l := (.root.Files.Get "files/redis-acl-rules.json" | fromJson).logins -}}
{{- $_ := set $rules $l.component $l.rule -}}
{{- end -}}
user default off
{{- range $name := (include "continuo.redis.loginNames" .root | fromJsonArray) }}
{{- $login := include "continuo.redis.login" (dict "root" $.root "svc" $name) | fromJson }}
{{- $rule := required (printf "files/redis-acl-rules.json has no rule for %s" $name) (get $rules $name) }}
user {{ $login.username }} on #{{ get $.passwords $name | sha256sum }} {{ $rule }}
{{- end }}
{{- end -}}

{{/* The SHA-256 of the bundled Redis's ACL file, rendered with the passwords
     <release>-logins holds in the cluster (empty before the first install, and
     in `helm template`, which cannot look it up), so it changes with a rule, a
     login's name or a password, and is the same on every render of the same
     release. */}}
{{- define "continuo.redis.aclChecksum" -}}
{{- $stored := (lookup "v1" "Secret" .Release.Namespace (include "continuo.loginsSecretName" .)).data | default dict -}}
{{- $passwords := dict -}}
{{- range $name := (include "continuo.redis.loginNames" . | fromJsonArray) -}}
{{- $_ := set $passwords $name (get $stored (printf "redis-%s" $name) | default "" | b64dec) -}}
{{- end -}}
{{- include "continuo.redis.aclFile" (dict "root" . "passwords" $passwords) | sha256sum -}}
{{- end -}}

{{/* The Secret holding the bundled Redis's ACL file (perComponent mode). */}}
{{- define "continuo.redis.aclSecretName" -}}
{{- printf "%s-redis-acl" (include "continuo.fullname" .) -}}
{{- end -}}

{{/* The Secret the chart generates the bundled datastores' login passwords
     into, kept across upgrades. */}}
{{/* The Secret the chart generates the install key in, when
     objectEncryption.existingSecret names none. */}}
{{- define "continuo.objectEncryptionSecretName" -}}
{{- printf "%s-object-encryption" (include "continuo.fullname" .) -}}
{{- end -}}

{{/* The install key: the one the live Secret holds (lookup), so an upgrade
     never replaces it, else a new one, standard base64 of 32 random bytes.
     `helm template` cannot lookup and shows a fresh one, which is harmless.
     Call: include "continuo.objectEncryptionKey" (dict "root" $ "secretName" "x") */}}
{{- define "continuo.objectEncryptionKey" -}}
{{- $existing := lookup "v1" "Secret" .root.Release.Namespace .secretName -}}
{{- if and $existing (hasKey $existing.data "object-encryption-key") -}}
{{- index $existing.data "object-encryption-key" | b64dec -}}
{{- else -}}
{{- randBytes 32 -}}
{{- end -}}
{{- end -}}

{{- define "continuo.loginsSecretName" -}}
{{- printf "%s-logins" (include "continuo.fullname" .) -}}
{{- end -}}

{{/* credentials.files with an empty map for a component given none, or an
     empty map for a release without a credentials block (helm upgrade
     --reuse-values from an older chart). JSON object. */}}
{{- define "continuo.credentialFiles" -}}
{{- $files := dict -}}
{{- range $svc, $vars := (dig "files" dict (.Values.credentials | default dict) | default dict) -}}
{{- $_ := set $files $svc ($vars | default dict) -}}
{{- end -}}
{{- toJson $files -}}
{{- end -}}

{{/* Fails the render on a credentials.files component that has no enabled
     components entry, and on a key under it that is not a credential variable:
     no pod would read either.
     Call: include "continuo.credentials.assertFiles" $ */}}
{{- define "continuo.credentials.assertFiles" -}}
{{- $known := include "continuo.credentialVariables" . | fromJsonArray -}}
{{- $enabled := list -}}
{{- range $s := .Values.components -}}
{{- if $s.enabled -}}
{{- $enabled = append $enabled $s.name -}}
{{- end -}}
{{- end -}}
{{- range $svc, $vars := (include "continuo.credentialFiles" . | fromJson) -}}
{{- if not (has $svc $enabled) -}}
{{- fail (printf "credentials.files.%s: no enabled component named %s" $svc $svc) -}}
{{- end -}}
{{- range $name, $_ := ($vars | default dict) -}}
{{- if not (has $name $known) -}}
{{- fail (printf "credentials.files.%s.%s: not a credential continuo reads" $svc $name) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{/* "env" or "file": how a component gets its credentials, its
     credentialDelivery or else credentials.delivery (env when the release has
     no credentials block). Fails the render on any other value.
     Call: include "continuo.credentialDelivery" (dict "root" $ "svc" $svc) */}}
{{- define "continuo.credentialDelivery" -}}
{{- $mode := dig "delivery" "env" (.root.Values.credentials | default dict) -}}
{{- $where := "credentials.delivery" -}}
{{- if .svc.credentialDelivery -}}
{{- $mode = .svc.credentialDelivery -}}
{{- $where = printf "components[name=%s].credentialDelivery" .svc.name -}}
{{- end -}}
{{- if not (has $mode (list "env" "file")) -}}
{{- fail (printf "%s is %q: it must be env or file" $where (toString $mode)) -}}
{{- end -}}
{{- $mode -}}
{{- end -}}

{{/* "true" when the chart's own credentials Secret holds the key of ref with
     an empty value: llm.apiKey, github.token or github.appPrivateKey left
     unset with no existingSecret. File delivery leaves such a credential out,
     since an empty file fails a component's start where an empty variable reads
     as unset. */}}
{{- define "continuo.credentialKnownEmpty" -}}
{{- $v := .root.Values -}}
{{- if and (eq .ref "llm") (not $v.llm.existingSecret) (not $v.llm.apiKey) -}}true
{{- else if and (eq .ref "githubToken") (not $v.github.existingSecret) (not $v.github.token) -}}true
{{- else if and (eq .ref "githubAppPrivateKey") (not $v.github.existingSecret) (not $v.github.appPrivateKey) -}}true
{{- end -}}
{{- end -}}

{{/* Where one credential of a component comes from:
       company  credentials.files gives a path for it
       file     file delivery, projected from its Secret
       none     file delivery of a key the chart knows is empty
       env      a secretKeyRef variable (env delivery, or a name that is not a
                credential variable, which no component reads as a file)
     Call: include "continuo.credentialSource" (dict "root" $ "svc" $svc "name" "<VAR>" "ref" "<ref>") */}}
{{- define "continuo.credentialSource" -}}
{{- $files := include "continuo.credentialFiles" .root | fromJson -}}
{{- $isCredential := has .name (include "continuo.credentialVariables" .root | fromJsonArray) -}}
{{- if and $isCredential (dig .svc.name .name "" $files) -}}company
{{- else if and $isCredential (eq (include "continuo.credentialDelivery" .) "file") -}}
{{- if include "continuo.credentialKnownEmpty" . -}}none{{- else -}}file{{- end -}}
{{- else -}}env
{{- end -}}
{{- end -}}

{{/* "true" when some enabled component still reads the credential group ref
     (redis, neo4j, authClientSecret...) from its Secret, as a secretKeyRef
     variable or a projected file. A group every consumer reads from a
     company-provided file needs no Secret key, so the chart's credentials
     Secret leaves it out and does not ask for its value.
     Call: include "continuo.credentialRefFromSecret" (dict "root" $ "ref" "<ref>") */}}
{{- define "continuo.credentialRefFromSecret" -}}
{{- $root := .root -}}
{{- $ref := .ref -}}
{{- $needed := false -}}
{{- range $svc := $root.Values.components -}}
{{- if $svc.enabled -}}
{{- range $c := (include "continuo.credentialList" (dict "root" $root "svc" $svc) | fromJsonArray) -}}
{{- if eq $c.ref $ref -}}
{{- if has (include "continuo.credentialSource" (dict "root" $root "svc" $svc "name" $c.name "ref" $c.ref)) (list "env" "file") -}}
{{- $needed = true -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- if $needed -}}true{{- end -}}
{{- end -}}

{{/* One credential as container env list items with no indentation:
       env      <AS> from its Secret's key (secretKeyRef)
       file     <AS>_FILE=/var/run/secrets/continuo/<VAR>, an item of the pod's
                continuo-credentials volume ("continuo.credentialProjection")
       company  <AS>_FILE=<the credentials.files path>, and no Secret
       none     nothing
     <AS> is .as when given (an init container's own variable), else <VAR>.
     Call: include "continuo.credentialEnv" (dict "root" $ "svc" $svc "name" "<VAR>" "ref" "<ref>" ["as" "<AS>"]) */}}
{{- define "continuo.credentialEnv" -}}
{{- $as := .as | default .name -}}
{{- $source := include "continuo.credentialSource" . -}}
{{- if eq $source "company" }}
- name: {{ printf "%s_FILE" $as }}
  value: {{ dig .svc.name .name "" (include "continuo.credentialFiles" .root | fromJson) | quote }}
{{- else if eq $source "file" }}
- name: {{ printf "%s_FILE" $as }}
  value: {{ printf "%s/%s" (include "continuo.credentialDir" .root) .name | quote }}
{{- else if eq $source "env" }}
- name: {{ $as }}
  valueFrom:
    secretKeyRef:
      name: {{ include "continuo.secretName" (dict "root" .root "ref" .ref "svc" .svc) | quote }}
      key: {{ include "continuo.secretKey" (dict "root" .root "ref" .ref "svc" .svc) | quote }}
{{- end }}
{{- end -}}

{{/* POSIX shell for a wait init container that reads a credential file the
     way the components do: drop exactly one trailing LF or CRLF, nothing else
     ($(cat ...) alone drops every trailing LF and keeps a CR). After
     `read_credential <file>` the value is in $credential. A missing file
     stops the script (the command substitution fails under `set -e`).
     Call: include "continuo.readCredentialShell" . | nindent <n> */}}
{{- define "continuo.readCredentialShell" -}}
nl="$(printf '\nx')"; nl="${nl%x}"; cr="$(printf '\r')"
read_credential() {
  credential="$(cat "$1" && printf x)"; credential="${credential%x}"
  case "$credential" in
    *"$cr$nl") credential="${credential%"$cr$nl"}" ;;
    *"$nl") credential="${credential%"$nl"}" ;;
  esac
}
{{- end -}}

{{/* The volumeMounts of a wait init container that reads one credential: the
     continuo-credentials volume when it reads the file projected from its
     Secret, the component's own volumeMounts when it reads a company file, and
     nothing (empty output) when it reads a variable.
     Call: include "continuo.credentialInitMounts" (dict "root" $ "svc" $svc "name" "<VAR>" "ref" "<ref>") */}}
{{- define "continuo.credentialInitMounts" -}}
{{- $source := include "continuo.credentialSource" . -}}
{{- if eq $source "file" }}
volumeMounts:
  - name: continuo-credentials
    mountPath: {{ include "continuo.credentialDir" .root }}
    readOnly: true
{{- else if and (eq $source "company") .svc.volumeMounts }}
volumeMounts:
  {{- toYaml .svc.volumeMounts | nindent 2 }}
{{- end }}
{{- end -}}

{{/* The credentials a component's main container gets, as a JSON list of
     {name, ref}: the S3 key pair for the components in
     "continuo.s3.credentialComponents", the Postgres login's password for the
     components in "continuo.postgres.componentDatabases", the Redis password (its
     own login's in perComponent mode) for the components in
     "continuo.redis.clientComponents", then its secretEnv entries less those,
     which the template injects instead. */}}
{{- define "continuo.credentialList" -}}
{{- $needsS3 := has .svc.name (include "continuo.s3.credentialComponents" .root | fromJsonArray) -}}
{{- $needsPostgres := hasKey (include "continuo.postgres.componentDatabases" .root | fromJson) .svc.name -}}
{{- $list := list -}}
{{- if $needsS3 -}}
{{- $list = append $list (dict "name" "AWS_ACCESS_KEY_ID" "ref" "s3AccessKeyId") -}}
{{- $list = append $list (dict "name" "AWS_SECRET_ACCESS_KEY" "ref" "s3SecretAccessKey") -}}
{{- end -}}
{{- if $needsPostgres -}}
{{- $list = append $list (dict "name" "POSTGRES_PASSWORD" "ref" "postgresLogin") -}}
{{- end -}}
{{- $needsRedis := has .svc.name (include "continuo.redis.clientComponents" .root | fromJsonArray) -}}
{{- if $needsRedis -}}
{{- $list = append $list (dict "name" "REDIS_PASSWORD" "ref" (ternary "redisLogin" "redis" (eq (include "continuo.redis.mode" .root) "perComponent"))) -}}
{{- end -}}
{{- range $secret := (.svc.secretEnv | default (list)) -}}
{{- if not (or (and $needsS3 (has $secret.name (list "AWS_ACCESS_KEY_ID" "AWS_SECRET_ACCESS_KEY"))) (and $needsPostgres (eq $secret.name "POSTGRES_PASSWORD")) (and $needsRedis (eq $secret.name "REDIS_PASSWORD"))) -}}
{{- $list = append $list (dict "name" $secret.name "ref" $secret.ref) -}}
{{- end -}}
{{- end -}}
{{- toJson $list -}}
{{- end -}}

{{/* The company-file credentials of a component that "continuo.credentialList"
     does not name, sorted: each still reaches the component as <VAR>_FILE.
     JSON list of variable names. */}}
{{- define "continuo.credentialExtraFiles" -}}
{{- $listed := list -}}
{{- range $c := (include "continuo.credentialList" . | fromJsonArray) -}}
{{- $listed = append $listed $c.name -}}
{{- end -}}
{{- $extra := list -}}
{{- range $name, $_ := (get (include "continuo.credentialFiles" .root | fromJson) .svc.name | default dict) -}}
{{- if not (has $name $listed) -}}{{- $extra = append $extra $name -}}{{- end -}}
{{- end -}}
{{- toJson $extra -}}
{{- end -}}

{{/* Sources of the pod's projected continuo-credentials volume, as YAML list
     items with no indentation: one `secret` source per Secret, with an item per
     credential the pod reads as a file from it (path = the variable's name).
     Covers the main container's credentials, the Postgres and Redis
     passwords among them, which wait-for-migrations and wait-for-redis read
     too. Empty when the pod
     reads no credential file from a Secret.
     Call: include "continuo.credentialProjection" (dict "root" $ "svc" $svc) */}}
{{- define "continuo.credentialProjection" -}}
{{- $root := .root -}}
{{- $svc := .svc -}}
{{- $wanted := include "continuo.credentialList" . | fromJsonArray -}}
{{- $seen := dict -}}
{{- $order := list -}}
{{- $bySecret := dict -}}
{{- range $c := $wanted -}}
{{- $source := include "continuo.credentialSource" (dict "root" $root "svc" $svc "name" $c.name "ref" $c.ref) -}}
{{- if and (eq $source "file") (not (hasKey $seen $c.name)) -}}
{{- $_ := set $seen $c.name true -}}
{{- $secret := include "continuo.secretName" (dict "root" $root "ref" $c.ref "svc" $svc) -}}
{{- if not (hasKey $bySecret $secret) -}}
{{- $order = append $order $secret -}}
{{- $_ := set $bySecret $secret (list) -}}
{{- end -}}
{{- $_ := set $bySecret $secret (append (get $bySecret $secret) (dict "key" (include "continuo.secretKey" (dict "root" $root "ref" $c.ref "svc" $svc)) "path" $c.name)) -}}
{{- end -}}
{{- end -}}
{{- range $secret := $order }}
- secret:
    name: {{ $secret | quote }}
    items:
      {{- range $item := get $bySecret $secret }}
      - key: {{ $item.key | quote }}
        path: {{ $item.path | quote }}
      {{- end }}
{{- end }}
{{- end -}}

{{- /* The Job ServiceAccount: the one every Job pod runs under, which the
     worker names in each Job it creates (JOB_SERVICE_ACCOUNT), with its annotations and the
     pull secrets it carries (execution.jobServiceAccount.imagePullSecrets when
     set, else the top-level imagePullSecrets). The name defaults to
     continuo-job, so an upgrade whose stored values predate the key
     (--reuse-values) still names the account the chart creates. The name may
     be neither the namespace's default ServiceAccount nor an enabled
     component's: the chart creates the Job ServiceAccount itself, so either
     would be a second ServiceAccount of one name, and a component's would
     share that component's RoleBinding. */}}
{{- define "continuo.execution.jobServiceAccount" -}}
{{- $cfg := dig "jobServiceAccount" dict (.Values.execution | default dict) | default dict -}}
{{- $name := $cfg.name | default "continuo-job" -}}
{{- if eq $name "default" -}}
{{- fail "execution.jobServiceAccount.name=\"default\" names the namespace's default ServiceAccount, which the chart cannot create: choose a name of its own (unset is continuo-job)" -}}
{{- end -}}
{{- range $svc := .Values.components -}}
{{- if and $svc.enabled (eq $svc.name $name) -}}
{{- fail (printf "execution.jobServiceAccount.name=%q is the ServiceAccount of the %s component: Job pods would share its RoleBinding and the chart would render two ServiceAccounts of one name. Choose a name no component uses (unset is continuo-job)" $name $svc.name) -}}
{{- end -}}
{{- end -}}
{{- $pullSecrets := .Values.imagePullSecrets | default list -}}
{{- if hasKey $cfg "imagePullSecrets" -}}
{{- $pullSecrets = $cfg.imagePullSecrets | default list -}}
{{- end -}}
{{- dict "name" $name "annotations" ($cfg.annotations | default dict) "imagePullSecrets" $pullSecrets | toJson -}}
{{- end -}}

{{- /* Dex's full config. Takes the client secret as a parameter so the
       deployment can hash the config with a placeholder (the generated
       secret differs between renders). */ -}}
{{- define "continuo.dex.config" -}}
{{- $root := .root -}}
issuer: {{ include "continuo.auth.issuerUrl" $root }}
storage:
  type: memory
web:
  http: 0.0.0.0:5556
oauth2:
  skipApprovalScreen: true
  # Lets a user exchange the demo password for an ID token with one curl
  # (grant_type=password), used as an API bearer token by the tutorial.
  passwordConnector: local
expiry:
  # The ui keeps its own server-side session, so this bounds only how long an
  # ID token used as an API bearer stays valid.
  idTokens: 1h
staticClients:
  - id: continuo-ui
    name: Continuo UI
    redirectURIs:
      - {{ printf "%s/auth/callback" ($root.Values.auth.publicUrl | trimSuffix "/") | quote }}
    secret: {{ .clientSecret | quote }}
enablePasswordDB: true
staticPasswords:
  - email: {{ $root.Values.dex.demoUser.email | quote }}
    hash: {{ $root.Values.dex.demoUser.passwordHash | quote }}
    username: {{ $root.Values.dex.demoUser.username | quote }}
    userID: {{ $root.Values.dex.demoUser.userID | quote }}
{{- end -}}

{{/*
The components that serve /metrics on the metrics port: every Go component and
topology-controller. scripts/install-test/assert-metrics.py pins this list to
the components whose source imports pkg/metrics (Go) or prometheus_client
(Python).
*/ -}}
{{- define "continuo.metrics.components" -}}
["run-controller","catalog","execution-controller","release-controller","remediation","agent-remediation","agent-chat","dead-letter-controller","egress-proxy","topology-controller","worker"]
{{- end -}}

{{/*
The port every component in continuo.metrics.components serves /metrics on (default
9464, also when the metrics block is absent from stored values). Rendering fails
when it equals a component's httpPort or grpcPort, which that component could then
not bind, or, with the egress proxy rendered, the proxy's listen port (3128) or
health port (8093).
*/ -}}
{{- define "continuo.metrics.port" -}}
{{- $m := .Values.metrics | default dict -}}
{{- $port := $m.port | default 9464 | int -}}
{{- range $svc := .Values.components -}}
{{- if or (eq (int (default 0 $svc.httpPort)) $port) (eq (int (default 0 $svc.grpcPort)) $port) -}}
{{- fail (printf "metrics.port %d is component %s's httpPort or grpcPort; choose a free port" $port $svc.name) -}}
{{- end -}}
{{- end -}}
{{- if eq $port (include "continuo.worker.port" . | int) -}}
{{- fail (printf "metrics.port %d is execution-controller's worker port (worker.port); choose a free port" $port) -}}
{{- end -}}
{{- if eq $port (include "continuo.execution.internalPort" . | int) -}}
{{- fail (printf "metrics.port %d is execution-controller's internal port (execution.internalGrpcPort); choose a free port" $port) -}}
{{- end -}}
{{- if and (eq (include "continuo.egress.proxyEnabled" .) "true") (has $port (list 3128 8093)) -}}
{{- fail (printf "metrics.port %d is egress-proxy's proxy or health port; choose a free port" $port) -}}
{{- end -}}
{{- $port -}}
{{- end -}}

{{/*
The admission cap execution-controller enforces. A release without an
execution block (for example after helm upgrade --reuse-values) gets the
default; a value below 1 fails the render.
*/ -}}
{{- define "continuo.execution.maxConcurrentJobs" -}}
{{- $e := .Values.execution | default dict -}}
{{- $n := 50 -}}
{{- if hasKey $e "maxConcurrentJobs" -}}{{- $n = int $e.maxConcurrentJobs -}}{{- end -}}
{{- if lt $n 1 -}}
{{- fail (printf "execution.maxConcurrentJobs=%v must be a whole number of at least 1" $e.maxConcurrentJobs) -}}
{{- end -}}
{{- $n -}}
{{- end -}}

{{/*
TENANT_JOB_SHARES for the shared ConfigMap: execution.tenantJobShares, each
tenant's Job share, as a JSON object of tenant to share. A release without an
execution block, or without the key (helm upgrade --reuse-values), names no
share ({}); a share below 1 fails the render, as values.schema.json does.
*/ -}}
{{- define "continuo.execution.tenantJobShares" -}}
{{- $e := .Values.execution | default dict -}}
{{- $shares := $e.tenantJobShares | default dict -}}
{{- range $tenant, $share := $shares -}}
{{- if lt (int $share) 1 -}}
{{- fail (printf "execution.tenantJobShares.%s=%v must be a whole number of at least 1" $tenant $share) -}}
{{- end -}}
{{- end -}}
{{- toJson $shares -}}
{{- end -}}

{{/*
The tenants' quotas on execution-controller's worker port for the shared
ConfigMap, as a JSON object: execution.tenantQuotas's fileStreams,
fileBytesPerSecond and outputBytesPerSecond (TENANT_FILE_STREAMS,
TENANT_FILE_BYTES_PER_SECOND, TENANT_OUTPUT_BYTES_PER_SECOND) and tenants
(TENANT_QUOTAS, JSON). A release without an execution block, or without the
key (helm upgrade --reuse-values), gets execution-controller's defaults; a
value below its minimum or above 2147483647 fails the render, as
values.schema.json does.
*/ -}}
{{- define "continuo.execution.tenantQuotas" -}}
{{- $e := .Values.execution | default dict -}}
{{- $q := $e.tenantQuotas | default dict -}}
{{- $mins := dict "fileStreams" 1 "fileBytesPerSecond" 1048576 "outputBytesPerSecond" 16384 -}}
{{- $max := 2147483647 -}}
{{- $out := dict "fileStreams" 16 "fileBytesPerSecond" 1073741824 "outputBytesPerSecond" 67108864 -}}
{{- range $key, $min := $mins -}}
{{- if hasKey $q $key -}}
{{- $raw := get $q $key -}}
{{- if or (ne (float64 $raw) (float64 (int64 $raw))) (lt (int64 $raw) (int64 $min)) (gt (int64 $raw) (int64 $max)) -}}
{{- fail (printf "execution.tenantQuotas.%s=%v must be a whole number from %d to %d" $key $raw $min $max) -}}
{{- end -}}
{{- $_ := set $out $key (int64 $raw) -}}
{{- end -}}
{{- end -}}
{{- $tenants := $q.tenants | default dict -}}
{{- range $tenant, $own := $tenants -}}
{{- range $key, $min := $mins -}}
{{- if hasKey $own $key -}}
{{- $raw := get $own $key -}}
{{- if or (ne (float64 $raw) (float64 (int64 $raw))) (lt (int64 $raw) (int64 $min)) (gt (int64 $raw) (int64 $max)) -}}
{{- fail (printf "execution.tenantQuotas.tenants.%s.%s=%v must be a whole number from %d to %d" $tenant $key $raw $min $max) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- $_ := set $out "tenants" $tenants -}}
{{- toJson $out -}}
{{- end -}}

{{/*
JOB_START_TIMEOUT_SECONDS for the shared ConfigMap: execution.startTimeoutMinutes
in seconds. A release without an execution block, or without the key (helm
upgrade --reuse-values), gets 15 minutes; a value outside
1-120 fails the render.
*/ -}}
{{- define "continuo.execution.startTimeoutSeconds" -}}
{{- $e := .Values.execution | default dict -}}
{{- $m := 15 -}}
{{- if hasKey $e "startTimeoutMinutes" -}}{{- $m = int $e.startTimeoutMinutes -}}{{- end -}}
{{- if or (lt $m 1) (gt $m 120) -}}
{{- fail (printf "execution.startTimeoutMinutes=%v must be a whole number of minutes from 1 to 120" $e.startTimeoutMinutes) -}}
{{- end -}}
{{- mul $m 60 -}}
{{- end -}}

{{/*
JOB_TTL_SECONDS for the shared ConfigMap: execution.jobTTLMinutes in seconds,
how long a finished Job the worker ran and its pod stay once
execution-controller stored its exit record, before the worker deletes them.
A release without an execution block, or
without the key (helm upgrade --reuse-values), gets 30 minutes; a value
outside 1-10080 fails the render.
*/ -}}
{{- define "continuo.execution.jobTTLSeconds" -}}
{{- $e := .Values.execution | default dict -}}
{{- $m := 30 -}}
{{- if hasKey $e "jobTTLMinutes" -}}{{- $m = int $e.jobTTLMinutes -}}{{- end -}}
{{- if or (lt $m 1) (gt $m 10080) -}}
{{- fail (printf "execution.jobTTLMinutes=%v must be a whole number of minutes from 1 to 10080" $e.jobTTLMinutes) -}}
{{- end -}}
{{- mul $m 60 -}}
{{- end -}}

{{/*
TASK_MAX_RETRIES for the shared ConfigMap: runs.taskMaxRetries. A release
without a runs block, or without the key (for example after helm upgrade
--reuse-values), gets 2; a value outside 0-10 fails the render.
*/ -}}
{{- define "continuo.runs.taskMaxRetries" -}}
{{- $r := .Values.runs | default dict -}}
{{- $n := 2 -}}
{{- if hasKey $r "taskMaxRetries" -}}{{- $n = int $r.taskMaxRetries -}}{{- end -}}
{{- if or (lt $n 0) (gt $n 10) -}}
{{- fail (printf "runs.taskMaxRetries=%v must be a whole number from 0 to 10" $r.taskMaxRetries) -}}
{{- end -}}
{{- $n -}}
{{- end -}}

{{/*
TASK_TIMEOUT_SECONDS for the shared ConfigMap: runs.taskTimeoutHours in
seconds. A release without a runs block, or without the key, gets 24 hours; a
value outside 1-168 fails the render.
*/ -}}
{{- define "continuo.runs.taskTimeoutSeconds" -}}
{{- $r := .Values.runs | default dict -}}
{{- $h := 24 -}}
{{- if hasKey $r "taskTimeoutHours" -}}{{- $h = int $r.taskTimeoutHours -}}{{- end -}}
{{- if or (lt $h 1) (gt $h 168) -}}
{{- fail (printf "runs.taskTimeoutHours=%v must be a whole number of hours from 1 to 168" $r.taskTimeoutHours) -}}
{{- end -}}
{{- mul $h 3600 -}}
{{- end -}}

{{/*
CATALOG_BACKUP_ENABLED for the shared ConfigMap: "true" or "false" from
catalog.backup.enabled. A release without a catalog block, or without the key
(for example after helm upgrade --reuse-values), gets true; a value that is not
a boolean fails the render.
*/ -}}
{{- define "continuo.catalog.backup.enabled" -}}
{{- $b := (.Values.catalog | default dict).backup | default dict -}}
{{- $e := true -}}
{{- if hasKey $b "enabled" -}}{{- $e = $b.enabled -}}{{- end -}}
{{- if not (kindIs "bool" $e) -}}
{{- fail (printf "catalog.backup.enabled=%v must be true or false" $e) -}}
{{- end -}}
{{- $e -}}
{{- end -}}

{{/*
CATALOG_BACKUP_SCHEDULE for the shared ConfigMap: catalog.backup.schedule. A
release without a catalog block, or without the key, gets "0 2 * * *"; a value
that is neither five space-separated fields nor an @ descriptor (@daily,
@every 6h) fails the render. catalog's own cron parser has the last word at
startup.
*/ -}}
{{- define "continuo.catalog.backup.schedule" -}}
{{- $b := (.Values.catalog | default dict).backup | default dict -}}
{{- $s := "0 2 * * *" -}}
{{- if hasKey $b "schedule" -}}{{- $s = $b.schedule -}}{{- end -}}
{{- if not (kindIs "string" $s) -}}
{{- fail (printf "catalog.backup.schedule=%v must be a string: a five-field cron or an @ descriptor such as @daily" $s) -}}
{{- else if not (regexMatch `^\s*(@\S+(\s+\S+)?|\S+(\s+\S+){4})\s*$` $s) -}}
{{- fail (printf "catalog.backup.schedule=%q must be a five-field cron or an @ descriptor such as @daily or @every 6h" $s) -}}
{{- end -}}
{{- $s -}}
{{- end -}}

{{/*
CATALOG_BACKUP_KEEP for the shared ConfigMap: catalog.backup.keep. A release
without a catalog block, or without the key, gets 7; a value below 1 fails the
render.
*/ -}}
{{- define "continuo.catalog.backup.keep" -}}
{{- $b := (.Values.catalog | default dict).backup | default dict -}}
{{- $n := 7 -}}
{{- if hasKey $b "keep" -}}{{- $n = int $b.keep -}}{{- end -}}
{{- if lt $n 1 -}}
{{- fail (printf "catalog.backup.keep=%v must be a whole number of at least 1" $b.keep) -}}
{{- end -}}
{{- $n -}}
{{- end -}}

{{/*
A whole number from .min up to .max (no upper bound when .max is absent), as an
integer. Call: include "continuo.wholeNumber" (dict "key" "catalog.x" "value" $v
"min" 0 "rule" "from 0 up"). A string, a fraction or a number outside the range
fails the render naming .key, with the schema check skipped as well as with it.
*/ -}}
{{- define "continuo.wholeNumber" -}}
{{- $v := .value -}}
{{- if not (or (kindIs "float64" $v) (kindIs "int" $v) (kindIs "int64" $v)) -}}
{{- fail (printf "%s=%v must be a whole number %s" .key $v .rule) -}}
{{- end -}}
{{- $f := float64 $v -}}
{{- if or (ne $f (floor $f)) (lt $f (float64 .min)) (and (hasKey . "max") (gt $f (float64 .max))) -}}
{{- fail (printf "%s=%v must be a whole number %s" .key $v .rule) -}}
{{- end -}}
{{- int64 $v -}}
{{- end -}}

{{/*
The warehouse servers entry of the published contracts, as JSON {host, port,
database}, from contracts.publish.server. A release without a contracts block
gets no host, port 0 and validation.warehouseDatabase. A host that is blank
after trimming is no host. The port is a whole number from 0 to 65535, and with
a host set from 1. The database is the value, trimmed, or else
validation.warehouseDatabase, trimmed, and with a host set it must not be
blank. Each failure names its key. catalog repeats these checks at startup.
*/ -}}
{{- define "continuo.contracts.server" -}}
{{- $s := dig "publish" "server" (dict) (.Values.contracts | default (dict)) -}}
{{- $host := dig "host" "" $s -}}
{{- if not (kindIs "string" $host) -}}
{{- fail (printf "contracts.publish.server.host=%v must be a string" $host) -}}
{{- end -}}
{{- $host = trim $host -}}
{{- $database := dig "database" "" $s -}}
{{- if not (kindIs "string" $database) -}}
{{- fail (printf "contracts.publish.server.database=%v must be a string" $database) -}}
{{- end -}}
{{- $database = trim $database | default (.Values.validation.warehouseDatabase | default "" | toString | trim) -}}
{{- $port := include "continuo.wholeNumber" (dict "key" "contracts.publish.server.port" "value" (dig "port" 0 $s) "min" 0 "max" 65535 "rule" "from 0 to 65535 (from 1 when contracts.publish.server.host is set)") | int -}}
{{- if $host -}}
{{- if lt $port 1 -}}
{{- fail (printf "contracts.publish.server.port=%d must be a whole number from 1 to 65535 when contracts.publish.server.host is set: it is the port of the warehouse that the published contracts name" $port) -}}
{{- end -}}
{{- if not $database -}}
{{- fail "contracts.publish.server.database is blank and so is validation.warehouseDatabase: contracts.publish.server.host is set, so the published contracts need the warehouse database to name" -}}
{{- end -}}
{{- end -}}
{{- dict "host" $host "port" $port "database" $database | toJson -}}
{{- end -}}

{{/*
ONTOLOGY_ENABLED for the shared ConfigMap: "true" or "false". A release without
a contracts.ontology block (for example after helm upgrade --reuse-values)
renders "false"; the schema refuses a non-boolean value.
*/ -}}
{{- define "continuo.ontology.enabled" -}}
{{- $o := (.Values.contracts | default dict).ontology | default dict -}}
{{- if and (hasKey $o "enabled") $o.enabled -}}true{{- else -}}false{{- end -}}
{{- end -}}

{{/*
ONTOLOGY_BASE_URL for the shared ConfigMap: contracts.ontology.baseUrl, empty
when the release has no such key. The schema holds the value to what catalog
accepts at startup: empty, or an absolute http or https URL with a host name, no
credentials, no query, no fragment and no whitespace.
*/ -}}
{{- define "continuo.ontology.baseUrl" -}}
{{- $o := (.Values.contracts | default dict).ontology | default dict -}}
{{- dig "baseUrl" "" $o -}}
{{- end -}}

{{/*
CONTRACT_HISTORY_RETENTION_DAYS for the shared ConfigMap:
catalog.contractHistory.retentionDays. A release without a catalog block, or
without the key, gets 0, which keeps every version; a value that is not a whole
number from 0 to 36500 (100 years, the most catalog's retention can hold) fails
the render.
*/ -}}
{{- define "continuo.catalog.contractHistory.retentionDays" -}}
{{- $h := (.Values.catalog | default dict).contractHistory | default dict -}}
{{- include "continuo.wholeNumber" (dict "key" "catalog.contractHistory.retentionDays" "value" (dig "retentionDays" 0 $h) "min" 0 "max" 36500 "rule" "from 0 to 36500") -}}
{{- end -}}

{{/*
AGENT_REMEDIATION_APPROVE_BEFORE_CHECK for the shared ConfigMap: "true" or
"false", from agentRemediation.approveBeforeCheck. A release without the key
(for example after helm upgrade --reuse-values) renders "false"; the schema
refuses a non-boolean value.
*/ -}}
{{- define "continuo.agentRemediation.approveBeforeCheck" -}}
{{- $a := .Values.agentRemediation | default dict -}}
{{- if and (hasKey $a "approveBeforeCheck") $a.approveBeforeCheck -}}true{{- else -}}false{{- end -}}
{{- end -}}

{{/*
MAINTENANCE_ENABLED for the shared ConfigMap: "true" or "false". A release
without a maintenance block (for example after helm upgrade --reuse-values)
renders "false"; the schema refuses a non-boolean value.
*/ -}}
{{- define "continuo.maintenance.enabled" -}}
{{- $m := .Values.maintenance | default dict -}}
{{- if and (hasKey $m "enabled") $m.enabled -}}true{{- else -}}false{{- end -}}
{{- end -}}

{{/*
Whether the metrics pods carry prometheus.io annotations: true unless
metrics.podAnnotations is set to false.
*/ -}}
{{- define "continuo.metrics.podAnnotations" -}}
{{- $m := .Values.metrics | default dict -}}
{{- if hasKey $m "podAnnotations" -}}{{ $m.podAnnotations }}{{- else -}}true{{- end -}}
{{- end -}}

{{/*
The worker connection's Secrets. The worker PKI Secret holds the worker
certificate authority (ca.crt, ca.key), execution-controller's certificate for
its worker port (tls.crt, tls.key) and the standing registration token (token);
execution-controller mounts it at WORKER_PKI_DIR. The registration Secret holds
the token and ca.crt, the worker reads it by name. The identity Secret is where
the worker keeps its own key and certificate. worker.pki.existingSecret and
worker.registration.existingSecret name Secrets of the operator's own instead
of the first two.
*/}}
{{/*
The worker block's settings, each with the default values.yaml gives it, so a
release upgraded with --reuse-values from a chart that had no worker block
(its stored values hold no worker key) still renders.
*/}}
{{- define "continuo.worker.port" -}}
{{- dig "port" 50057 (.Values.worker | default dict) -}}
{{- end -}}

{{/*
execution-controller's internal port, which the ui reads, with the default
values.yaml gives it, so a release upgraded with --reuse-values from a chart
that had no such value still renders. It fails the render when it is the
worker port.
*/}}
{{- define "continuo.execution.internalPort" -}}
{{- $port := dig "internalGrpcPort" 50058 (.Values.execution | default dict) | int -}}
{{- if eq $port (include "continuo.worker.port" . | int) -}}
{{- fail (printf "execution.internalGrpcPort %d is execution-controller's worker port (worker.port); choose a free port" $port) -}}
{{- end -}}
{{- $port -}}
{{- end -}}

{{- define "continuo.worker.id" -}}
{{- dig "id" "worker" (.Values.worker | default dict) -}}
{{- end -}}

{{- define "continuo.worker.jobCapacity" -}}
{{- dig "jobCapacity" 50 (.Values.worker | default dict) -}}
{{- end -}}

{{- define "continuo.worker.pkiExistingSecret" -}}
{{- dig "pki" "existingSecret" "" (.Values.worker | default dict) -}}
{{- end -}}

{{- define "continuo.worker.registrationExistingSecret" -}}
{{- dig "registration" "existingSecret" "" (.Values.worker | default dict) -}}
{{- end -}}

{{- define "continuo.worker.pkiSecretName" -}}
{{- with include "continuo.worker.pkiExistingSecret" . -}}
{{- . -}}
{{- else -}}
{{- include "continuo.worker.secretName" (dict "root" . "suffix" "worker-pki") -}}
{{- end -}}
{{- end -}}

{{- define "continuo.worker.registrationSecretName" -}}
{{- with include "continuo.worker.registrationExistingSecret" . -}}
{{- . -}}
{{- else -}}
{{- include "continuo.worker.secretName" (dict "root" . "suffix" "worker-registration") -}}
{{- end -}}
{{- end -}}

{{- define "continuo.worker.identitySecretName" -}}
{{- include "continuo.worker.secretName" (dict "root" . "suffix" "worker-identity") -}}
{{- end -}}

{{/* The ConfigMap the worker reads the customer's policy file from
     (WORKER_POLICY_CONFIGMAP), <fullname>-worker-policy. */}}
{{- define "continuo.worker.policyConfigMapName" -}}
{{- include "continuo.worker.secretName" (dict "root" . "suffix" "worker-policy") -}}
{{- end -}}

{{/* The worker's settings ConfigMap (WORKER_SETTINGS_CONFIGMAP), whose key
     paused is the customer's pause switch, <fullname>-worker-settings. */}}
{{- define "continuo.worker.settingsConfigMapName" -}}
{{- include "continuo.worker.secretName" (dict "root" . "suffix" "worker-settings") -}}
{{- end -}}

{{/* The customer's policy file (worker.policy), as YAML. An operator's file
     is written as it is set, whole: Helm would merge a default map of roles
     into it. Unset or null, it is the starting file: each role of
     files/worker-policy.yaml goes to every repository of
     WORKER_ALLOWED_IMAGES (continuo.worker.allowedImages), with the
     commands that file lists for the role. */}}
{{- define "continuo.worker.policy" -}}
{{- $set := dig "policy" dict (.Values.worker | default dict) -}}
{{- if $set -}}
{{- toYaml $set -}}
{{- else -}}
{{- $start := .Files.Get "files/worker-policy.yaml" | fromYaml -}}
{{- $repos := splitList "," (include "continuo.worker.allowedImages" .) -}}
{{- $roles := dict -}}
{{- range $role, $commands := $start.roles -}}
{{- $entries := list -}}
{{- range $repos -}}
{{- $entries = append $entries (dict "image" . "commands" $commands) -}}
{{- end -}}
{{- $_ := set $roles $role $entries -}}
{{- end -}}
{{- toYaml (dict "roles" $roles) -}}
{{- end -}}
{{- end -}}

{{/*
<fullname>-<suffix>, with the fullname cut so the whole name fits 63
characters and the suffix stays whole: the worker's Secrets keep distinct
names however long the fullname is.
*/}}
{{- define "continuo.worker.secretName" -}}
{{- $base := include "continuo.fullname" .root | trunc (int (sub 62 (len .suffix))) | trimSuffix "-" -}}
{{- printf "%s-%s" $base .suffix -}}
{{- end -}}

{{/*
The port of the worker's health server (HTTP_PORT): 8097, or 8098 when the
metrics port is 8097, so the worker's two listeners never collide.
*/}}
{{- define "continuo.worker.httpPort" -}}
{{- if eq (include "continuo.metrics.port" . | int) 8097 }}8098{{ else }}8097{{ end -}}
{{- end -}}

{{/*
The port of the worker's file port (WORKER_FILE_PORT), where the stage steps
of its Jobs read and write files: 8099, or 8100 when the metrics port is 8099,
so it never collides with the worker's health server (8097 or 8098) or its
metrics port.
*/}}
{{- define "continuo.worker.filePort" -}}
{{- if eq (include "continuo.metrics.port" . | int) 8099 }}8100{{ else }}8099{{ end -}}
{{- end -}}

{{/*
The worker's file settings (worker.files), each with the default values.yaml
gives it, so a release upgraded with --reuse-values from a chart that had no
such block still renders.
*/}}
{{- define "continuo.worker.fileCacheBytes" -}}
{{- dig "files" "cacheBytes" 2147483648 (.Values.worker | default dict) | int64 -}}
{{- end -}}

{{- define "continuo.worker.fileBufferBytes" -}}
{{- dig "files" "bufferBytes" 1073741824 (.Values.worker | default dict) | int64 -}}
{{- end -}}

{{- define "continuo.worker.fileStreams" -}}
{{- dig "files" "streams" 8 (.Values.worker | default dict) | int -}}
{{- end -}}

{{/* The pattern a repository the worker allows must match: a registry host,
     a host and a path, or a Docker Hub namespace, the worker's own grammar
     (worker/domain/imageref.ValidRepository). values.schema.json holds the same
     pattern for worker.recipes.allowedImages, and a test of the worker holds
     both to the worker's check. */}}
{{- define "continuo.worker.repositoryPattern" -}}
^(?:(?:[a-zA-Z0-9](?:[a-zA-Z0-9-]*[a-zA-Z0-9])?(?:\.[a-zA-Z0-9](?:[a-zA-Z0-9-]*[a-zA-Z0-9])?)+(?::[0-9]+)?|[a-zA-Z0-9](?:[a-zA-Z0-9-]*[a-zA-Z0-9])?:[0-9]+|[Ll][Oo][Cc][Aa][Ll][Hh][Oo][Ss][Tt])(?:/[a-z0-9]+(?:(?:[._]|__|-+)[a-z0-9]+)*)*|[a-z0-9]+(?:(?:[._]|__|-+)[a-z0-9]+)*|[a-z0-9]+(?:(?:_|__|-+)[a-z0-9]+)*(?:/[a-z0-9]+(?:(?:[._]|__|-+)[a-z0-9]+)*)+)/?$
{{- end -}}

{{/* The repositories a recipe's images may come from (WORKER_ALLOWED_IMAGES):
     continuo's own, <global.imageRegistry>/<global.imageRepositoryPrefix>
     (the prefix alone, a Docker Hub namespace, with no registry), the team
     image prefix (global.teamImagePrefix; Docker Hub's library when empty,
     where a bare project name lies), then worker.recipes.allowedImages,
     comma-separated. An entry the worker would refuse fails the render,
     naming where it came from. */}}
{{- define "continuo.worker.allowedImages" -}}
{{- $own := .Values.global.imageRepositoryPrefix -}}
{{- if .Values.global.imageRegistry -}}
{{- $own = printf "%s/%s" .Values.global.imageRegistry .Values.global.imageRepositoryPrefix -}}
{{- end -}}
{{- $team := .Values.global.teamImagePrefix | default "docker.io/library" -}}
{{- $pattern := include "continuo.worker.repositoryPattern" . -}}
{{- if not (regexMatch $pattern $own) -}}
{{- fail (printf "global.imageRegistry and global.imageRepositoryPrefix make %q, which the worker cannot allow as the repository of continuo's own images: expected a registry host and a path, or a Docker Hub namespace" $own) -}}
{{- end -}}
{{- if not (regexMatch $pattern $team) -}}
{{- fail (printf "global.teamImagePrefix=%q is a repository the worker cannot allow the team images from: expected a registry host, a host and a path, or a Docker Hub namespace" $team) -}}
{{- end -}}
{{- $extra := dig "recipes" "allowedImages" list (.Values.worker | default dict) -}}
{{- join "," (concat (list $own $team) $extra | uniq) -}}
{{- end -}}

{{/* WORKER_MAX_DEADLINE_SECONDS: worker.recipes.maxDeadlineSeconds. A cap
     below execution.startTimeoutMinutes plus runs.taskTimeoutHours fails the
     render: every release check Job, and every task whose node declares no
     timeout, gets that deadline, so the worker would refuse them all
     deadline_over_cap. */}}
{{- define "continuo.worker.maxDeadlineSeconds" -}}
{{- $cap := dig "recipes" "maxDeadlineSeconds" 612000 (.Values.worker | default dict) | int -}}
{{- $needed := add (include "continuo.execution.startTimeoutSeconds" . | int) (include "continuo.runs.taskTimeoutSeconds" . | int) -}}
{{- if lt $cap $needed -}}
{{- fail (printf "worker.recipes.maxDeadlineSeconds=%d is below the deadline continuo gives every release check Job and every task whose node declares no timeout, execution.startTimeoutMinutes plus runs.taskTimeoutHours, %d seconds: the worker would refuse them all deadline_over_cap" $cap $needed) -}}
{{- end -}}
{{- $cap -}}
{{- end -}}

{{/* WORKER_SCRATCH_SIZE_LIMIT: worker.recipes.scratchSizeLimit, a whole
     number of Mi, Gi or Ti. A size outside 64Mi to 1Ti fails the render: the
     worker refuses to start with one (worker/config's
     TestTheChartsScratchSizeLimitIsTheWorkers holds the two ranges equal). */}}
{{- define "continuo.worker.scratchSizeLimit" -}}
{{- $limit := dig "recipes" "scratchSizeLimit" "10Gi" (.Values.worker | default dict) -}}
{{- $n := regexReplaceAll "(Mi|Gi|Ti)$" $limit "" | int -}}
{{- $mi := $n -}}
{{- if hasSuffix "Gi" $limit }}{{ $mi = mul $n 1024 }}{{ end -}}
{{- if hasSuffix "Ti" $limit }}{{ $mi = mul $n 1048576 }}{{ end -}}
{{- if or (lt $mi 64) (gt $mi 1048576) -}}
{{- fail (printf "worker.recipes.scratchSizeLimit=%q is outside 64Mi to 1Ti" $limit) -}}
{{- end -}}
{{- $limit -}}
{{- end -}}

{{- define "continuo.worker.fileDiskSizeLimit" -}}
{{- dig "files" "diskSizeLimit" "6Gi" (.Values.worker | default dict) -}}
{{- end -}}

{{/* The folder execution-controller reads the worker PKI from. */}}
{{- define "continuo.worker.pkiDir" -}}/etc/continuo/worker-pki{{- end -}}

{{/*
The worker PKI the chart keeps, as the data of its Secret (base64 values): the
live Secret's when it exists, so an upgrade keeps the authority, the
certificate and the token; otherwise generated once. execution-controller's
certificate names its Service in the release's namespace. `helm template`
cannot read the live Secret and shows a fresh set.
*/}}
{{- define "continuo.worker.pkiData" -}}
{{- $name := include "continuo.worker.pkiSecretName" . -}}
{{- $live := lookup "v1" "Secret" .Release.Namespace $name -}}
{{- $keys := list "ca.crt" "ca.key" "tls.crt" "tls.key" "token" -}}
{{- $complete := false -}}
{{- if and $live $live.data -}}
{{- $complete = true -}}
{{- range $keys }}{{ if not (hasKey $live.data .) }}{{ $complete = false }}{{ end }}{{ end -}}
{{- end -}}
{{- if $complete -}}
{{- pick $live.data "ca.crt" "ca.key" "tls.crt" "tls.key" "token" | toJson -}}
{{- else -}}
{{- $ns := .Release.Namespace -}}
{{- $ca := genCA "continuo worker CA" 3650 -}}
{{- $names := list "execution-controller" (printf "execution-controller.%s" $ns) (printf "execution-controller.%s.svc" $ns) (printf "execution-controller.%s.svc.cluster.local" $ns) -}}
{{- $cert := genSignedCert "execution-controller" nil $names 3650 $ca -}}
{{- dict "ca.crt" ($ca.Cert | b64enc) "ca.key" ($ca.Key | b64enc) "tls.crt" ($cert.Cert | b64enc) "tls.key" ($cert.Key | b64enc) "token" (randAlphaNum 48 | b64enc) | toJson -}}
{{- end -}}
{{- end -}}

{{/*
Fails the render on worker settings it cannot honour: one of the two Secrets of
the operator's own without the other (the token and the certificate authority
must match in both, and the chart can neither copy them out of a Secret of the
operator's nor know them for one), and a components entry named worker, which
would collide with the worker the chart renders from the worker block.
*/}}
{{- define "continuo.worker.assert" -}}
{{- $pki := include "continuo.worker.pkiExistingSecret" . -}}
{{- $registration := include "continuo.worker.registrationExistingSecret" . -}}
{{- if and $pki (not $registration) -}}
{{- fail "worker.pki.existingSecret is set, but worker.registration.existingSecret is not: the worker reads its registration token and the worker certificate authority (token, ca.crt) from a Secret, and the chart cannot copy them out of a Secret of your own. Name that Secret in worker.registration.existingSecret." -}}
{{- end -}}
{{- if and $registration (not $pki) -}}
{{- fail "worker.registration.existingSecret is set, but worker.pki.existingSecret is not: execution-controller would check the worker's token against a token the chart generated, which cannot be the one in your Secret. Name your worker PKI Secret (ca.crt, ca.key, tls.crt, tls.key, token) in worker.pki.existingSecret too." -}}
{{- end -}}
{{- range .Values.components -}}
{{- if eq .name "worker" -}}
{{- fail "components[name=worker] collides with the worker Deployment the chart renders from the worker block: remove the components entry" -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{/*
"true" when the components list holds an enabled execution-controller: the
worker, its Secrets and its NetworkPolicy render only then, since the worker
has nothing to connect to otherwise.
*/}}
{{/* Fails the render when the chart records continuo's image digests (a
     published chart, or one a deploy pinned: files/image-digests.yaml) and an
     image a worker's Job runs (the validation runtime, continuo-dbt,
     s3-sidecar, and the worker's own image, which its stage steps and its
     start-up checks run) still renders by tag alone, since the worker refuses
     every such Job image_without_digest, and the admission policy every Job
     that runs one. The source tree's empty record names every image by tag,
     and renders. */}}
{{- define "continuo.worker.jobImagesPinned" -}}
{{- if eq (include "continuo.imageDigestsRecorded" .) "true" -}}
{{- if not .Values.global.imageRegistry -}}
{{- fail "global.imageRegistry is empty (side-loaded images), so continuo's images are named by tag alone, and the worker refuses every Job that runs one of them image_without_digest: push the images to a registry the cluster pulls from and set global.imageRegistry" -}}
{{- end -}}
{{- $validation := include "continuo.validation.image" . -}}
{{- if not (contains "@sha256:" $validation) -}}
{{- fail (printf "validation.imageTag=%q names the validation image %s by tag alone (this chart records a digest only for its default tag), and the worker refuses every Job that runs it image_without_digest: set validation.imageTag to \"<tag>@sha256:<digest>\", the digest your registry reports for that tag, or drop the override" (toString .Values.validation.imageTag) $validation) -}}
{{- end -}}
{{- range $name := list "dbt" "s3-sidecar" "worker" -}}
{{- $ref := include "continuo.image" (dict "root" $ "name" $name) -}}
{{- if not (contains "@sha256:" $ref) -}}
{{- fail (printf "global.imageTag=%q names continuo's image %s by tag alone (this chart records digests for another tag), and the worker refuses every Job that runs it image_without_digest: install the chart of that version, which records its digests, or drop the override" (toString $.Values.global.imageTag) $ref) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{- define "continuo.worker.enabled" -}}
{{- $on := false -}}
{{- range .Values.components }}{{ if and (eq .name "execution-controller") .enabled }}{{ $on = true }}{{ end }}{{ end -}}
{{- $on -}}
{{- end -}}

{{/* worker.secretRoles: each role's mapping gives one environment name once,
     under keys or under values, as the worker requires
     (worker/config/secret_roles.go): the schema cannot compare the two
     objects, so the render does, and an install never stops the worker at
     startup on a name given twice. */}}
{{- define "continuo.worker.assertSecretRolesNameEachEnvOnce" -}}
{{- range $project, $roles := (dig "secretRoles" dict (.Values.worker | default dict) | default dict) -}}
{{- range $role, $mapping := ($roles | default dict) -}}
{{- if kindIs "map" $mapping -}}
{{- range $env := keys (get $mapping "values" | default dict) | sortAlpha -}}
{{- if hasKey (get $mapping "keys" | default dict) $env -}}
{{- fail (printf "worker.secretRoles.%s.%s: %s is under both keys and values; give each environment name once" $project $role $env) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{/* worker.admissionPolicy.mode as on, off or auto. YAML reads an unquoted on
     and off as true and false, so those name on and off too. Any other value
     fails the render, which values.schema.json refuses first. */}}
{{- define "continuo.worker.admissionPolicyMode" -}}
{{- $mode := dig "admissionPolicy" "mode" "auto" (.Values.worker | default dict) | toString -}}
{{- if has $mode (list "on" "true") -}}
on
{{- else if has $mode (list "off" "false") -}}
off
{{- else if eq $mode "auto" -}}
auto
{{- else -}}
{{- fail (printf "worker.admissionPolicy.mode=%q is not auto, on or off" $mode) -}}
{{- end -}}
{{- end -}}

{{/* "true" when the cluster the chart renders for serves a
     ValidatingAdmissionPolicy: Kubernetes 1.30 or later, where
     admissionregistration.k8s.io/v1 serves it. helm install and upgrade read
     the cluster's version; helm template reads --kube-version. */}}
{{- define "continuo.worker.admissionPolicyServed" -}}
{{- semverCompare ">=1.30.0-0" .Capabilities.KubeVersion.Version -}}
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

{{/* "true" when the chart installs the worker's admission policy: the
     worker renders and worker.admissionPolicy.mode is on, or auto on a
     cluster that serves the policy with a chart that records continuo's
     image digests. on fails the render on a cluster that does not serve the
     policy. */}}
{{- define "continuo.worker.admissionPolicyInstalled" -}}
{{- $mode := include "continuo.worker.admissionPolicyMode" . -}}
{{- $served := eq (include "continuo.worker.admissionPolicyServed" .) "true" -}}
{{- if and (eq $mode "on") (not $served) -}}
{{- fail (printf "worker.admissionPolicy.mode is on, and the cluster runs Kubernetes %s, which serves no ValidatingAdmissionPolicy: the worker's admission policy needs Kubernetes 1.30 or later. Set the mode to auto, which leaves the policy out on this cluster, or to off." .Capabilities.KubeVersion.Version) -}}
{{- end -}}
{{- $recorded := eq (include "continuo.imageDigestsRecorded" .) "true" -}}
{{- and (eq (include "continuo.worker.enabled" .) "true") (or (eq $mode "on") (and (eq $mode "auto") $served $recorded)) -}}
{{- end -}}

{{/* "true" when the worker renders and worker.admissionPolicy.mode is auto,
     and the chart leaves the policy out, which the install notes say: on a
     cluster that does not serve the policy, or with a chart that names
     continuo's images by tag, whose own Jobs the policy would refuse. */}}
{{- define "continuo.worker.admissionPolicyLeftOut" -}}
{{- and (eq (include "continuo.worker.enabled" .) "true") (eq (include "continuo.worker.admissionPolicyMode" .) "auto") (ne (include "continuo.worker.admissionPolicyInstalled" .) "true") -}}
{{- end -}}

{{/* The name of the worker's admission policy and of its binding, both
     cluster-wide: <fullname>-worker-jobs.<namespace>, so the installs of two
     namespaces keep two policies. */}}
{{- define "continuo.worker.admissionPolicyName" -}}
{{- printf "%s.%s" (include "continuo.worker.secretName" (dict "root" . "suffix" "worker-jobs")) .Release.Namespace -}}
{{- end -}}

{{/* The Secrets worker.secretRoles maps for each project, as JSON: the
     Secret of each role it maps (warehouse, warehouse_verify, csv_source)
     and its api_secret list, each once, in name order. A project that maps
     no Secret is left out. */}}
{{- define "continuo.worker.secretsByProject" -}}
{{- $out := dict -}}
{{- range $project, $roles := (dig "secretRoles" dict (.Values.worker | default dict) | default dict) -}}
{{- $secrets := list -}}
{{- range $role, $mapping := ($roles | default dict) -}}
{{- if kindIs "map" $mapping -}}
{{- with get $mapping "secret" }}{{ $secrets = append $secrets (toString .) }}{{ end -}}
{{- else if kindIs "slice" $mapping -}}
{{- range $mapping }}{{ $secrets = append $secrets (toString .) }}{{ end -}}
{{- end -}}
{{- end -}}
{{- if $secrets -}}
{{- $_ := set $out $project ($secrets | uniq | sortAlpha) -}}
{{- end -}}
{{- end -}}
{{- $out | toJson -}}
{{- end -}}
