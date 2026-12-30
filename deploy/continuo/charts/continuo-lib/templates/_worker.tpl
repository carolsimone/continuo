{{- define "continuo.worker.id" -}}
{{- dig "id" "worker" (.Values.worker | default dict) -}}
{{- end -}}

{{- define "continuo.worker.jobCapacity" -}}
{{- dig "jobCapacity" 50 (.Values.worker | default dict) -}}
{{- end -}}

{{/* The request rate limit of the worker's Kubernetes client
     (WORKER_KUBE_CLIENT_QPS, WORKER_KUBE_CLIENT_BURST), with the defaults a
     release without the keys gets; a burst below the QPS fails the render,
     as the worker would refuse to start on it. */}}
{{- define "continuo.worker.kubeClientQPS" -}}
{{- dig "kubeClientQPS" 100 (.Values.worker | default dict) | int -}}
{{- end -}}

{{- define "continuo.worker.kubeClientBurst" -}}
{{- $qps := include "continuo.worker.kubeClientQPS" . | int -}}
{{- $burst := dig "kubeClientBurst" 200 (.Values.worker | default dict) | int -}}
{{- if lt $burst $qps -}}
{{- fail (printf "worker.kubeClientBurst (%d) is below worker.kubeClientQPS (%d): the burst must be at least the QPS" $burst $qps) -}}
{{- end -}}
{{- $burst -}}
{{- end -}}

{{/* The largest CPU (thousandths of a core) and memory (bytes) a Job size may
     name, 1000 cores and 64Ti, the worker's own (worker/config's
     TestTheChartsJobSizesAreTheWorkers holds them equal). */}}
{{- define "continuo.worker.jobQuantityMaximums" -}}
{"cpu": 1000000, "memory": 70368744177664}
{{- end -}}

{{/* One value of a Job size as a number: a CPU value in thousandths of a core,
     a memory value in bytes. Fails the render on a value that is not written as
     values.schema.json says, or is over its maximum
     (continuo.worker.jobQuantityMaximums).
     Call: include "continuo.worker.jobQuantity" (dict "resource" "cpu" "value" "500m" "setting" "worker.jobSizes.dbt.requests.cpu") */}}
{{- define "continuo.worker.jobQuantity" -}}
{{- $text := toString .value -}}
{{- $max := get (include "continuo.worker.jobQuantityMaximums" . | fromJson) .resource -}}
{{- $n := -1.0 -}}
{{- if eq .resource "cpu" -}}
{{- if regexMatch "^([0-9]{1,4}(\\.[0-9]{1,3})?|[0-9]{1,7}m)$" $text -}}
{{- $n = ternary (trimSuffix "m" $text | float64) (mulf $text 1000) (hasSuffix "m" $text) -}}
{{- end -}}
{{- else if regexMatch "^(0|[0-9]{1,7}(Ki|Mi|Gi|Ti|k|M|G|T))$" $text -}}
{{- $units := dict "" 1 "k" 1e3 "M" 1e6 "G" 1e9 "T" 1e12 "Ki" 1024 "Mi" 1048576 "Gi" 1073741824 "Ti" 1099511627776 -}}
{{- $n = mulf (regexFind "^[0-9]+" $text) (get $units (regexReplaceAll "^[0-9]+" $text "")) -}}
{{- end -}}
{{- if or (lt $n 0.0) (gt $n (float64 $max)) -}}
{{- if eq .resource "cpu" -}}
{{- fail (printf "%s=%q is no number of cores or thousandths of one up to 1000 cores, such as 0.5 or 500m" .setting $text) -}}
{{- end -}}
{{- fail (printf "%s=%q is no whole number of Ki, Mi, Gi, Ti, k, M, G or T up to 64Ti, such as 512Mi" .setting $text) -}}
{{- end -}}
{{- printf "%.0f" $n -}}
{{- end -}}

{{/* Fails the render on Job sizes the worker would refuse to start on
     (worker/config/job_sizes.go): a value it cannot read, a limit of zero, a
     default that leaves out a value every Job needs, and, once each value of
     each project's group is looked up (worker.projectJobSizes, worker.jobSizes'
     group, its default), a request over its limit. Groups and projects are read
     in name order, so one values file always gives one error. A release without
     worker.jobSizes, one upgraded with --reuse-values from a chart without the
     key, runs the worker's built-in sizes: there is nothing to compare, and the
     worker checks its projects' sizes itself. */}}
{{- define "continuo.worker.assertJobSizes" -}}
{{- $w := .Values.worker | default dict -}}
{{- $sizes := $w.jobSizes | default dict -}}
{{- $projects := $w.projectJobSizes | default dict -}}
{{- $all := dict "worker.jobSizes" $sizes -}}
{{- range $project, $groups := $projects -}}
{{- $_ := set $all (printf "worker.projectJobSizes.%s" $project) ($groups | default dict) -}}
{{- end -}}
{{- range $block := keys $all | sortAlpha -}}
{{- $groups := get $all $block -}}
{{- range $group := keys $groups | sortAlpha -}}
{{- range $part := list "limits" "requests" -}}
{{- $amounts := get (get $groups $group | default dict) $part | default dict -}}
{{- range $resource := keys $amounts | sortAlpha -}}
{{- $setting := printf "%s.%s.%s.%s" $block $group $part $resource -}}
{{- $n := include "continuo.worker.jobQuantity" (dict "resource" $resource "value" (get $amounts $resource) "setting" $setting) -}}
{{- if and (eq $part "limits") (eq $n "0") -}}
{{- fail (printf "%s is 0, which Kubernetes reads as no limit" $setting) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- if $sizes -}}
{{- $default := $sizes.default | default dict -}}
{{- range list "requests.cpu" "requests.memory" "limits.memory" -}}
{{- $path := splitList "." . -}}
{{- if not (hasKey (get $default (first $path) | default dict) (last $path)) -}}
{{- fail (printf "worker.jobSizes.default sets no %s, which every Job needs" .) -}}
{{- end -}}
{{- end -}}
{{- range $project := prepend (keys $projects | sortAlpha) "" -}}
{{- $own := get $projects $project | default dict -}}
{{- $names := keys $own | sortAlpha -}}
{{- if not $project -}}{{- $names = keys $sizes | sortAlpha -}}{{- end -}}
{{- range $group := $names -}}
{{- range $resource := list "cpu" "memory" -}}
{{- $found := dict -}}
{{- range $part := list "requests" "limits" -}}
{{- range $size := list $default (get $sizes $group | default dict) (get $own $group | default dict) -}}
{{- $amounts := get $size $part | default dict -}}
{{- if hasKey $amounts $resource -}}{{- $_ := set $found $part (get $amounts $resource) -}}{{- end -}}
{{- end -}}
{{- end -}}
{{- if and (hasKey $found "requests") (hasKey $found "limits") -}}
{{- $request := include "continuo.worker.jobQuantity" (dict "resource" $resource "value" $found.requests "setting" "requests") | float64 -}}
{{- $limit := include "continuo.worker.jobQuantity" (dict "resource" $resource "value" $found.limits "setting" "limits") | float64 -}}
{{- if gt $request $limit -}}
{{- $setting := ternary (printf "worker.projectJobSizes.%s.%s" $project $group) (printf "worker.jobSizes.%s" $group) (ne $project "") -}}
{{- fail (printf "%s: the %s size%s requests %v of %s, over its limit of %v" $setting $group (ternary (printf " of project %s" $project) "" (ne $project "")) $found.requests (ternary "CPU" "memory" (eq $resource "cpu")) $found.limits) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{/* The maximum Job size (worker.maxJobSize) as the JSON the worker reads
     (worker/config/max_job_size.go), empty for a release without the key, one
     upgraded with --reuse-values from a chart without it: the worker then uses
     its built-in maximum. Fails the render on a value the worker could not
     read: one in another form, 0, and a default that leaves one out. Projects
     are read in name order, so one values file always gives one error. */}}
{{- define "continuo.worker.maxJobSize" -}}
{{- $most := dig "maxJobSize" dict (.Values.worker | default dict) | default dict -}}
{{- if $most -}}
{{- $all := dict "worker.maxJobSize.default" ($most.default | default dict) -}}
{{- range $project, $amounts := $most.projects | default dict -}}
{{- $_ := set $all (printf "worker.maxJobSize.projects.%s" $project) ($amounts | default dict) -}}
{{- end -}}
{{- range $block := keys $all | sortAlpha -}}
{{- range $resource, $value := get $all $block -}}
{{- $setting := printf "%s.%s" $block $resource -}}
{{- if eq (include "continuo.worker.jobQuantity" (dict "resource" $resource "value" $value "setting" $setting)) "0" -}}
{{- fail (printf "%s is 0, so no node could ask for any" $setting) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- range $resource := list "cpu" "memory" -}}
{{- if not (hasKey (get $all "worker.maxJobSize.default") $resource) -}}
{{- fail (printf "worker.maxJobSize.default sets no %s, which bounds every project without its own" $resource) -}}
{{- end -}}
{{- end -}}
{{- toJson $most -}}
{{- end -}}
{{- end -}}

{{/* Where node telemetry export goes (worker.nodeTelemetryExport), as JSON:
endpoint, empty while the export is off, and headersSecret, empty when there is
none. A Secret with no endpoint fails the render, as the worker would refuse to
start on it. */}}
{{- define "continuo.worker.nodeTelemetryExport" -}}
{{- $export := dig "nodeTelemetryExport" dict (.Values.worker | default dict) | default dict -}}
{{- $endpoint := $export.endpoint | default "" -}}
{{- $headersSecret := $export.headersSecret | default "" -}}
{{- if and $headersSecret (not $endpoint) -}}
{{- fail "worker.nodeTelemetryExport.headersSecret is set without worker.nodeTelemetryExport.endpoint: there is no address to send the headers to" -}}
{{- end -}}
{{- dict "endpoint" $endpoint "headersSecret" $headersSecret | toJson -}}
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
The port of the worker's telemetry port (WORKER_TELEMETRY_PORT), where the
telemetry processes of its Jobs' pods send: 8101, or 8102 when the metrics port
is 8101, so it never collides with another port of the worker.
*/}}
{{- define "continuo.worker.telemetryPort" -}}
{{- if eq (include "continuo.metrics.port" . | int) 8101 }}8102{{ else }}8101{{ end -}}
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

{{/* JOB_TTL_SECONDS: how long a finished Job the worker ran and its pod stay
once execution-controller stored its exit record, before the worker deletes
them, in seconds, from the block's jobTTLMinutes (30 when the key is absent,
so a release upgraded with --reuse-values from a chart without it renders).
A value outside 1 to 10080 fails the render, naming the setting. Each chart
names its block: the chart continuo's execution, continuo-worker's worker.
Call: include "continuo.jobTTLSeconds" (dict "block" $block "setting" "execution.jobTTLMinutes") */}}
{{- define "continuo.jobTTLSeconds" -}}
{{- $m := 30 -}}
{{- if hasKey .block "jobTTLMinutes" -}}{{- $m = int .block.jobTTLMinutes -}}{{- end -}}
{{- if or (lt $m 1) (gt $m 10080) -}}
{{- fail (printf "%s=%v must be a whole number of minutes from 1 to 10080" .setting .block.jobTTLMinutes) -}}
{{- end -}}
{{- mul $m 60 -}}
{{- end -}}

{{/* The Job ServiceAccount, from the block cfg the setting names (the chart
continuo's execution.jobServiceAccount, continuo-worker's
worker.jobServiceAccount), as JSON: its name (continuo-job when unset, so a
release upgraded with --reuse-values still names the account the chart
creates), its annotations, the pull secrets it carries (cfg.imagePullSecrets
when set, else the top-level imagePullSecrets) and the setting. The
namespace's default ServiceAccount, which the chart cannot create, fails the
render; each chart refuses the names of its own ServiceAccounts itself.
Call: include "continuo.jobServiceAccountOf" (dict "root" $ "cfg" $cfg "setting" "execution.jobServiceAccount") | fromJson */}}
{{- define "continuo.jobServiceAccountOf" -}}
{{- $cfg := .cfg | default dict -}}
{{- $name := $cfg.name | default "continuo-job" -}}
{{- if eq $name "default" -}}
{{- fail (printf "%s.name=\"default\" names the namespace's default ServiceAccount, which the chart cannot create: choose a name of its own (unset is continuo-job)" .setting) -}}
{{- end -}}
{{- $pullSecrets := .root.Values.imagePullSecrets | default list -}}
{{- if hasKey $cfg "imagePullSecrets" -}}
{{- $pullSecrets = $cfg.imagePullSecrets | default list -}}
{{- end -}}
{{- dict "name" $name "annotations" ($cfg.annotations | default dict) "imagePullSecrets" $pullSecrets "setting" .setting | toJson -}}
{{- end -}}

{{/* The Secret each project's role maps in worker.secretRoles (each role but
api_secret, which lists continuo-api- Secrets on purpose), as a dict from its
setting, worker.secretRoles.<project>.<role>.secret, to the Secret's name,
for continuo.assertOutsideApiPrefix. */}}
{{- define "continuo.worker.secretRoleSecrets" -}}
{{- $names := dict -}}
{{- range $project, $roles := (dig "secretRoles" dict (.Values.worker | default dict) | default dict) -}}
{{- range $role, $mapping := ($roles | default dict) -}}
{{- if kindIs "map" $mapping -}}
{{- $_ := set $names (printf "worker.secretRoles.%s.%s.secret" $project $role) (get $mapping "secret" | default "") -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- $names | toJson -}}
{{- end -}}

{{/* Fails the render on the first name, in the setting names' alphabetical
order, inside the reserved
"continuo-api-" prefix: a python-api node's data contract may name any Secret
that starts with it (secret_ref), which the worker attaches to the node's pod
when its project's api_secret role lists it, so a Secret the chart is told to
use for credentials must not carry it. names maps each setting to the name it
holds. Call: include "continuo.assertOutsideApiPrefix" $names */}}
{{- define "continuo.assertOutsideApiPrefix" -}}
{{- range $key := keys . | sortAlpha -}}
{{- $name := get $ $key | default "" | toString -}}
{{- if hasPrefix "continuo-api-" $name -}}
{{- fail (printf "%s=%q is inside the reserved \"continuo-api-\" prefix: a python-api node's data contract may name any Secret starting with \"continuo-api-\", so it could receive these credentials. Rename the Secret outside that prefix." $key $name) -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{/* Fails the render when a chart's fullname (the release name, or
fullnameOverride) lies inside the reserved "continuo-api-" prefix: every
Secret the chart creates is named <fullname>-<suffix>, so a python-api node's
data contract could name one and receive what it holds.
Call: include "continuo.assertFullnameOutsideApiPrefix" (dict "name" $name "holds" "the chart's datastore and platform credentials") */}}
{{- define "continuo.assertFullnameOutsideApiPrefix" -}}
{{- if or (eq .name "continuo-api") (hasPrefix "continuo-api-" .name) -}}
{{- fail (printf "the chart fullname %q (the release name, or fullnameOverride) is inside the reserved \"continuo-api-\" prefix: every Secret the chart creates is named <fullname>-<suffix>, and a python-api node's data contract may name any Secret starting with \"continuo-api-\", so it could receive %s. Choose a release name or fullnameOverride that neither equals \"continuo-api\" nor starts with \"continuo-api-\"." .name .holds) -}}
{{- end -}}
{{- end -}}

