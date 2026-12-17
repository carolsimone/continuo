{{/*
The helpers of the chart continuo-worker. The worker's objects, its Job
network policy and its admission policy come from the library chart
continuo-lib (charts/continuo-lib), which the chart continuo renders them from
too; this file holds the helpers that read this chart's own values, among them
the hooks continuo-lib's charts/continuo-lib/templates/_worker-objects.tpl
lists.
*/}}

{{- define "continuo.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{/* The base of every name the chart gives an object: fullnameOverride, or
the release's name, so an install named continuo names its objects as the
chart continuo names its worker's (continuo-worker-policy,
continuo-worker-identity, ...). A name inside the reserved "continuo-api-"
prefix fails the render: a python-api node's data contract may name any
Secret that starts with it. */}}
{{- define "continuo.fullname" -}}
{{- $name := default .Release.Name .Values.fullnameOverride | trunc 63 | trimSuffix "-" -}}
{{- if or (eq $name "continuo-api") (hasPrefix "continuo-api-" $name) -}}
{{- fail (printf "the chart fullname %q (the release name, or fullnameOverride) is inside the reserved \"continuo-api-\" prefix: every Secret the chart creates is named <fullname>-<suffix>, and a python-api node's data contract may name any Secret starting with \"continuo-api-\", so it could receive the worker's registration token. Choose a release name or fullnameOverride that neither equals \"continuo-api\" nor starts with \"continuo-api-\"." $name) -}}
{{- end -}}
{{- $name -}}
{{- end -}}

{{/* The ConfigMap the worker reads its settings from beside its own
environment (templates/configmap.yaml): <fullname>-worker-config. */}}
{{- define "continuo.configMapName" -}}
{{- include "continuo.worker.secretName" (dict "root" . "suffix" "worker-config") -}}
{{- end -}}

{{/* This chart installs the worker alone, always. */}}
{{- define "continuo.worker.enabled" -}}
true
{{- end -}}

{{/* execution-controller's worker port as the worker dials it:
worker.executionController.address, host:port. The render fails when it is
empty or not a host and a port from 1 to 65535. */}}
{{- define "continuo.worker.executionControllerAddr" -}}
{{- $addr := dig "executionController" "address" "" (.Values.worker | default dict) | toString | trim -}}
{{- if not $addr -}}
{{- fail "worker.executionController.address is empty: set it to execution-controller's worker port, host:port, as the operator of your continuo control plane gives it (e.g. workers.continuo.example.com:443)" -}}
{{- end -}}
{{- $m := regexFind "^(\\[[0-9A-Fa-f:.]+\\]|[A-Za-z0-9]([A-Za-z0-9.-]*[A-Za-z0-9])?):([1-9][0-9]{0,4})$" $addr -}}
{{- if or (not $m) (gt (atoi (regexReplaceAll "^.*:" $addr "")) 65535) -}}
{{- fail (printf "worker.executionController.address=%q is not a host and a port, such as workers.continuo.example.com:443, with no scheme or path, and a port from 1 to 65535" $addr) -}}
{{- end -}}
{{- $addr -}}
{{- end -}}

{{/* The name execution-controller's certificate carries
(worker.executionController.serverName, execution-controller when empty),
which the worker checks whatever address it dials. */}}
{{- define "continuo.worker.executionControllerServerName" -}}
{{- dig "executionController" "serverName" "" (.Values.worker | default dict) | default "execution-controller" -}}
{{- end -}}

{{/* The worker's registration Secret: worker.registration.existingSecret, or
<fullname>-worker-registration, which the chart writes from
worker.registration.token and worker.registration.caCert
(continuo.worker.registrationData). */}}
{{- define "continuo.worker.registrationSecretName" -}}
{{- with dig "registration" "existingSecret" "" (.Values.worker | default dict) -}}
{{- . -}}
{{- else -}}
{{- include "continuo.worker.secretName" (dict "root" . "suffix" "worker-registration") -}}
{{- end -}}
{{- end -}}

{{/* The data of the registration Secret the chart writes, as JSON (base64
values): the token and the worker certificate authority (ca.crt). The render
fails on a token without the authority, an authority without the token, one
that is not a PEM certificate, and both of them beside existingSecret. */}}
{{- define "continuo.worker.registrationData" -}}
{{- $r := dig "registration" dict (.Values.worker | default dict) | default dict -}}
{{- $token := $r.token | default "" | toString | trim -}}
{{- $ca := $r.caCert | default "" | toString | trim -}}
{{- if $r.existingSecret -}}
{{- if or $token $ca -}}
{{- fail "worker.registration.existingSecret is set together with worker.registration.token or caCert: name the Secret that holds both (keys token and ca.crt), or give the token and the certificate authority, not both" -}}
{{- end -}}
{{- else -}}
{{- if not (and $token $ca) -}}
{{- fail "the worker needs its registration token and the worker certificate authority: set worker.registration.token and worker.registration.caCert (the PEM certificate), as the operator of your continuo control plane gives them, or name a Secret of yours with the keys token and ca.crt in worker.registration.existingSecret" -}}
{{- end -}}
{{- if not (and (hasPrefix "-----BEGIN CERTIFICATE-----" $ca) (contains "-----END CERTIFICATE-----" $ca)) -}}
{{- fail "worker.registration.caCert is not a PEM certificate: give the worker certificate authority's certificate, from -----BEGIN CERTIFICATE----- to -----END CERTIFICATE-----" -}}
{{- end -}}
{{- dict "token" ($token | b64enc) "ca.crt" (printf "%s\n" $ca | b64enc) | toJson -}}
{{- end -}}
{{- end -}}

{{/* A bucket for the worker's logs is the customer's own: this chart names
none, so worker.logBucket.bucket is required. */}}
{{- define "continuo.worker.installBucketEnv" -}}
{{- fail "worker.logBucket.bucket is empty: the worker writes the full log of every container its Jobs run into your own bucket, so name it (with endpointUrl, region and existingSecret as your store needs)" -}}
{{- end -}}

{{- define "continuo.worker.installBucketProjection" -}}
{{- end -}}

{{/* The Job ServiceAccount (worker.jobServiceAccount), as JSON: its name
(continuo-job when unset), annotations, the pull secrets it carries
(worker.jobServiceAccount.imagePullSecrets when set, else the top-level
imagePullSecrets) and the setting that sets it. The name may not be the
namespace's default ServiceAccount or the worker's own. */}}
{{- define "continuo.worker.jobServiceAccount" -}}
{{- $cfg := dig "jobServiceAccount" dict (.Values.worker | default dict) | default dict -}}
{{- $name := $cfg.name | default "continuo-job" -}}
{{- if has $name (list "default" "worker") -}}
{{- fail (printf "worker.jobServiceAccount.name=%q names a ServiceAccount the chart cannot create for Job pods (the namespace's default, or the worker's own): choose a name of its own (unset is continuo-job)" $name) -}}
{{- end -}}
{{- $pullSecrets := .Values.imagePullSecrets | default list -}}
{{- if hasKey $cfg "imagePullSecrets" -}}
{{- $pullSecrets = $cfg.imagePullSecrets | default list -}}
{{- end -}}
{{- dict "name" $name "annotations" ($cfg.annotations | default dict) "imagePullSecrets" $pullSecrets "setting" "worker.jobServiceAccount" | toJson -}}
{{- end -}}

{{/* JOB_TTL_SECONDS: worker.jobTTLMinutes in seconds, how long a finished
Job and its pod stay once execution-controller stored its exit record; 30
minutes when unset. A value outside 1 to 10080 fails the render. */}}
{{- define "continuo.worker.jobTTLSeconds" -}}
{{- $w := .Values.worker | default dict -}}
{{- $m := 30 -}}
{{- if hasKey $w "jobTTLMinutes" -}}{{- $m = int $w.jobTTLMinutes -}}{{- end -}}
{{- if or (lt $m 1) (gt $m 10080) -}}
{{- fail (printf "worker.jobTTLMinutes=%v must be a whole number of minutes from 1 to 10080" $w.jobTTLMinutes) -}}
{{- end -}}
{{- mul $m 60 -}}
{{- end -}}

{{/* WORKER_MAX_DEADLINE_SECONDS: worker.recipes.maxDeadlineSeconds. The
schema holds it to 60 to 612000; the deadlines continuo gives a release check
are the control plane's settings, which this chart cannot read. */}}
{{- define "continuo.worker.maxDeadlineSeconds" -}}
{{- dig "recipes" "maxDeadlineSeconds" 612000 (.Values.worker | default dict) | int -}}
{{- end -}}

{{/* This chart creates no Job of its own. */}}
{{- define "continuo.worker.setupJobNames" -}}
[]
{{- end -}}

{{/* The port the worker serves /metrics on (metrics.port, 9464 when unset). */}}
{{- define "continuo.metrics.port" -}}
{{- (.Values.metrics | default dict).port | default 9464 | int -}}
{{- end -}}

{{/* "true" when the worker's pod carries the prometheus.io annotations
(metrics.podAnnotations, true when unset). */}}
{{- define "continuo.metrics.podAnnotations" -}}
{{- $m := .Values.metrics | default dict -}}
{{- if hasKey $m "podAnnotations" }}{{ $m.podAnnotations }}{{ else }}true{{ end -}}
{{- end -}}

{{/* The Job network policy holds no rule for a warehouse of this chart's
own: every warehouse is in networkPolicy.jobs.destinations. */}}
{{- define "continuo.jobNetwork.chartEgress" -}}
{{- end -}}

{{/* Fails the render while the chart installs the Job network policy and
networkPolicy.jobs.destinations is empty: the policy would let no Job pod
reach the warehouse. */}}
{{- define "continuo.jobNetwork.assert" -}}
{{- if and (eq (include "continuo.jobNetwork.enabled" .) "true") (not (include "continuo.jobNetwork.destinations" . | fromJsonArray)) -}}
{{- fail "networkPolicy.jobs.destinations is empty: the Job network policy would let no Job pod reach the warehouse. List where Job pods may connect, the warehouse and anything else your Jobs read, e.g. [{cidr: 10.20.0.0/16, ports: [5432]}] (deploy/JOB-NETWORK.md), or set networkPolicy.enabled=false on a cluster that enforces no NetworkPolicy" -}}
{{- end -}}
{{- end -}}

{{/* Fails the render on a Secret the chart is told to use whose name lies
inside the reserved "continuo-api-" prefix, which a python-api node's data
contract may name: the registration Secret, the logs bucket's Secret and the
Secret of each project's role but api_secret, which lists those Secrets. */}}
{{- define "continuo.worker.assertSecretNamesOutsideApiPrefix" -}}
{{- $w := .Values.worker | default dict -}}
{{- $names := dict
      "worker.registration.existingSecret" (dig "registration" "existingSecret" "" $w)
      "worker.logBucket.existingSecret" (dig "logBucket" "existingSecret" "" $w) -}}
{{- range $project, $roles := (dig "secretRoles" dict $w | default dict) -}}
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
