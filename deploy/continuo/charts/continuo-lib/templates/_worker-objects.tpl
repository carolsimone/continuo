{{/*
The worker's Kubernetes objects, each a define that renders whole documents.
The charts continuo and continuo-worker render them from their own templates,
so both install the same worker. Each define renders unconditionally: the
chart decides whether to include it.

A chart that includes them defines these helpers itself (its hooks), since
they read values only that chart has:
- continuo.name, continuo.fullname: the chart's names.
- continuo.configMapName: the ConfigMap the worker reads LOG_LEVEL,
  METRICS_PORT, CONTINUO_VERSION, CONTINUO_DBT_IMAGE, WAREHOUSE_ENGINE,
  JOB_SERVICE_ACCOUNT and JOB_TTL_SECONDS from, rendered by the chart's
  templates/configmap.yaml, whose checksum rolls the worker's pod.
- continuo.worker.enabled: "true" while the chart installs the worker.
- continuo.worker.executionControllerAddr and
  continuo.worker.executionControllerServerName: execution-controller's worker
  port, host:port, and the name its certificate carries.
- continuo.worker.registrationSecretName: the Secret holding the registration
  token and the worker certificate authority (token, ca.crt).
- continuo.worker.installBucketEnv and continuo.worker.installBucketProjection:
  the environment entries and the projected volume sources of the bucket the
  worker writes logs into when worker.logBucket.bucket is empty; with a
  projection, continuo.credentialDir is the folder it is mounted at.
- continuo.worker.jobServiceAccount: the Job ServiceAccount as JSON (name,
  annotations, imagePullSecrets, setting: the value that sets it).
- continuo.worker.maxDeadlineSeconds: WORKER_MAX_DEADLINE_SECONDS.
- continuo.worker.setupJobNames: a JSON list of the app.kubernetes.io/name of
  the chart's own setup Jobs, which the admission policy leaves out.
- continuo.metrics.port, continuo.metrics.podAnnotations,
  continuo.metrics.components: the metrics port, whether pods carry
  prometheus.io annotations, and the components that serve /metrics (a JSON
  list), which continuo.objects.metricsScrape admits scrapers to.
- continuo.jobNetwork.chartEgress: the Job network policy's rule for the
  chart's own warehouse, or nothing.
*/}}

{{/* The worker: its Deployment, the Service of its file port and its telemetry
port, its ServiceAccount, Role and RoleBinding. */}}
{{- define "continuo.objects.worker" -}}
{{- include "continuo.worker.jobImagesPinned" . }}
{{- include "continuo.worker.assertSecretRolesNameEachEnvOnce" . }}
{{- include "continuo.worker.assertJobSizes" . }}
{{- $w := .Values.worker | default dict }}
{{- $export := include "continuo.worker.nodeTelemetryExport" . | fromJson }}
{{- /* The keys of the bucket the chart names as files, when the worker
       signs into it (worker.logBucket.bucket empty) and the chart delivers
       credentials as files. */}}
{{- $projection := "" }}
{{- if not (dig "logBucket" "bucket" "" $w) }}
{{- $projection = include "continuo.worker.installBucketProjection" . | trim }}
{{- end }}
# The worker: one replica, connecting out to execution-controller's worker
# port with mutual TLS. Recreate stops the old pod before the new one
# connects, so one copy of the worker holds its key at a time.
apiVersion: apps/v1
kind: Deployment
metadata:
  name: worker
  namespace: {{ .Release.Namespace | quote }}
  annotations:
    # WORKER_IDENTITY_SECRET and WORKER_REGISTRATION_SECRET hold the NAMES of
    # the worker's two Secrets, not their values.
    ignore-check.kube-linter.io/env-var-secret: "values are Secret names, not secrets"
  labels:
    {{- include "continuo.labels" . | nindent 4 }}
    app.kubernetes.io/name: worker
spec:
  replicas: 1
  strategy:
    type: Recreate
  selector:
    matchLabels:
      {{- include "continuo.selectorLabels" (dict "root" . "name" "worker") | nindent 6 }}
  template:
    metadata:
      annotations:
        # LOG_LEVEL, METRICS_PORT, CONTINUO_VERSION and the rest of the
        # chart's ConfigMap (continuo.configMapName) reach the worker through
        # it, so a change to it rolls the worker.
        checksum/config: {{ include (print $.Template.BasePath "/configmap.yaml") . | sha256sum }}
        {{- if eq (include "continuo.metrics.podAnnotations" .) "true" }}
        prometheus.io/scrape: "true"
        prometheus.io/port: {{ include "continuo.metrics.port" . | quote }}
        prometheus.io/path: /metrics
        {{- end }}
      labels:
        {{- include "continuo.selectorLabels" (dict "root" . "name" "worker") | nindent 8 }}
    spec:
      terminationGracePeriodSeconds: {{ .Values.global.terminationGracePeriodSeconds }}
      serviceAccountName: worker
      securityContext:
        {{- include "continuo.podSecurityContext" . | nindent 8 }}
        runAsUser: 65532
        runAsGroup: 65532
      containers:
        - name: worker
          image: {{ include "continuo.image" (dict "root" . "name" "worker") | quote }}
          imagePullPolicy: {{ .Values.global.imagePullPolicy }}
          securityContext:
            {{- include "continuo.containerSecurityContext" . | nindent 12 }}
          envFrom:
            - configMapRef:
                name: {{ include "continuo.configMapName" . }}
          env:
            - name: EXECUTION_CONTROLLER_ADDR
              value: {{ include "continuo.worker.executionControllerAddr" . | quote }}
            - name: EXECUTION_CONTROLLER_SERVER_NAME
              value: {{ include "continuo.worker.executionControllerServerName" . | quote }}
            - name: WORKER_ID
              value: {{ include "continuo.worker.id" . | quote }}
            - name: WORKER_JOB_CAPACITY
              value: {{ include "continuo.worker.jobCapacity" . | quote }}
            - name: WORKER_KUBE_CLIENT_QPS
              value: {{ include "continuo.worker.kubeClientQPS" . | quote }}
            - name: WORKER_KUBE_CLIENT_BURST
              value: {{ include "continuo.worker.kubeClientBurst" . | quote }}
            - name: K8S_NAMESPACE
              value: {{ .Release.Namespace | quote }}
            - name: WORKER_IDENTITY_SECRET
              value: {{ include "continuo.worker.identitySecretName" . | quote }}
            - name: WORKER_REGISTRATION_SECRET
              value: {{ include "continuo.worker.registrationSecretName" . | quote }}
            - name: HTTP_PORT
              value: {{ include "continuo.worker.httpPort" . | quote }}
            # The Job network policy (networkPolicy.enabled): on, the worker's
            # network policy check proves that the cluster enforces it, and
            # tries the worker's status port at its own pod's address; off,
            # the check is off.
            - name: WORKER_JOB_NETWORK_POLICY
              value: {{ ternary "on" "off" (eq (include "continuo.jobNetwork.enabled" .) "true") | quote }}
            - name: WORKER_POD_IP
              valueFrom:
                fieldRef:
                  fieldPath: status.podIP
            # The files of the worker's Jobs (worker.files): the stage steps run
            # the worker's own image and reach its file port through the
            # Service worker.
            - name: WORKER_IMAGE
              value: {{ include "continuo.image" (dict "root" . "name" "worker") | quote }}
            - name: WORKER_FILE_PORT
              value: {{ include "continuo.worker.filePort" . | quote }}
            - name: WORKER_FILE_URL
              value: {{ printf "http://worker.%s.svc:%s" .Release.Namespace (include "continuo.worker.filePort" .) | quote }}
            # The telemetry processes of the Jobs' pods reach the telemetry
            # port through the same Service.
            - name: WORKER_TELEMETRY_PORT
              value: {{ include "continuo.worker.telemetryPort" . | quote }}
            - name: WORKER_TELEMETRY_URL
              value: {{ printf "http://worker.%s.svc:%s" .Release.Namespace (include "continuo.worker.telemetryPort" .) | quote }}
            - name: WORKER_FILE_DIR
              value: /worker-files
            # The size limit of the file folder's emptyDir
            # (worker.files.diskSizeLimit), the same amount as the volume's
            # sizeLimit: the worker measures the folder against it, and takes
            # no new Run from 90% of it until the folder holds less than 75%.
            - name: WORKER_FILE_DIR_SIZE_LIMIT
              value: {{ include "continuo.worker.fileDiskSizeLimit" . | quote }}
            - name: WORKER_FILE_CACHE_BYTES
              value: {{ include "continuo.worker.fileCacheBytes" . | quote }}
            - name: WORKER_FILE_BUFFER_BYTES
              value: {{ include "continuo.worker.fileBufferBytes" . | quote }}
            - name: WORKER_FILE_STREAMS
              value: {{ include "continuo.worker.fileStreams" . | quote }}
            # continuo's own images the worker's rules know (the worker also
            # reads CONTINUO_DBT_IMAGE, continuo-dbt's image, from the shared
            # ConfigMap): the validation runtime of validation.engine reads a
            # file continuo's side wrote, such as a Python node's spec, only as
            # data, so it may receive one no worker stamped.
            - name: CONTINUO_IMAGES
              value: {{ include "continuo.validation.image" . | quote }}
            # The validation runtime the start-up checks run in their check
            # Jobs: the images check pulls it, and the warehouse check signs
            # in with it with each project's warehouse logins. The worker reads
            # the engine they check, WAREHOUSE_ENGINE, from the shared
            # ConfigMap (validation.engine).
            - name: VALIDATION_IMAGE
              value: {{ include "continuo.validation.image" . | quote }}
            # The worker's rules for recipes (worker.recipes): the repositories
            # their images may come from, continuo's own and the team image
            # prefix first, the longest deadline and the size of each scratch
            # folder.
            - name: WORKER_ALLOWED_IMAGES
              value: {{ include "continuo.worker.allowedImages" . | quote }}
            - name: WORKER_MAX_DEADLINE_SECONDS
              value: {{ include "continuo.worker.maxDeadlineSeconds" . | quote }}
            - name: WORKER_SCRATCH_SIZE_LIMIT
              value: {{ include "continuo.worker.scratchSizeLimit" . | quote }}
            # The extra patterns mask masks in the output of each container
            # with a secret role (worker.maskPatterns), a JSON list.
            - name: WORKER_MASK_PATTERNS
              value: {{ $w.maskPatterns | default list | toJson | quote }}
            # Each project's secret roles (worker.secretRoles): the Secret,
            # by name, the worker attaches for each role a container names.
            - name: WORKER_SECRET_ROLES
              value: {{ $w.secretRoles | default dict | toJson | quote }}
            # How much CPU and memory each container of the worker's Jobs
            # requests and may use, by size group (worker.jobSizes) and by
            # project and size group (worker.projectJobSizes), as JSON. Without
            # worker.jobSizes, as after an upgrade with --reuse-values from a
            # chart without the key, the worker uses its built-in sizes.
            {{- with $w.jobSizes }}
            - name: WORKER_JOB_SIZES
              value: {{ toJson . | quote }}
            {{- end }}
            - name: WORKER_PROJECT_JOB_SIZES
              value: {{ $w.projectJobSizes | default dict | toJson | quote }}
            # The ConfigMap the customer's policy file is in (worker.policy),
            # which the worker watches by name: a change applies within
            # seconds, with no restart.
            - name: WORKER_POLICY_CONFIGMAP
              value: {{ include "continuo.worker.policyConfigMapName" . | quote }}
            # The worker's settings ConfigMap, whose key paused is the
            # customer's pause switch (worker.paused), which the worker
            # watches by name: a change applies within seconds, with no
            # restart.
            - name: WORKER_SETTINGS_CONFIGMAP
              value: {{ include "continuo.worker.settingsConfigMapName" . | quote }}
            # The customer's bucket every full log goes into (worker.logBucket),
            # or, when no bucket is set, the bucket the chart names
            # (continuo.worker.installBucketEnv).
            {{- $lb := $w.logBucket | default dict }}
            - name: WORKER_LOG_PREFIX
              value: {{ $lb.prefix | default "continuo-logs" | quote }}
            {{- if $lb.bucket }}
            - name: WORKER_LOG_BUCKET
              value: {{ $lb.bucket | quote }}
            - name: S3_ENDPOINT_URL
              value: {{ $lb.endpointUrl | default "" | quote }}
            - name: AWS_DEFAULT_REGION
              value: {{ $lb.region | default "us-east-1" | quote }}
            {{- if $lb.existingSecret }}
            - name: AWS_ACCESS_KEY_ID
              valueFrom:
                secretKeyRef:
                  name: {{ $lb.existingSecret | quote }}
                  key: access-key-id
            - name: AWS_SECRET_ACCESS_KEY
              valueFrom:
                secretKeyRef:
                  name: {{ $lb.existingSecret | quote }}
                  key: secret-access-key
            {{- end }}
            {{- else }}
            {{- include "continuo.worker.installBucketEnv" . | nindent 12 }}
            {{- end }}
            {{- with ($w.proxy | default dict) }}
            {{- if .httpsProxy }}
            # The forward proxy of the connection to execution-controller
            # (worker.proxy), which the worker tunnels through unopened.
            - name: HTTPS_PROXY
              value: {{ .httpsProxy | quote }}
            {{- end }}
            {{- if .noProxy }}
            - name: NO_PROXY
              value: {{ .noProxy | quote }}
            {{- end }}
            {{- end }}
            {{- if $export.endpoint }}
            # Node telemetry export (worker.nodeTelemetryExport): the address the
            # worker sends the spans of each attempt to, and the folder with the
            # headers of each request.
            - name: WORKER_NODE_TELEMETRY_EXPORT_ENDPOINT
              value: {{ $export.endpoint | quote }}
            {{- end }}
            {{- if $export.headersSecret }}
            - name: WORKER_NODE_TELEMETRY_EXPORT_HEADERS_DIR
              value: /etc/continuo/node-telemetry-headers
            {{- end }}
          ports:
            - name: http
              containerPort: {{ include "continuo.worker.httpPort" . }}
            - name: metrics
              containerPort: {{ include "continuo.metrics.port" . }}
            - name: files
              containerPort: {{ include "continuo.worker.filePort" . }}
            - name: telemetry
              containerPort: {{ include "continuo.worker.telemetryPort" . }}
          readinessProbe:
            httpGet:
              path: /ready
              port: http
            initialDelaySeconds: 5
            periodSeconds: 5
            failureThreshold: 3
          livenessProbe:
            httpGet:
              path: /livez
              port: http
            initialDelaySeconds: 10
            periodSeconds: 10
            failureThreshold: 3
          resources:
            {{- toYaml (default (dict "requests" (dict "cpu" "50m" "memory" "256Mi") "limits" (dict "cpu" "500m" "memory" "512Mi")) $w.resources) | nindent 12 }}
          # The root filesystem is read-only; /tmp is the defensive scratch
          # emptyDir every container of the chart gets, and /worker-files the
          # folder of the copies of inputs, the outputs waiting to be handed
          # on, and the logs the customer's bucket has not taken yet.
          volumeMounts:
            - name: tmp
              mountPath: /tmp
            - name: worker-files
              mountPath: /worker-files
            {{- if $export.headersSecret }}
            - name: node-telemetry-headers
              mountPath: /etc/continuo/node-telemetry-headers
              readOnly: true
            {{- end }}
            {{- if $projection }}
            - name: continuo-credentials
              mountPath: {{ include "continuo.credentialDir" . }}
              readOnly: true
            {{- end }}
      volumes:
        - name: tmp
          emptyDir: {}
        - name: worker-files
          emptyDir:
            sizeLimit: {{ include "continuo.worker.fileDiskSizeLimit" . }}
        {{- if $export.headersSecret }}
        # The headers of node telemetry export, one file each. The kubelet mounts
        # the Secret, so the worker's Role does not name it, and writes a changed
        # value into the folder.
        - name: node-telemetry-headers
          secret:
            secretName: {{ $export.headersSecret | quote }}
        {{- end }}
        {{- if $projection }}
        # The keys of the bucket the chart names, as files.
        - name: continuo-credentials
          projected:
            sources:
              {{- $projection | nindent 14 }}
        {{- end }}
---
# The worker's file port, which the stage steps of its Jobs reach, and its
# telemetry port, where their telemetry processes send. It sends to the
# worker's pod while the pod is not ready too (publishNotReadyAddresses): a
# worker that is not ready takes no new Run, but the Jobs already running still
# hand it their files and their node telemetry.
apiVersion: v1
kind: Service
metadata:
  name: worker
  namespace: {{ .Release.Namespace | quote }}
  labels:
    {{- include "continuo.labels" . | nindent 4 }}
    app.kubernetes.io/name: worker
spec:
  type: ClusterIP
  publishNotReadyAddresses: true
  selector:
    {{- include "continuo.selectorLabels" (dict "root" . "name" "worker") | nindent 4 }}
  ports:
    - name: files
      port: {{ include "continuo.worker.filePort" . }}
      targetPort: {{ include "continuo.worker.filePort" . }}
    - name: telemetry
      port: {{ include "continuo.worker.telemetryPort" . }}
      targetPort: {{ include "continuo.worker.telemetryPort" . }}
---
# The worker's ServiceAccount. Its Role reaches exactly the worker's two
# Secrets, by name: its identity Secret (get, update) and its registration
# Secret (get), and no other Secret; its policy ConfigMap (get, list, watch),
# by name, and no other ConfigMap; the Jobs it runs attempts and its checks
# in, their pods and the pods' logs; and the namespace's ResourceQuotas
# (list), in the release namespace. The permissions check asks Kubernetes for
# each grant with a SelfSubjectAccessReview, which every account may make.
apiVersion: v1
kind: ServiceAccount
metadata:
  name: worker
  namespace: {{ .Release.Namespace | quote }}
  labels:
    {{- include "continuo.labels" . | nindent 4 }}
    app.kubernetes.io/name: worker
{{- with .Values.imagePullSecrets }}
imagePullSecrets:
  {{- toYaml . | nindent 2 }}
{{- end }}
---
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: worker
  namespace: {{ .Release.Namespace | quote }}
  labels:
    {{- include "continuo.labels" . | nindent 4 }}
    app.kubernetes.io/name: worker
rules:
  - apiGroups: [""]
    resources: ["secrets"]
    resourceNames: [{{ include "continuo.worker.identitySecretName" . | quote }}]
    verbs: ["get", "update"]
  - apiGroups: [""]
    resources: ["secrets"]
    resourceNames: [{{ include "continuo.worker.registrationSecretName" . | quote }}]
    verbs: ["get"]
  # The Jobs of the attempts the worker runs: it creates each from its
  # recipe, reads and watches them, writes its notes and the sealed exit
  # record on them (patch), and deletes them.
  - apiGroups: ["batch"]
    resources: ["jobs"]
    verbs: ["create", "get", "list", "watch", "patch", "delete"]
  # The pods of those Jobs, and the main container's log.
  - apiGroups: [""]
    resources: ["pods"]
    verbs: ["get", "list", "watch"]
  - apiGroups: [""]
    resources: ["pods/log"]
    verbs: ["get"]
  # The customer's policy file, which the worker reads and watches by name.
  - apiGroups: [""]
    resources: ["configmaps"]
    resourceNames: [{{ include "continuo.worker.policyConfigMapName" . | quote }}]
    verbs: ["get", "list", "watch"]
  # The worker's settings ConfigMap, whose key paused is the customer's pause
  # switch, which the worker reads and watches by name.
  - apiGroups: [""]
    resources: ["configmaps"]
    resourceNames: [{{ include "continuo.worker.settingsConfigMapName" . | quote }}]
    verbs: ["get", "list", "watch"]
  # The namespace's ResourceQuotas, which the quota check reads to see
  # whether they leave room for the Job capacity the worker offers.
  - apiGroups: [""]
    resources: ["resourcequotas"]
    verbs: ["list"]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: worker
  namespace: {{ .Release.Namespace | quote }}
  annotations:
    # The worker keeps its own key and certificate in its identity Secret and
    # reads its registration Secret; the Role names both, and no other Secret.
    ignore-check.kube-linter.io/access-to-secrets: "the worker's own two Secrets, by name"
  labels:
    {{- include "continuo.labels" . | nindent 4 }}
    app.kubernetes.io/name: worker
subjects:
  - kind: ServiceAccount
    name: worker
    namespace: {{ .Release.Namespace | quote }}
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: Role
  name: worker
{{- end -}}

{{/* The Secret the worker keeps its own key and certificate in. */}}
{{- define "continuo.objects.workerIdentitySecret" -}}
# Where the worker keeps its own private key and the certificate
# execution-controller signed for it, so a restarted worker pod is the same
# worker. The worker writes it; the chart renders it with no data, so an upgrade
# never touches what the worker wrote.
apiVersion: v1
kind: Secret
metadata:
  name: {{ include "continuo.worker.identitySecretName" . }}
  namespace: {{ .Release.Namespace | quote }}
  labels:
    {{- include "continuo.labels" . | nindent 4 }}
    app.kubernetes.io/name: worker
type: Opaque
{{- end -}}

{{/* The ConfigMap of the customer's policy file (worker.policy). */}}
{{- define "continuo.objects.workerPolicy" -}}
# The customer's policy file (worker.policy): for each secret role, the image
# repositories that may receive it and the commands each may run. The worker
# watches this ConfigMap by name and applies a change within seconds, with no
# restart; while it is missing, or holds a file that cannot be read, the
# worker refuses every Run as not ready.
apiVersion: v1
kind: ConfigMap
metadata:
  name: {{ include "continuo.worker.policyConfigMapName" . }}
  namespace: {{ .Release.Namespace | quote }}
  labels:
    {{- include "continuo.labels" . | nindent 4 }}
    app.kubernetes.io/name: worker
data:
  policy.yaml: |
    {{- include "continuo.worker.policy" . | nindent 4 }}
{{- end -}}

{{/* The worker's settings ConfigMap: its key paused is the customer's pause
switch (worker.paused), its key maxJobSize the maximum Job size
(worker.maxJobSize). */}}
{{- define "continuo.objects.workerSettings" -}}
# The worker's settings the customer changes while it runs. Its key paused
# (worker.paused) is the customer's pause switch: while it is "true" the
# worker takes no new Run, each failing worker_not_ready, and the Jobs
# already running finish. Its key maxJobSize (worker.maxJobSize) is the most
# memory and CPU a team may ask for one of its nodes, as JSON. The worker
# watches this ConfigMap by name and applies a change within seconds, with no
# restart; no checksum of it is on the worker's pod, so changing it rolls no
# pod.
apiVersion: v1
kind: ConfigMap
metadata:
  name: {{ include "continuo.worker.settingsConfigMapName" . }}
  namespace: {{ .Release.Namespace | quote }}
  labels:
    {{- include "continuo.labels" . | nindent 4 }}
    app.kubernetes.io/name: worker
data:
  paused: {{ dig "paused" false (.Values.worker | default dict) | toString | quote }}
  {{- with include "continuo.worker.maxJobSize" . }}
  maxJobSize: {{ . | quote }}
  {{- end }}
{{- end -}}

{{/* The Job ServiceAccount every Job pod runs under
(continuo.worker.jobServiceAccount), with no Role, no RoleBinding and no
token mounted. */}}
{{- define "continuo.objects.jobServiceAccount" -}}
{{- $jobSA := include "continuo.worker.jobServiceAccount" . | fromJson }}
apiVersion: v1
kind: ServiceAccount
metadata:
  name: {{ $jobSA.name | quote }}
  namespace: {{ .Release.Namespace | quote }}
  labels:
    {{- include "continuo.labels" . | nindent 4 }}
    app.kubernetes.io/name: {{ $jobSA.name | quote }}
  {{- with $jobSA.annotations }}
  annotations:
    {{- toYaml . | nindent 4 }}
  {{- end }}
automountServiceAccountToken: false
{{- with $jobSA.imagePullSecrets }}
imagePullSecrets:
  {{- toYaml . | nindent 2 }}
{{- end }}
{{- end -}}

{{/* The Job network policy: the NetworkPolicy that admits the pods of the
worker's Jobs and check Jobs to its file port and its telemetry port, and the
one that limits where they connect (continuo.jobNetwork.egress). The chart renders it while
continuo.jobNetwork.enabled. */}}
{{- define "continuo.objects.jobNetwork" -}}
# The pods of the worker's Jobs reach the worker's file port, where their
# stage steps read and write files, and its telemetry port, where their
# telemetry processes send, and so do the pods of its check Jobs: the network
# policy check's Job tries both. Both kinds carry the label
# continuo.dev/job-network; no other pod is admitted to the two ports.
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: {{ include "continuo.fullname" . }}-allow-worker-files
  namespace: {{ .Release.Namespace | quote }}
  labels:
    {{- include "continuo.labels" . | nindent 4 }}
spec:
  podSelector:
    matchLabels:
      app.kubernetes.io/instance: {{ .Release.Name | quote }}
      app.kubernetes.io/name: worker
  policyTypes: ["Ingress"]
  ingress:
    - from:
        - podSelector:
            matchExpressions:
              - key: continuo.dev/job-network
                operator: Exists
      ports:
        - port: {{ include "continuo.worker.filePort" . }}
        - port: {{ include "continuo.worker.telemetryPort" . }}
---
# The Job network policy: the pods of the worker's Jobs, which run the teams'
# code, and of its check Jobs may connect only to the cluster's DNS, the
# worker's file port and telemetry port, the chart's own warehouse
# (continuo.jobNetwork.chartEgress) and networkPolicy.jobs.destinations,
# never to the Kubernetes API server or a cloud metadata address
# (continuo.jobNetwork.egress). The worker labels every pod of both kinds
# continuo.dev/job-network, so the network policy check's Job runs under this
# very policy: without it, the check's pod reaches the API server and the
# worker takes no work.
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: {{ include "continuo.fullname" . }}-job-egress
  namespace: {{ .Release.Namespace | quote }}
  labels:
    {{- include "continuo.labels" . | nindent 4 }}
  annotations:
    ignore-check.kube-linter.io/dangling-networkpolicy: >-
      The worker creates the Jobs and check Jobs whose pods this policy
      selects; no chart workload carries their label.
spec:
  podSelector:
    matchExpressions:
      - key: continuo.dev/job-network
        operator: Exists
  policyTypes: ["Egress"]
  egress:
    {{- include "continuo.jobNetwork.egress" . | nindent 4 }}
{{- end -}}

{{/* The worker's admission policy and its binding (worker.admissionPolicy).
The chart renders them while continuo.worker.admissionPolicyInstalled. */}}
{{- define "continuo.objects.workerAdmissionPolicy" -}}
{{- $name := include "continuo.worker.admissionPolicyName" . }}
{{- $jobSA := include "continuo.worker.jobServiceAccount" . | fromJson }}
{{- $setupJobs := include "continuo.worker.setupJobNames" . | fromJsonArray }}
{{- $allowedImages := splitList "," (include "continuo.worker.allowedImages" .) }}
# The worker's admission policy (worker.admissionPolicy): Kubernetes checks
# the worker's rules a second time on every Job created in the release's
# namespace, whoever creates it, and keeps a Job's pod template and deadline
# as they were created, so a worker that is broken, or broken into, still
# cannot create a Job outside them. Each validation of a creation repeats a
# rule the worker applies to a recipe (docs/arch/components/worker.md,
# "Admission policy"). Its settings are the worker's own: the Job ServiceAccount, the
# longest deadline, the repositories images may come from and each project's
# secret roles.
apiVersion: admissionregistration.k8s.io/v1
kind: ValidatingAdmissionPolicy
metadata:
  name: {{ $name }}
  labels:
    {{- include "continuo.labels" . | nindent 4 }}
    app.kubernetes.io/name: worker
spec:
  failurePolicy: Fail
  matchConstraints:
    resourceRules:
      - apiGroups: ["batch"]
        apiVersions: ["v1"]
        operations: ["CREATE", "UPDATE"]
        resources: ["jobs"]
  {{- with $setupJobs }}
  matchConditions:
    # The chart's own setup Jobs (continuo.worker.setupJobNames), which Helm
    # creates with the rights of whoever installs the chart and which mount
    # the install's own Secrets, are left out by their labels, but only for a
    # requester who may delete this policy's binding, and so could switch the
    # policy off anyway. The worker's ServiceAccount is never left out.
    - name: not-a-setup-job-of-the-chart
      expression: >-
        request.userInfo.username == {{ printf "system:serviceaccount:%s:worker" $.Release.Namespace | toJson }} ||
        !(object.metadata.?labels[?'app.kubernetes.io/instance'].orValue('') == {{ $.Release.Name | toJson }} &&
        object.metadata.?labels[?'app.kubernetes.io/name'].orValue('') in [{{ range $i, $job := . }}{{ if $i }}, {{ end }}'{{ $job }}'{{ end }}]) ||
        !authorizer.group('admissionregistration.k8s.io').resource('validatingadmissionpolicybindings').name({{ $name | toJson }}).check('delete').allowed()
  {{- end }}
  variables:
    # The worker's settings.
    - name: jobServiceAccount
      expression: >-
        {{ $jobSA.name | toJson }}
    - name: maxDeadlineSeconds
      expression: >-
        {{ include "continuo.worker.maxDeadlineSeconds" . }}
    # The repositories a Job's images may come from (WORKER_ALLOWED_IMAGES),
    # each read as the worker reads one: a registry host, in lower case, with
    # index.docker.io as docker.io; or a host and a path; or a Docker Hub
    # namespace, under docker.io.
    - name: allowedRepositories
      expression: >-
        {{ $allowedImages | toJson }}.map(e, e.endsWith('/') ? e.substring(0, e.size() - 1) : e).map(e,
        {'entry': e, 'first': e.split('/')[0].lowerAscii()}).map(x,
        x.first.contains('.') || x.first.contains(':') || x.first == 'localhost'
        ? (x.first == 'index.docker.io' ? 'docker.io' : x.first) + (x.entry.contains('/') ? x.entry.substring(x.entry.indexOf('/')) : '')
        : 'docker.io/' + x.entry)
    # The Secrets worker.secretRoles maps for each project (WORKER_SECRET_ROLES):
    # the Secret of each role, and the api_secret list.
    - name: secretsByProject
      expression: >-
        {{ include "continuo.worker.secretsByProject" . }}
    # The project the Job names, whose secret roles the worker mapped
    # (continuo-worker/project), and the Secrets it may get.
    - name: project
      expression: >-
        object.metadata.?annotations[?'continuo-worker/project'].orValue('')
    - name: projectSecrets
      expression: >-
        variables.secretsByProject[?variables.project].orValue([])
    # The Job's pod, and its init containers and containers. A pod template
    # holds no ephemeral container: Kubernetes refuses one there.
    - name: pod
      expression: >-
        object.spec.template.spec
    - name: containers
      expression: >-
        variables.pod.?initContainers.orValue([]) + variables.pod.containers
    # Every Secret the pod names: a Secret volume, an image pull Secret, and
    # each container's envFrom and secretKeyRef.
    - name: containerSecrets
      expression: >-
        variables.containers.map(c,
        c.?envFrom.orValue([]).filter(e, has(e.secretRef)).map(e, e.secretRef.?name.orValue('')) +
        c.?env.orValue([]).filter(e, has(e.valueFrom) && has(e.valueFrom.secretKeyRef)).map(e, e.valueFrom.secretKeyRef.?name.orValue(''))
        ).map(l, l.join(',')).filter(s, s != '').join(',').split(',').filter(s, s != '')
    - name: namedSecrets
      expression: >-
        variables.pod.?volumes.orValue([]).filter(v, has(v.secret)).map(v, v.secret.?secretName.orValue('')) +
        variables.pod.?imagePullSecrets.orValue([]).map(s, s.?name.orValue('')) +
        variables.containerSecrets
    - name: unmappedSecrets
      expression: >-
        variables.namedSecrets.filter(s, !(s in variables.projectSecrets))
    # The volumes that hold the pod token: the projected ones whose only source
    # is a ServiceAccount token for continuo's worker (the audience the worker
    # asks for, TokenAudience in worker/domain/telemetry).
    - name: podTokenVolumes
      expression: >-
        variables.pod.?volumes.orValue([]).filter(v, v.?projected.?sources[?0].?serviceAccountToken.?audience.orValue('') == 'continuo-worker' &&
        v.projected.sources.size() == 1).map(v, v.name)
    # The volumes that are neither an emptyDir with a size limit, nor a Secret,
    # nor the pod token.
    - name: otherVolumes
      expression: >-
        variables.pod.?volumes.orValue([]).filter(v, !((has(v.emptyDir) && has(v.emptyDir.sizeLimit)) || has(v.secret) ||
        v.name in variables.podTokenVolumes)).map(v, v.name)
    # The containers that mount the pod token besides the main one, the first of
    # the pod's containers.
    - name: otherTokenContainers
      expression: >-
        variables.containers.filter(c, c.name != variables.pod.containers[0].name &&
        c.?volumeMounts.orValue([]).exists(m, m.name in variables.podTokenVolumes)).map(c, c.name)
    # Each container's image and its repository, read as the worker reads an
    # image reference (worker/domain/imageref): the name before the digest
    # and the tag; its first part, when a '/' follows it, is the registry host
    # when it holds a '.' or a ':' or is localhost, in lower case and with
    # index.docker.io as docker.io; otherwise the name lies on docker.io. A
    # single word on docker.io lies under library/. A reference that does not
    # follow the grammar has no repository.
    - name: images
      expression: >-
        variables.containers.map(c, {'image': string(c.image), 'name': string(c.image).split('@')[0]}).map(x,
        {'image': x.image, 'name': x.name.lastIndexOf(':') > x.name.lastIndexOf('/') ? x.name.substring(0, x.name.lastIndexOf(':')) : x.name}).map(x,
        {'image': x.image, 'name': x.name, 'first': x.name.split('/')[0].lowerAscii()}).map(x,
        {'image': x.image, 'repository':
        !x.image.matches(r'^(?:(?:[a-zA-Z0-9](?:[a-zA-Z0-9-]*[a-zA-Z0-9])?(?:\.[a-zA-Z0-9](?:[a-zA-Z0-9-]*[a-zA-Z0-9])?)+(?::[0-9]+)?|[a-zA-Z0-9](?:[a-zA-Z0-9-]*[a-zA-Z0-9])?:[0-9]+|[Ll][Oo][Cc][Aa][Ll][Hh][Oo][Ss][Tt])/[a-z0-9]+(?:(?:[._]|__|-+)[a-z0-9]+)*(?:/[a-z0-9]+(?:(?:[._]|__|-+)[a-z0-9]+)*)*|[a-z0-9]+(?:(?:_|__|-+)[a-z0-9]+)*(?:/[a-z0-9]+(?:(?:[._]|__|-+)[a-z0-9]+)*)+|[a-z0-9]+(?:(?:[._]|__|-+)[a-z0-9]+)*)(?::[0-9A-Za-z_][0-9A-Za-z_.-]{0,127})?(?:@sha256:[0-9a-f]{64})?$') ? '' :
        x.name.contains('/') && (x.first.contains('.') || x.first.contains(':') || x.first == 'localhost')
        ? (x.first == 'index.docker.io' ? 'docker.io' : x.first) + x.name.substring(x.name.indexOf('/'))
        : 'docker.io/' + x.name}).map(x,
        {'image': x.image, 'repository': x.repository.startsWith('docker.io/') && !x.repository.substring(10).contains('/')
        ? 'docker.io/library/' + x.repository.substring(10) : x.repository})
    # The images named by no sha256 digest, and those that lie under none of
    # the allowed repositories.
    - name: undigestedImages
      expression: >-
        variables.containers.map(c, string(c.image)).filter(i, !i.matches(r'^[^@]*@sha256:[0-9a-f]{64}$'))
    - name: disallowedImages
      expression: >-
        variables.images.filter(x, x.repository == '' ||
        !variables.allowedRepositories.exists(a, x.repository == a || x.repository.startsWith(a + '/'))).map(x, x.image)
    # The containers that break a Restricted control the message names.
    - name: privilegedContainers
      expression: >-
        variables.containers.filter(c, c.?securityContext.?privileged.orValue(false)).map(c, c.name)
    - name: escalatingContainers
      expression: >-
        variables.containers.filter(c, c.?securityContext.?allowPrivilegeEscalation.orValue(true) != false).map(c, c.name)
    - name: capableContainers
      expression: >-
        variables.containers.filter(c, !('ALL' in c.?securityContext.?capabilities.?drop.orValue([])) ||
        c.?securityContext.?capabilities.?add.orValue([]).exists(a, a != 'NET_BIND_SERVICE')).map(c, c.name)
  validations:
    # A Job keeps the pod template and the deadline it was created with: the
    # worker's own changes are its notes and labels on the Job and its
    # time-to-live, so a worker that is broken cannot take a Job outside the
    # rules after its creation (a suspended Job's template takes new
    # scheduling settings, labels and annotations, an AppArmor one among
    # them).
    - expression: >-
        request.operation != 'UPDATE' || (object.spec.template == oldObject.spec.template &&
        object.spec.?activeDeadlineSeconds.orValue(-1) == oldObject.spec.?activeDeadlineSeconds.orValue(-1))
      message: "a Job's pod template and deadline do not change once it exists"
    # The Job ServiceAccount, with no token for the Kubernetes API.
    - expression: >-
        request.operation != 'CREATE' || (variables.pod.?serviceAccountName.orValue('') == variables.jobServiceAccount &&
        variables.pod.?serviceAccount.orValue(variables.jobServiceAccount) == variables.jobServiceAccount)
      messageExpression: >-
        'the Job runs under the ServiceAccount ' + variables.pod.?serviceAccountName.orValue('default') +
        ', not the Job ServiceAccount ' + variables.jobServiceAccount + ' ({{ $jobSA.setting }})'
    - expression: >-
        request.operation != 'CREATE' || (variables.pod.?automountServiceAccountToken.orValue(true) == false)
      message: "the Job's pod mounts a Kubernetes token: its automountServiceAccountToken must be false"
    # Only scratch folders, each with a size limit, Secrets and the pod token.
    - expression: >-
        request.operation != 'CREATE' || (variables.otherVolumes.size() == 0)
      messageExpression: >-
        'the Job mounts volumes that are neither an emptyDir with a sizeLimit, nor a Secret, nor the pod token: ' + variables.otherVolumes.join(', ')
    # The pod token in the main container alone.
    - expression: >-
        request.operation != 'CREATE' || (variables.otherTokenContainers.size() == 0)
      messageExpression: >-
        'containers other than the main one mount the pod token: ' + variables.otherTokenContainers.join(', ')
    # Only the Secrets of the Job's own project.
    - expression: >-
        request.operation != 'CREATE' || (variables.unmappedSecrets.size() == 0)
      messageExpression: >-
        'the Job names Secrets that worker.secretRoles maps to no role of ' +
        (variables.project == '' ? 'its project: it names no project (continuo-worker/project)' : 'its project ' + variables.project) + ': ' +
        variables.unmappedSecrets.join(', ')
    # A deadline, of at least a second and at most the longest.
    - expression: >-
        request.operation != 'CREATE' || (has(object.spec.activeDeadlineSeconds) && object.spec.activeDeadlineSeconds > 0 &&
        object.spec.activeDeadlineSeconds <= variables.maxDeadlineSeconds)
      messageExpression: >-
        'the Job has ' + (has(object.spec.activeDeadlineSeconds) ? 'a deadline of ' + string(object.spec.activeDeadlineSeconds) + ' seconds' : 'no deadline') +
        ': every Job has one, of 1 to ' + string(variables.maxDeadlineSeconds) + ' seconds (worker.recipes.maxDeadlineSeconds)'
    # Images by sha256 digest, from the repositories the worker allows.
    - expression: >-
        request.operation != 'CREATE' || (variables.undigestedImages.size() == 0)
      messageExpression: >-
        'images not named by a sha256 digest: ' + variables.undigestedImages.join(', ')
    - expression: >-
        request.operation != 'CREATE' || (variables.disallowedImages.size() == 0)
      messageExpression: >-
        'images outside the repositories the worker allows (worker.recipes.allowedImages): ' + variables.disallowedImages.join(', ')
    # Kubernetes' Restricted settings: each control of the Restricted Pod
    # Security Standard, its Baseline ones included, on every container,
    # whatever operating system the pod names.
    - expression: >-
        request.operation != 'CREATE' || (!variables.pod.?securityContext.?windowsOptions.?hostProcess.orValue(false) &&
        variables.containers.all(c, !c.?securityContext.?windowsOptions.?hostProcess.orValue(false)))
      message: "Restricted settings: the Job's pod runs a Windows HostProcess container"
    - expression: >-
        request.operation != 'CREATE' || (!variables.pod.?hostNetwork.orValue(false) && !variables.pod.?hostPID.orValue(false) && !variables.pod.?hostIPC.orValue(false))
      message: "Restricted settings: the Job's pod shares the node's network, process or IPC namespace"
    - expression: >-
        request.operation != 'CREATE' || (variables.privilegedContainers.size() == 0)
      messageExpression: >-
        'Restricted settings: privileged containers: ' + variables.privilegedContainers.join(', ')
    - expression: >-
        request.operation != 'CREATE' || (variables.escalatingContainers.size() == 0)
      messageExpression: >-
        'Restricted settings: containers that do not set allowPrivilegeEscalation to false: ' + variables.escalatingContainers.join(', ')
    - expression: >-
        request.operation != 'CREATE' || (variables.capableContainers.size() == 0)
      messageExpression: >-
        'Restricted settings: containers that do not drop ALL capabilities or add one other than NET_BIND_SERVICE: ' +
        variables.capableContainers.join(', ')
    - expression: >-
        request.operation != 'CREATE' || (variables.pod.?securityContext.?runAsNonRoot.orValue(true) &&
        variables.containers.all(c, c.?securityContext.?runAsNonRoot.orValue(variables.pod.?securityContext.?runAsNonRoot.orValue(false))))
      message: "Restricted settings: the pod, or a container it does not cover, does not set runAsNonRoot to true"
    - expression: >-
        request.operation != 'CREATE' || (variables.pod.?securityContext.?runAsUser.orValue(1) != 0 && variables.containers.all(c, c.?securityContext.?runAsUser.orValue(1) != 0))
      message: "Restricted settings: the pod or a container sets runAsUser to 0"
    - expression: >-
        request.operation != 'CREATE' || (variables.pod.?securityContext.?seccompProfile.?type.orValue('') in ['', 'RuntimeDefault', 'Localhost'] &&
        variables.containers.all(c, c.?securityContext.?seccompProfile.?type.orValue(variables.pod.?securityContext.?seccompProfile.?type.orValue('')) in ['RuntimeDefault', 'Localhost']))
      message: "Restricted settings: the pod, or a container it does not cover, sets no seccomp profile of type RuntimeDefault or Localhost"
    - expression: >-
        request.operation != 'CREATE' || (variables.pod.?securityContext.?appArmorProfile.?type.orValue('RuntimeDefault') in ['RuntimeDefault', 'Localhost'] &&
        variables.containers.all(c, c.?securityContext.?appArmorProfile.?type.orValue('RuntimeDefault') in ['RuntimeDefault', 'Localhost']) &&
        object.spec.template.?metadata.?annotations.orValue({}).all(k, !k.startsWith('container.apparmor.security.beta.kubernetes.io/') ||
        object.spec.template.metadata.annotations[k] in ['', 'runtime/default'] || object.spec.template.metadata.annotations[k].startsWith('localhost/')))
      message: "Restricted settings: the pod or a container sets an AppArmor profile other than RuntimeDefault or Localhost"
    - expression: >-
        request.operation != 'CREATE' || (variables.pod.?securityContext.?seLinuxOptions.?type.orValue('') in ['', 'container_t', 'container_init_t', 'container_kvm_t', 'container_engine_t'] &&
        variables.pod.?securityContext.?seLinuxOptions.?user.orValue('') == '' && variables.pod.?securityContext.?seLinuxOptions.?role.orValue('') == '' &&
        variables.containers.all(c, c.?securityContext.?seLinuxOptions.?type.orValue('') in ['', 'container_t', 'container_init_t', 'container_kvm_t', 'container_engine_t'] &&
        c.?securityContext.?seLinuxOptions.?user.orValue('') == '' && c.?securityContext.?seLinuxOptions.?role.orValue('') == ''))
      message: "Restricted settings: the pod or a container sets an SELinux user, role or type the standard does not allow"
    - expression: >-
        request.operation != 'CREATE' || (variables.containers.all(c, c.?securityContext.?procMount.orValue('Default') == 'Default'))
      message: "Restricted settings: a container sets a procMount other than Default"
    - expression: >-
        request.operation != 'CREATE' || (variables.pod.?securityContext.?sysctls.orValue([]).all(s, s.name in ['kernel.shm_rmid_forced', 'net.ipv4.ip_local_port_range',
        'net.ipv4.ip_unprivileged_port_start', 'net.ipv4.tcp_syncookies', 'net.ipv4.ping_group_range', 'net.ipv4.ip_local_reserved_ports',
        'net.ipv4.tcp_keepalive_time', 'net.ipv4.tcp_fin_timeout', 'net.ipv4.tcp_keepalive_intvl', 'net.ipv4.tcp_keepalive_probes',
        'net.ipv4.tcp_rmem', 'net.ipv4.tcp_wmem']))
      message: "Restricted settings: the pod sets a sysctl outside the safe set"
    - expression: >-
        request.operation != 'CREATE' || (variables.containers.all(c, c.?ports.orValue([]).all(p, p.?hostPort.orValue(0) == 0)))
      message: "Restricted settings: a container uses a host port"
    - expression: >-
        request.operation != 'CREATE' || (variables.containers.all(c,
        [c.?livenessProbe, c.?readinessProbe, c.?startupProbe].all(p, p.?httpGet.?host.orValue('') == '' && p.?tcpSocket.?host.orValue('') == '') &&
        [c.?lifecycle.?postStart, c.?lifecycle.?preStop].all(h, h.?httpGet.?host.orValue('') == '' && h.?tcpSocket.?host.orValue('') == '')))
      message: "Restricted settings: a container's probe or lifecycle handler names a host"
---
apiVersion: admissionregistration.k8s.io/v1
kind: ValidatingAdmissionPolicyBinding
metadata:
  name: {{ $name }}
  labels:
    {{- include "continuo.labels" . | nindent 4 }}
    app.kubernetes.io/name: worker
spec:
  policyName: {{ $name }}
  validationActions: [Deny]
  # The release's namespace only, where the worker creates its Jobs.
  matchResources:
    namespaceSelector:
      matchLabels:
        kubernetes.io/metadata.name: {{ .Release.Namespace | quote }}
{{- end -}}

{{/* The NetworkPolicy that admits the namespaces
metrics.scrapeNamespaceSelector names to the metrics port of every component
the chart serves metrics from (continuo.metrics.components, which each chart
defines: the worker alone in continuo-worker), and to no other port. Empty
while the selector is: with networkPolicy.enabled the chart then admits no
scraper. */}}
{{- define "continuo.objects.metricsScrape" -}}
{{- with (.Values.metrics | default dict).scrapeNamespaceSelector -}}
# Admits the namespaces metrics.scrapeNamespaceSelector names to the metrics
# port of every component in continuo.metrics.components, and to no other port.
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: {{ include "continuo.fullname" $ }}-allow-metrics-scrape
  namespace: {{ $.Release.Namespace | quote }}
  labels:
    {{- include "continuo.labels" $ | nindent 4 }}
spec:
  podSelector:
    matchLabels:
      app.kubernetes.io/instance: {{ $.Release.Name | quote }}
    matchExpressions:
      - key: app.kubernetes.io/name
        operator: In
        values: {{ include "continuo.metrics.components" $ }}
  policyTypes: ["Ingress"]
  ingress:
    - from:
        - namespaceSelector:
            {{- toYaml . | nindent 12 }}
      ports:
        - port: {{ include "continuo.metrics.port" $ }}
{{- end -}}
{{- end -}}
