{{/* The install notes on the worker's admission policy
(worker.admissionPolicy), which both charts print: why the chart left it out,
and, on an upgrade that installs it, what Kubernetes now refuses. */}}
{{- define "continuo.notes.workerAdmissionPolicy" -}}
{{- if eq (include "continuo.worker.admissionPolicyLeftOut" .) "true" }}

WORKER ADMISSION POLICY LEFT OUT
  The worker's admission policy (worker.admissionPolicy) is not installed:
  Kubernetes does not check the worker's rules a second time, and only the
  worker applies them to the Jobs it creates.
{{- if ne (include "continuo.worker.admissionPolicyServed" .) "true" }}
  - The cluster runs Kubernetes {{ .Capabilities.KubeVersion.Version }}, and the policy needs
    Kubernetes 1.30 or later: upgrade the cluster.
{{- end }}
{{- if ne (include "continuo.imageDigestsRecorded" .) "true" }}
  - This chart names continuo's images by tag: its files/image-digests.yaml
    records no digest, as in a chart from the source tree. The policy admits
    only images named by digest, so it would refuse the worker's own Jobs:
    install the published chart, which records the digests, or record them
    in this one (scripts/release/pin-image-digests.sh <chart> <tag> <owner>).
{{- end }}
  Then run helm upgrade to install it, or set worker.admissionPolicy.mode=off
  to leave it out on purpose.
{{- end }}

{{- if and .Release.IsUpgrade (eq (include "continuo.worker.admissionPolicyInstalled" .) "true") }}

WORKER ADMISSION POLICY
  Kubernetes refuses every Job created in namespace "{{ .Release.Namespace }}" that
  breaks the worker's rules, whoever creates it, and any later change to such
  a Job's pod template or deadline (worker.admissionPolicy, the policy
  {{ include "continuo.worker.admissionPolicyName" . }}).
{{- if include "continuo.worker.setupJobNames" . | fromJsonArray }} The chart's own setup Jobs are left
  out when Helm creates them with the rights of whoever installs the chart,
  who may delete the policy's binding.
{{- end }}
  A Job another tool of yours creates here (a CronJob's, or CloudNativePG's
  when it bootstraps a cluster) is refused when it breaks a rule, and so is a
  tool's change to a Job's pod template or deadline (Kueue starting a
  suspended Job on chosen nodes): run such a tool's Jobs in another
  namespace, or set worker.admissionPolicy.mode=off.
{{- end }}
{{- end -}}
