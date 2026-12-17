{{/*
The Job network policy (networkPolicy.jobs): what the pods of the worker's Jobs
(labelled continuo.dev/worker) and of its check Jobs (labelled
continuo.dev/worker-check) may connect to. deploy/JOB-NETWORK.md explains it to
an operator.
*/}}

{{/* "true" while the chart installs the Job network policy: networkPolicy is
on and the chart installs the worker. The worker reads it as
WORKER_JOB_NETWORK_POLICY, which switches its network policy check on. */}}
{{- define "continuo.jobNetwork.enabled" -}}
{{- if and .Values.networkPolicy.enabled (eq (include "continuo.worker.enabled" .) "true") -}}true{{- end -}}
{{- end -}}

{{/* The ranges no Job pod may reach, which the chart cuts out of every cidr
destination: those no pod reaches directly ("continuo.egress.neverDirect": the
unspecified network, loopback, link-local, where cloud metadata services answer,
169.254.169.254 among them, the other cloud metadata addresses and IPv4-mapped
IPv6 addresses), and the NAT64 forms (64:ff9b::/96) of its IPv4 ranges. A JSON
list of {cidr, what}. */}}
{{- define "continuo.jobNetwork.never" -}}
{{- concat (include "continuo.egress.neverDirect" . | fromJsonArray) (list
    (dict "cidr" "64:ff9b::/104" "what" "NAT64 of the unspecified network")
    (dict "cidr" "64:ff9b::7f00:0/104" "what" "NAT64 of loopback")
    (dict "cidr" "64:ff9b::a9fe:0/112" "what" "NAT64 of link-local, where cloud metadata services answer")
    (dict "cidr" "64:ff9b::6464:64c8/128" "what" "NAT64 of a cloud metadata address")
    (dict "cidr" "64:ff9b::a83f:8110/128" "what" "NAT64 of a cloud metadata address"))
  | toJson -}}
{{- end -}}

{{/* "true" when a range parsed by "continuo.egress.parseCidr" lies inside the
IPv4-mapped range ::ffff:0:0/96. Its addresses stand for IPv4 ones: a
connection to such an address leaves the pod as IPv4, to the IPv4 address it
stands for, and the API server takes such a range in no except list.
Call: include "continuo.jobNetwork.ipv4Mapped" $parsed */}}
{{- define "continuo.jobNetwork.ipv4Mapped" -}}
{{- $mapped := include "continuo.egress.parseCidr" "::ffff:0:0/96" | fromJson -}}
{{- if and (include "continuo.egress.cidrsOverlap" (dict "a" . "b" $mapped)) (ge (int .prefix) 96) -}}true{{- end -}}
{{- end -}}

{{/* The ranges the chart cuts out of every cidr destination, as a JSON list of
{cidr, what, inExcept, parsed}: "continuo.jobNetwork.never" and each range of
networkPolicy.jobs.apiServerAddresses, an IPv4 one with its NAT64 form
("continuo.jobNetwork.nat64"), through which a pod on a cluster with NAT64
reaches it. inExcept is false for the IPv4-mapped
range ("continuo.jobNetwork.ipv4Mapped"): the chart refuses a destination
inside it but writes it into no except list, and the IPv4 ranges here cut the
addresses it stands for. The render fails, naming the entry, on an address
that is not a range by the rules of "continuo.egress.parseCidr", and on one
inside the IPv4-mapped range, which no except list may hold. */}}
{{- define "continuo.jobNetwork.cut" -}}
{{- $jobs := (.Values.networkPolicy | default dict).jobs | default dict -}}
{{- $servers := $jobs.apiServerAddresses | default list -}}
{{- if not (kindIs "slice" $servers) -}}
{{- fail (printf "networkPolicy.jobs.apiServerAddresses must be a list of address ranges such as 172.20.0.10/32, got %s" (toJson $servers)) -}}
{{- end -}}
{{- $out := list -}}
{{- range include "continuo.jobNetwork.never" . | fromJsonArray -}}
{{- $c := include "continuo.egress.parseCidr" .cidr | fromJson -}}
{{- $out = append $out (dict "cidr" .cidr "what" .what "inExcept" (not (include "continuo.jobNetwork.ipv4Mapped" $c)) "parsed" $c) -}}
{{- end -}}
{{- range $server := $servers -}}
{{- $c := include "continuo.egress.parseCidr" $server | fromJson -}}
{{- if $c.problem -}}
{{- fail (printf "networkPolicy.jobs.apiServerAddresses entry %q %s; write each address of the API server as a range such as 172.20.0.10/32" (toString $server) $c.problem) -}}
{{- end -}}
{{- if include "continuo.jobNetwork.ipv4Mapped" $c -}}
{{- fail (printf "networkPolicy.jobs.apiServerAddresses entry %q is an IPv4-mapped IPv6 address; write the IPv4 address itself, such as 172.20.0.10/32" (toString $server)) -}}
{{- end -}}
{{- $out = append $out (dict "cidr" (lower $server) "what" "an address of the Kubernetes API server (networkPolicy.jobs.apiServerAddresses)" "inExcept" true "parsed" $c) -}}
{{- if eq (int $c.family) 4 -}}
{{- $form := include "continuo.jobNetwork.nat64" $server -}}
{{- $out = append $out (dict "cidr" $form "what" "the NAT64 form of an address of the Kubernetes API server (networkPolicy.jobs.apiServerAddresses)" "inExcept" true "parsed" (include "continuo.egress.parseCidr" $form | fromJson)) -}}
{{- end -}}
{{- end -}}
{{- $out | toJson -}}
{{- end -}}

{{/* The NAT64 form of an IPv4 range written a.b.c.d/p, with no address bit set
past p: the range of the well-known NAT64 prefix 64:ff9b::/96 that stands for
its addresses, 64:ff9b::<a.b.c.d as two groups>/(96+p), in canonical form.
Call: include "continuo.jobNetwork.nat64" "172.20.0.10/32" */}}
{{- define "continuo.jobNetwork.nat64" -}}
{{- $parts := splitList "/" . -}}
{{- $o := splitList "." (first $parts) -}}
{{- $hi := add (mul (atoi (index $o 0)) 256) (atoi (index $o 1)) -}}
{{- $lo := add (mul (atoi (index $o 2)) 256) (atoi (index $o 3)) -}}
{{- $address := "64:ff9b::" -}}
{{- if $hi -}}
{{- $address = printf "64:ff9b::%x:%x" $hi $lo -}}
{{- else if $lo -}}
{{- $address = printf "64:ff9b::%x" $lo -}}
{{- end -}}
{{- printf "%s/%d" $address (add 96 (atoi (last $parts))) -}}
{{- end -}}

{{/* The destinations of networkPolicy.jobs.destinations, checked and as the
Job network policy renders them, a JSON list of entries of two kinds:
- {kind: "cidr", cidr, except, ports}: an address range outside the cluster,
  with except the ranges of "continuo.jobNetwork.cut" that lie inside it and
  an except list may hold;
- {kind: "pods", namespace, podLabels, ports}: pods of the cluster, namespace
  empty for the release namespace and podLabels empty for every pod of the
  namespace.
The render fails, naming the entry, on an entry that is neither, a cidr the
rules of "continuo.egress.parseCidr" do not take or that lies wholly inside a
range of "continuo.jobNetwork.cut", and ports that are not a non-empty list of
whole numbers from 1 to 65535.
Call: include "continuo.jobNetwork.destinations" $ | fromJsonArray */}}
{{- define "continuo.jobNetwork.destinations" -}}
{{- $jobs := (.Values.networkPolicy | default dict).jobs | default dict -}}
{{- $listed := $jobs.destinations | default list -}}
{{- if not (kindIs "slice" $listed) -}}
{{- fail (printf "networkPolicy.jobs.destinations must be a list of entries, got %s" (toJson $listed)) -}}
{{- end -}}
{{- $cut := include "continuo.jobNetwork.cut" . | fromJsonArray -}}
{{- $hint := "Write each entry as {cidr: <address>/<prefix length>, ports: [<port>, ...]} for addresses outside the cluster, or {podLabels: {<label>: <value>}, namespace: <namespace>, ports: [<port>, ...]} for pods of the cluster (deploy/JOB-NETWORK.md)" -}}
{{- $out := list -}}
{{- range $i, $entry := $listed -}}
{{- $shown := printf "networkPolicy.jobs.destinations[%d] %s" $i (toJson $entry) -}}
{{- if not (kindIs "map" $entry) -}}
{{- fail (printf "%s is not an object. %s" $shown $hint) -}}
{{- end -}}
{{- if not (kindIs "slice" $entry.ports) -}}
{{- fail (printf "%s has no list of ports. %s" $shown $hint) -}}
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
{{- $keys := keys $entry | sortAlpha | join "," -}}
{{- if hasKey $entry "cidr" -}}
{{- if ne $keys "cidr,ports" -}}
{{- fail (printf "%s must have exactly the keys cidr and ports. %s" $shown $hint) -}}
{{- end -}}
{{- if not (kindIs "string" $entry.cidr) -}}
{{- fail (printf "%s has a cidr that is not a string. %s" $shown $hint) -}}
{{- end -}}
{{- $c := include "continuo.egress.parseCidr" $entry.cidr | fromJson -}}
{{- if $c.problem -}}
{{- fail (printf "%s: its cidr %q %s. %s" $shown $entry.cidr $c.problem $hint) -}}
{{- end -}}
{{- $except := list -}}
{{- range $cut -}}
{{- if include "continuo.egress.cidrsOverlap" (dict "a" $c "b" .parsed) -}}
{{- if le (int .parsed.prefix) (int $c.prefix) -}}
{{- fail (printf "%s: its cidr %q lies inside %s (%s), which no Job pod may reach" $shown $entry.cidr .cidr .what) -}}
{{- end -}}
{{- if .inExcept -}}
{{- $except = append $except .cidr -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- $out = append $out (dict "kind" "cidr" "cidr" (lower $entry.cidr) "except" (uniq $except) "ports" (uniq $ports)) -}}
{{- else -}}
{{- if not (or (hasKey $entry "podLabels") (hasKey $entry "namespace")) -}}
{{- fail (printf "%s names neither a cidr nor pods (podLabels, namespace). %s" $shown $hint) -}}
{{- end -}}
{{- range $k := keys $entry -}}
{{- if not (has $k (list "namespace" "podLabels" "ports")) -}}
{{- fail (printf "%s has the key %s; a pod destination has only namespace, podLabels and ports. %s" $shown $k $hint) -}}
{{- end -}}
{{- end -}}
{{- $namespace := "" -}}
{{- if hasKey $entry "namespace" -}}
{{- if not (and (kindIs "string" $entry.namespace) (regexMatch "^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$" $entry.namespace)) -}}
{{- fail (printf "%s has a namespace that is not a namespace's name. %s" $shown $hint) -}}
{{- end -}}
{{- $namespace = $entry.namespace -}}
{{- end -}}
{{- $labels := dict -}}
{{- if hasKey $entry "podLabels" -}}
{{- if not (and (kindIs "map" $entry.podLabels) $entry.podLabels) -}}
{{- fail (printf "%s has podLabels that are not a non-empty map of labels. %s" $shown $hint) -}}
{{- end -}}
{{- range $k, $v := $entry.podLabels -}}
{{- if not (kindIs "string" $v) -}}
{{- fail (printf "%s has the label %s with a value that is not a string; quote it. %s" $shown $k $hint) -}}
{{- end -}}
{{- end -}}
{{- $labels = $entry.podLabels -}}
{{- end -}}
{{- $out = append $out (dict "kind" "pods" "namespace" $namespace "podLabels" $labels "ports" (uniq $ports)) -}}
{{- end -}}
{{- end -}}
{{- $out | toJson -}}
{{- end -}}

{{/* Fails the render while the chart installs the Job network policy, the
warehouse is anywhere but the bundled Postgres (postgresql.enabled false, or
validation.engine not postgres) and networkPolicy.jobs.destinations is empty:
the policy would let no Job pod reach the warehouse. */}}
{{- define "continuo.jobNetwork.assert" -}}
{{- if eq (include "continuo.jobNetwork.enabled" .) "true" -}}
{{- $bundled := and .Values.postgresql.enabled (eq ((.Values.validation | default dict).engine | default "postgres") "postgres") -}}
{{- if and (not $bundled) (not (include "continuo.jobNetwork.destinations" . | fromJsonArray)) -}}
{{- fail (printf "networkPolicy.jobs.destinations is empty, but the warehouse is not the bundled Postgres (postgresql.enabled=%v, validation.engine=%q): the Job network policy would let no Job pod reach it. List where Job pods may connect there, the warehouse and anything else your Jobs read, e.g. [{cidr: 10.20.0.0/16, ports: [5432]}] (deploy/JOB-NETWORK.md), or set networkPolicy.enabled=false on a cluster that enforces no NetworkPolicy" .Values.postgresql.enabled ((.Values.validation | default dict).engine | default "postgres")) -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{/* The egress rules of the Job network policy, as YAML list items with no
indentation: the cluster's DNS ("continuo.egress.dnsRule"), the worker's pod
on its file port, the bundled Postgres (with postgresql.enabled) on 5432, and
each destination of "continuo.jobNetwork.destinations" on its TCP ports. */}}
{{- define "continuo.jobNetwork.egress" -}}
{{ include "continuo.egress.dnsRule" . }}
- to:
    - podSelector:
        matchLabels:
          {{- include "continuo.selectorLabels" (dict "root" . "name" "worker") | nindent 10 }}
  ports:
    - protocol: TCP
      port: {{ include "continuo.worker.filePort" . }}
{{- if .Values.postgresql.enabled }}
- to:
    - podSelector:
        matchLabels:
          {{- include "continuo.selectorLabels" (dict "root" . "name" "postgresql") | nindent 10 }}
  ports:
    - protocol: TCP
      port: 5432
{{- end }}
{{- range include "continuo.jobNetwork.destinations" . | fromJsonArray }}
- to:
    {{- if eq .kind "cidr" }}
    - ipBlock:
        cidr: {{ .cidr | quote }}
        {{- with .except }}
        except:
          {{- range . }}
          - {{ . | quote }}
          {{- end }}
        {{- end }}
    {{- else if and .namespace .podLabels }}
    - namespaceSelector:
        matchLabels:
          kubernetes.io/metadata.name: {{ .namespace | quote }}
      podSelector:
        matchLabels:
          {{- toYaml .podLabels | nindent 10 }}
    {{- else if .namespace }}
    - namespaceSelector:
        matchLabels:
          kubernetes.io/metadata.name: {{ .namespace | quote }}
    {{- else }}
    - podSelector:
        matchLabels:
          {{- toYaml .podLabels | nindent 10 }}
    {{- end }}
  ports:
    {{- range .ports }}
    - protocol: TCP
      port: {{ . }}
    {{- end }}
{{- end }}
{{- end -}}
