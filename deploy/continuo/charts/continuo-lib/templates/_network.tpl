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

