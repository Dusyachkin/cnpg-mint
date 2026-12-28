{{/*
Expand the name of the chart.
*/}}
{{- define "cnpg-mint.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Create a default fully qualified app name.
*/}}
{{- define "cnpg-mint.fullname" -}}
{{- if .Values.fullnameOverride }}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- $name := default .Chart.Name .Values.nameOverride }}
{{- if contains $name .Release.Name }}
{{- .Release.Name | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" }}
{{- end }}
{{- end }}
{{- end }}

{{/*
Create chart name and version as used by the chart label.
*/}}
{{- define "cnpg-mint.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Common labels
*/}}
{{- define "cnpg-mint.labels" -}}
helm.sh/chart: {{ include "cnpg-mint.chart" . }}
{{ include "cnpg-mint.selectorLabels" . }}
{{- if .Chart.AppVersion }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
{{- end }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{/*
Selector labels
*/}}
{{- define "cnpg-mint.selectorLabels" -}}
app.kubernetes.io/name: {{ include "cnpg-mint.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
control-plane: controller-manager
{{- end }}

{{/*
Create the name of the service account to use
*/}}
{{- define "cnpg-mint.serviceAccountName" -}}
{{- if .Values.serviceAccount.create }}
{{- default (printf "%s-controller-manager" (include "cnpg-mint.fullname" .)) .Values.serviceAccount.name }}
{{- else }}
{{- default "default" .Values.serviceAccount.name }}
{{- end }}
{{- end }}

{{/*
Manager container image
*/}}
{{- define "cnpg-mint.image" -}}
{{- printf "%s:%s" .Values.image.repository (default .Chart.AppVersion .Values.image.tag) }}
{{- end }}

{{/*
Verification worker container image
*/}}
{{- define "cnpg-mint.workerImage" -}}
{{- printf "%s:%s" .Values.worker.image.repository (default .Chart.AppVersion .Values.worker.image.tag) }}
{{- end }}

{{/*
Effective metrics port
*/}}
{{- define "cnpg-mint.metricsPort" -}}
{{- if .Values.metrics.port }}
{{- .Values.metrics.port }}
{{- else if .Values.metrics.secure }}
{{- 8443 }}
{{- else }}
{{- 8080 }}
{{- end }}
{{- end }}

{{/*
Effective metrics port name
*/}}
{{- define "cnpg-mint.metricsPortName" -}}
{{- if .Values.metrics.secure }}https{{- else }}http{{- end }}
{{- end }}

{{/*
DNS egress ports (UDP and TCP) for quarantine NetworkPolicies
*/}}
{{- define "cnpg-mint.dnsEgressPorts" -}}
{{- $dnsPorts := .Values.quarantineNetworkPolicies.dnsPorts -}}
{{- if empty $dnsPorts -}}
{{- $dnsPorts = list 53 -}}
{{- end -}}
{{- range $i, $port := $dnsPorts -}}
{{- if $i }}
{{ end -}}
- protocol: UDP
  port: {{ $port }}
- protocol: TCP
  port: {{ $port }}
{{- end -}}
{{- end }}

{{/*
Kubernetes API server egress rule for quarantine NetworkPolicies
*/}}
{{- define "cnpg-mint.kubeApiServerEgressRule" -}}
{{- $apiPorts := .Values.quarantineNetworkPolicies.kubeApiServer.ports -}}
{{- if and (empty $apiPorts) .Values.quarantineNetworkPolicies.kubeApiServer.port -}}
{{- $apiPorts = list .Values.quarantineNetworkPolicies.kubeApiServer.port -}}
{{- end -}}
{{- with .Values.quarantineNetworkPolicies.kubeApiServer.cidrs -}}
- to:
    {{- range . }}
    - ipBlock:
        cidr: {{ . | quote }}
    {{- end }}
  {{- with $apiPorts }}
  ports:
    {{- range . }}
    - protocol: TCP
      port: {{ . }}
    {{- end }}
  {{- end }}
{{- end }}
{{- end }}
