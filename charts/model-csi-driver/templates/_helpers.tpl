{{/*
Expand the name of the chart.
*/}}
{{- define "model-csi-driver.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Create a default fully qualified app name.
We truncate at 63 chars because some Kubernetes name fields are limited to this (by the DNS naming spec).
If release name contains chart name it will be used as a full name.
*/}}
{{- define "model-csi-driver.fullname" -}}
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
{{- define "model-csi-driver.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Common labels
*/}}
{{- define "model-csi-driver.labels" -}}
helm.sh/chart: {{ include "model-csi-driver.chart" . }}
{{ include "model-csi-driver.selectorLabels" . }}
{{- if .Chart.AppVersion }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
{{- end }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{/*
Selector labels
*/}}
{{- define "model-csi-driver.selectorLabels" -}}
app.kubernetes.io/name: {{ include "model-csi-driver.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{/*
Create the name of the service account to use
*/}}
{{- define "model-csi-driver.serviceAccountName" -}}
{{- if .Values.serviceAccount.create }}
{{- default (include "model-csi-driver.fullname" .) .Values.serviceAccount.name }}
{{- else }}
{{- default "default" .Values.serviceAccount.name }}
{{- end }}
{{- end }}

{{/*
Driver settings that are only read at startup, empty if none is set
*/}}
{{- define "model-csi-driver.listenerConfig" -}}
{{- with .Values.config.metricsAddr }}
metrics_addr: {{ . | quote }}
{{- end }}
{{- with .Values.config.externalCSIEndpoint }}
external_csi_endpoint: {{ . | quote }}
{{- end }}
{{- with .Values.config.traceEndpoint }}
trace_endpoint: {{ . | quote }}
{{- end }}
{{- with .Values.config.pprofAddr }}
pprof_addr: {{ . | quote }}
{{- end }}
{{- end }}

{{/*
Host directory of the Dragonfly socket, empty if there is none to mount or if
rootDir or volumeMounts already covers it (a duplicate mountPath is rejected)
*/}}
{{- define "model-csi-driver.dragonflyDir" -}}
{{- with (.Values.config.pullConfig).dragonfly_endpoint }}
{{- $path := (urlParse .).path }}
{{- if not $path }}
{{- fail (printf "config.pullConfig.dragonfly_endpoint %q must be a socket URL such as unix:///var/run/dragonfly/dfdaemon.sock" .) }}
{{- end }}
{{- $dir := dir $path }}
{{- if eq $dir "/" }}
{{- fail (printf "config.pullConfig.dragonfly_endpoint %q must not be directly in /, its directory is mounted from the host" .) }}
{{- end }}
{{- $rootDir := clean $.Values.config.rootDir }}
{{- $covered := or (eq $dir $rootDir) (hasPrefix (printf "%s/" $rootDir) $dir) }}
{{- range $.Values.volumeMounts }}
{{- if eq (clean .mountPath) $dir }}
{{- $covered = true }}
{{- end }}
{{- end }}
{{- if not $covered }}
{{- $dir }}
{{- end }}
{{- end }}
{{- end }}
