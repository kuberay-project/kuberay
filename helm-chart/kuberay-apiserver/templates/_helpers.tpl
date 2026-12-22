{{/*
Expand the name of the chart.
*/}}
{{- define "kuberay-apiserver.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Create a default fully qualified app name.
We truncate at 63 chars because some Kubernetes name fields are limited to this (by the DNS naming spec).
If release name contains chart name it will be used as a full name.
*/}}
{{- define "kuberay-apiserver.fullname" -}}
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
{{- define "kuberay-apiserver.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Common labels
*/}}
{{- define "kuberay-apiserver.labels" -}}
helm.sh/chart: {{ include "kuberay-apiserver.chart" . }}
{{ include "kuberay-apiserver.selectorLabels" . }}
{{- if .Chart.AppVersion }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
{{- end }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{/*
Selector labels
*/}}
{{- define "kuberay-apiserver.selectorLabels" -}}
app.kubernetes.io/name: {{ include "kuberay-apiserver.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{/*
Create the name of the service account to use
*/}}
{{- define "kuberay-apiserver.serviceAccountName" -}}
{{- if .Values.serviceAccount.create }}
{{- default (include "kuberay-apiserver.fullname" .) .Values.serviceAccount.name }}
{{- else }}
{{- default "default" .Values.serviceAccount.name }}
{{- end }}
{{- end }}

{{/*
Effective bind address for the APIServer HTTP and gRPC listeners.
Defaults to 127.0.0.1 when `security` is configured and `bindAddress` is empty.
*/}}
{{- define "kuberay-apiserver.effectiveBindAddress" -}}
{{- if .Values.bindAddress -}}
{{- .Values.bindAddress -}}
{{- else if .Values.security -}}
127.0.0.1
{{- end -}}
{{- end }}

{{/*
Returns "true" when the effective bind address is a loopback address.
*/}}
{{- define "kuberay-apiserver.isLoopbackBind" -}}
{{- $addr := include "kuberay-apiserver.effectiveBindAddress" . | trim -}}
{{- if or (eq $addr "127.0.0.1") (eq $addr "::1") (eq $addr "[::1]") (eq $addr "localhost") (hasPrefix "127." $addr) -}}
true
{{- end -}}
{{- end }}

{{/*
Container port for the APIServer HTTP listener.
*/}}
{{- define "kuberay-apiserver.httpContainerPort" -}}
{{- $port := 8888 -}}
{{- range .Values.containerPort -}}
  {{- if eq .name "http" -}}
    {{- $port = .containerPort -}}
  {{- end -}}
{{- end -}}
{{- $port -}}
{{- end }}

{{/*
Container port for the APIServer gRPC listener.
*/}}
{{- define "kuberay-apiserver.grpcContainerPort" -}}
{{- $port := 8887 -}}
{{- range .Values.containerPort -}}
  {{- if eq .name "grpc" -}}
    {{- $port = .containerPort -}}
  {{- end -}}
{{- end -}}
{{- $port -}}
{{- end }}

{{/*
Local HTTP port exposed by the configured proxy sidecar.
*/}}
{{- define "kuberay-apiserver.securityHttpLocalPort" -}}
{{- $env := ((.Values.security | default dict).env | default dict) -}}
{{- $env.HTTP_LOCAL_PORT | default 8988 -}}
{{- end }}

{{/*
Local gRPC port exposed by the configured proxy sidecar.
*/}}
{{- define "kuberay-apiserver.securityGrpcLocalPort" -}}
{{- $env := ((.Values.security | default dict).env | default dict) -}}
{{- $env.GRPC_LOCAL_PORT | default 8987 -}}
{{- end }}

{{/*
Dedicated health probe port used when binding to loopback.
*/}}
{{- define "kuberay-apiserver.healthProbePort" -}}
{{- ((.Values.healthProbe | default dict).port | default 8889) -}}
{{- end }}
