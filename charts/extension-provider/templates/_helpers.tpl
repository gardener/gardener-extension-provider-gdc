{{- define "name" -}}
{{- if .Values.gardener.runtimeCluster.enabled -}}
gardener-extension-provider-gdch-runtime
{{- else -}}
gardener-extension-provider-gdch
{{- end }}
{{- end -}}

{{- define "labels.app.key" -}}
app.kubernetes.io/name
{{- end -}}
{{- define "labels.app.value" -}}
{{ include "name" . }}
{{- end -}}

{{- define "labels" -}}
{{ include "labels.app.key" . }}: {{ include "labels.app.value" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}

{{-  define "image" -}}
  {{- if hasPrefix "sha256:" .Values.image.tag }}
  {{- printf "%s@%s" .Values.image.repository .Values.image.tag }}
  {{- else }}
  {{- printf "%s:%s" .Values.image.repository .Values.image.tag }}
  {{- end }}
{{- end }}

{{- define "deploymentversion" -}}
apps/v1
{{- end -}}

{{- /*
usablePort renders the entry of .Values.usablePorts at the given index, or the given default when
the list is shorter. gardenlet sets .Values.usablePorts for extensions it deploys.
Usage: {{ include "usablePort" (dict "ctx" . "index" 0 "default" 8080) }}
*/ -}}
{{- define "usablePort" -}}
{{- $ports := .ctx.Values.usablePorts | default list -}}
{{- if gt (len $ports) .index -}}
{{- index $ports .index -}}
{{- else -}}
{{- .default -}}
{{- end -}}
{{- end -}}

{{- /*
The port values may be plain numbers (as in older values files and `--set` overrides) or templates
such as "{{ index .Values.usablePorts 0 }}". toString makes both acceptable to tpl.
*/ -}}
{{- define "metricsPort" -}}
{{- tpl (toString .Values.metricsPort) . -}}
{{- end -}}

{{- define "healthPort" -}}
{{- tpl (toString .Values.healthPort) . -}}
{{- end -}}

{{- define "webhookServerPort" -}}
{{- tpl (toString .Values.webhookConfig.serverPort) . -}}
{{- end -}}

{{- /*
metricsEnabled is "true" when a metrics port is configured. An empty or zero port disables the
metrics endpoint, as it did when metricsPort was a number.
*/ -}}
{{- define "metricsEnabled" -}}
{{- $port := include "metricsPort" . -}}
{{- if and $port (ne $port "0") }}true{{ end -}}
{{- end -}}
