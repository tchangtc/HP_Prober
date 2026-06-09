{{- define "prober.fullname" -}}
{{- printf "%s-prober" .Release.Name }}
{{- end }}

{{- define "prober.labels" -}}
app.kubernetes.io/name: prober
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/version: {{ .Chart.AppVersion }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{- define "prober.selectorLabels" -}}
app.kubernetes.io/name: prober
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}
