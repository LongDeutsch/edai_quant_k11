{{- define "mcp-features.labels" -}}
app: quant-mcp
app.kubernetes.io/name: quant-mcp
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/part-of: quant-edai
quant-edai.io/stack: stack-c
{{- end -}}
