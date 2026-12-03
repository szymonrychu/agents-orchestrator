{{/*
Chosen Postgres sources. Returns a comma separated list of the sources that are set.
*/}}
{{- define "agents-orchestrator.postgresSources" -}}
{{- $s := list -}}
{{- if .Values.cnpg.enabled }}{{ $s = append $s "cnpg.enabled" }}{{ end -}}
{{- if .Values.postgres.existingSecret }}{{ $s = append $s "postgres.existingSecret" }}{{ end -}}
{{- if .Values.postgres.url }}{{ $s = append $s "postgres.url" }}{{ end -}}
{{- if and .Values.postgres.host .Values.postgres.user .Values.postgres.database }}{{ $s = append $s "postgres.host/user/database" }}{{ end -}}
{{- join "," $s -}}
{{- end }}

{{/*
Validated Postgres source name: one of cnpg, existingSecret, url, parts.
*/}}
{{- define "agents-orchestrator.postgresSource" -}}
{{- $sources := splitList "," (include "agents-orchestrator.postgresSources" .) | compact -}}
{{- if eq (len $sources) 0 -}}
{{- fail "agents-orchestrator: a Postgres connection is required: set postgres.url, postgres.host/user/database/password, postgres.existingSecret, or cnpg.enabled=true" -}}
{{- else if gt (len $sources) 1 -}}
{{- fail (printf "agents-orchestrator: exactly one Postgres source may be set, got %s" (join ", " $sources)) -}}
{{- end -}}
{{- index (dict "cnpg.enabled" "cnpg" "postgres.existingSecret" "existingSecret" "postgres.url" "url" "postgres.host/user/database" "parts") (first $sources) -}}
{{- end }}

{{/*
The connection URI stored in the chart database Secret (sources url and parts).
*/}}
{{- define "agents-orchestrator.databaseUri" -}}
{{- $p := .Values.postgres -}}
{{- if $p.url -}}
{{- $p.url -}}
{{- else -}}
{{- $uri := printf "postgresql://%s:%s@%s:%v/%s" (urlquery $p.user | replace "+" "%20") (urlquery $p.password | replace "+" "%20") $p.host $p.port $p.database -}}
{{- if $p.sslmode }}{{ $uri = printf "%s?sslmode=%s" $uri $p.sslmode }}{{ end -}}
{{- $uri -}}
{{- end -}}
{{- end }}

{{/*
ORCH_DATABASE_URL env entry from the resolved source.
*/}}
{{- define "agents-orchestrator.databaseUrlEnv" -}}
{{- $source := include "agents-orchestrator.postgresSource" . -}}
- name: ORCH_DATABASE_URL
  valueFrom:
    secretKeyRef:
{{- if eq $source "cnpg" }}
      name: {{ include "agents-orchestrator.fullname" . }}-db-app
      key: uri
{{- else if eq $source "existingSecret" }}
      name: {{ .Values.postgres.existingSecret }}
      key: {{ .Values.postgres.existingSecretKey | default "uri" }}
{{- else }}
      name: {{ include "agents-orchestrator.fullname" . }}-database
      key: uri
{{- end }}
{{- end }}

{{/* Name of the Secret holding the master key. */}}
{{- define "agents-orchestrator.masterKeySecretName" -}}
{{- if .Values.masterKey.existingSecret -}}
{{- .Values.masterKey.existingSecret -}}
{{- else if .Values.masterKey.value -}}
{{- include "agents-orchestrator.fullname" . }}-master-key
{{- else -}}
{{- fail "agents-orchestrator: masterKey is required: set masterKey.value or masterKey.existingSecret" -}}
{{- end -}}
{{- end }}

{{/* Name of the Secret holding the Claude OAuth token. */}}
{{- define "agents-orchestrator.claudeSecretName" -}}
{{- if .Values.claude.existingSecret -}}
{{- .Values.claude.existingSecret -}}
{{- else if .Values.claude.token -}}
{{- include "agents-orchestrator.fullname" . }}-claude
{{- else -}}
{{- fail "agents-orchestrator: claude is required: set claude.token or claude.existingSecret" -}}
{{- end -}}
{{- end }}

{{/*
Container env shared by every component: envFrom the settings ConfigMap, the database
URL and the master key. Include inside a container with nindent.
*/}}
{{- define "agents-orchestrator.env" -}}
envFrom:
  - configMapRef:
      name: {{ include "agents-orchestrator.fullname" . }}-settings
env:
{{ include "agents-orchestrator.databaseUrlEnv" . | indent 2 }}
  - name: ORCH_MASTER_KEY
    valueFrom:
      secretKeyRef:
        name: {{ include "agents-orchestrator.masterKeySecretName" . }}
        key: {{ .Values.masterKey.existingSecretKey | default "master-key" }}
{{- if or .Values.serviceApi.existingSecret .Values.serviceApi.tokenHashes }}
  - name: ORCH_SERVICE_TOKENS
    valueFrom:
      secretKeyRef:
        name: {{ include "agents-orchestrator.serviceTokensSecretName" . }}
        key: {{ .Values.serviceApi.existingSecretKey | default "service-tokens" }}
{{- end }}
{{- if .Values.serviceApi.scopes }}
  - name: ORCH_SERVICE_SCOPES
    value: {{ .Values.serviceApi.scopes | toJson | quote }}
{{- end }}
{{- end }}

{{/* Name of the Secret holding ORCH_SERVICE_TOKENS: existingSecret wins over the chart Secret. */}}
{{- define "agents-orchestrator.serviceTokensSecretName" -}}
{{- default (printf "%s-services" (include "agents-orchestrator.fullname" .)) .Values.serviceApi.existingSecret -}}
{{- end }}

{{/* CSV name:sha256hex of serviceApi.tokenHashes sorted by name; a malformed hash fails the render. */}}
{{- define "agents-orchestrator.serviceTokensCsv" -}}
{{- $pairs := list -}}
{{- range $name := keys .Values.serviceApi.tokenHashes | sortAlpha -}}
{{- $hash := index $.Values.serviceApi.tokenHashes $name | toString -}}
{{- if not (regexMatch "^[0-9a-f]{64}$" $hash) -}}
{{- fail (printf "agents-orchestrator: serviceApi.tokenHashes.%s must be 64 lowercase hex characters (sha256)" $name) -}}
{{- end -}}
{{- $pairs = append $pairs (printf "%s:%s" $name $hash) -}}
{{- end -}}
{{- join "," $pairs -}}
{{- end }}

{{/*
"true" when the chat relay is configured, empty when it is off. chat.url and a token source
(chat.token or chat.existingSecret) go together; one without the other fails the render.
*/}}
{{- define "agents-orchestrator.chatEnabled" -}}
{{- $token := or .Values.chat.token .Values.chat.existingSecret -}}
{{- if and .Values.chat.url $token -}}
true
{{- else if or .Values.chat.url $token -}}
{{- fail "agents-orchestrator: set chat.url together with chat.token or chat.existingSecret, or none of them" -}}
{{- end -}}
{{- end }}

{{/* Name of the Secret holding ORCH_CHAT_TOKEN: existingSecret wins over the chart Secret. */}}
{{- define "agents-orchestrator.chatSecretName" -}}
{{- default (printf "%s-chat" (include "agents-orchestrator.fullname" .)) .Values.chat.existingSecret -}}
{{- end }}

{{/*
ORCH_CHAT_URL and ORCH_CHAT_TOKEN env entries, always together (Settings refuses one without the
other). The main containers of api (serves the chat relay), ingester (runs the envelope relay
worker, which sends upstream with the pair) and reconciler (renders the envelope prompt and hook
into session ConfigMaps when settings.chat_available) include this; never the shared ConfigMap, the
migrate init containers or the dispatcher. Empty when the chat relay is off.
*/}}
{{- define "agents-orchestrator.chatEnv" -}}
{{- if include "agents-orchestrator.chatEnabled" . -}}
- name: ORCH_CHAT_URL
  value: {{ .Values.chat.url | quote }}
- name: ORCH_CHAT_TOKEN
  valueFrom:
    secretKeyRef:
      name: {{ include "agents-orchestrator.chatSecretName" . }}
      key: {{ .Values.chat.existingSecretKey | default "chat-token" }}
{{- end -}}
{{- end }}

{{/*
"true" when the taskboard relay is configured, empty when it is off. taskboard.url and a token source
(taskboard.token or taskboard.existingSecret) go together; one without the other fails the render.
*/}}
{{- define "agents-orchestrator.taskboardEnabled" -}}
{{- $token := or .Values.taskboard.token .Values.taskboard.existingSecret -}}
{{- if and .Values.taskboard.url $token -}}
true
{{- else if or .Values.taskboard.url $token -}}
{{- fail "agents-orchestrator: set taskboard.url together with taskboard.token or taskboard.existingSecret, or none of them" -}}
{{- end -}}
{{- end }}

{{/* Name of the Secret holding ORCH_TASKBOARD_TOKEN: existingSecret wins over the chart Secret. */}}
{{- define "agents-orchestrator.taskboardSecretName" -}}
{{- default (printf "%s-taskboard" (include "agents-orchestrator.fullname" .)) .Values.taskboard.existingSecret -}}
{{- end }}

{{/*
ORCH_TASKBOARD_URL and ORCH_TASKBOARD_TOKEN env entries, always together (Settings refuses one without the
other). Only the api main container, which serves the taskboard relay, includes this; never the shared
ConfigMap, the migrate init containers or the other components. Empty when the taskboard relay is off.
*/}}
{{- define "agents-orchestrator.taskboardEnv" -}}
{{- if include "agents-orchestrator.taskboardEnabled" . -}}
- name: ORCH_TASKBOARD_URL
  value: {{ .Values.taskboard.url | quote }}
- name: ORCH_TASKBOARD_TOKEN
  valueFrom:
    secretKeyRef:
      name: {{ include "agents-orchestrator.taskboardSecretName" . }}
      key: {{ .Values.taskboard.existingSecretKey | default "taskboard-token" }}
{{- end -}}
{{- end }}

{{/*
"true" when the mindmap relay is configured, empty when it is off. mindmap.url and a token source
(mindmap.token or mindmap.existingSecret) go together; one without the other fails the render.
*/}}
{{- define "agents-orchestrator.mindmapEnabled" -}}
{{- $token := or .Values.mindmap.token .Values.mindmap.existingSecret -}}
{{- if and .Values.mindmap.url $token -}}
true
{{- else if or .Values.mindmap.url $token -}}
{{- fail "agents-orchestrator: set mindmap.url together with mindmap.token or mindmap.existingSecret, or none of them" -}}
{{- end -}}
{{- end }}

{{/* Name of the Secret holding ORCH_MINDMAP_TOKEN: existingSecret wins over the chart Secret. */}}
{{- define "agents-orchestrator.mindmapSecretName" -}}
{{- default (printf "%s-mindmap" (include "agents-orchestrator.fullname" .)) .Values.mindmap.existingSecret -}}
{{- end }}

{{/*
ORCH_MINDMAP_URL and ORCH_MINDMAP_TOKEN env entries, always together (Settings refuses one without the
other). Only the api main container (serves the mindmap relay) and the reconciler main container
(renders each session's any-mcp config, so it needs settings.mindmap_available to grant the mindmap tools)
include this; never the shared ConfigMap, the migrate init containers or the other components. Empty when the mindmap relay is off.
*/}}
{{- define "agents-orchestrator.mindmapEnv" -}}
{{- if include "agents-orchestrator.mindmapEnabled" . -}}
- name: ORCH_MINDMAP_URL
  value: {{ .Values.mindmap.url | quote }}
- name: ORCH_MINDMAP_TOKEN
  valueFrom:
    secretKeyRef:
      name: {{ include "agents-orchestrator.mindmapSecretName" . }}
      key: {{ .Values.mindmap.existingSecretKey | default "mindmap-token" }}
{{- end -}}
{{- end }}

{{/*
"true" when the Open WebUI relay is configured, empty when it is off. openwebui.url and a token
source (openwebui.token or openwebui.existingSecret) go together; one without the other fails the
render.
*/}}
{{- define "agents-orchestrator.openwebuiEnabled" -}}
{{- $token := or .Values.openwebui.token .Values.openwebui.existingSecret -}}
{{- if and .Values.openwebui.url $token -}}
true
{{- else if or .Values.openwebui.url $token -}}
{{- fail "agents-orchestrator: set openwebui.url together with openwebui.token or openwebui.existingSecret, or none of them" -}}
{{- end -}}
{{- end }}

{{/* Name of the Secret holding ORCH_OPENWEBUI_TOKEN: existingSecret wins over the chart Secret. */}}
{{- define "agents-orchestrator.openwebuiSecretName" -}}
{{- default (printf "%s-openwebui" (include "agents-orchestrator.fullname" .)) .Values.openwebui.existingSecret -}}
{{- end }}

{{/*
ORCH_OPENWEBUI_URL and ORCH_OPENWEBUI_TOKEN env entries, always together (Settings refuses one
without the other). Only the api main container (serves the relay) includes this. Empty when the
relay is off.
*/}}
{{- define "agents-orchestrator.openwebuiEnv" -}}
{{- if include "agents-orchestrator.openwebuiEnabled" . -}}
- name: ORCH_OPENWEBUI_URL
  value: {{ .Values.openwebui.url | quote }}
- name: ORCH_OPENWEBUI_TOKEN
  valueFrom:
    secretKeyRef:
      name: {{ include "agents-orchestrator.openwebuiSecretName" . }}
      key: {{ .Values.openwebui.existingSecretKey | default "openwebui-token" }}
{{- end -}}
{{- end }}

{{/*
"true" when the usage gate is configured, empty when it is off. usage.url and a token source
(usage.token or usage.existingSecret) go together; one without the other fails the render.
*/}}
{{- define "agents-orchestrator.usageEnabled" -}}
{{- $u := .Values.usage | default dict -}}
{{- $token := or $u.token $u.existingSecret -}}
{{- if and $u.url $token -}}
true
{{- else if or $u.url $token -}}
{{- fail "agents-orchestrator: set usage.url together with usage.token or usage.existingSecret, or none of them" -}}
{{- end -}}
{{- end }}

{{/* Name of the Secret holding ORCH_USAGE_TOKEN: existingSecret wins over the chart Secret. */}}
{{- define "agents-orchestrator.usageSecretName" -}}
{{- default (printf "%s-usage" (include "agents-orchestrator.fullname" .)) (.Values.usage | default dict).existingSecret -}}
{{- end }}

{{/*
ORCH_USAGE_URL and ORCH_USAGE_TOKEN env entries, always together (Settings refuses one without the
other). Only the api main container, which serves the usage gate, includes this; never the shared
ConfigMap, the migrate init containers or the other components. Empty when the gate is off.
*/}}
{{- define "agents-orchestrator.usageEnv" -}}
{{- if include "agents-orchestrator.usageEnabled" . -}}
- name: ORCH_USAGE_URL
  value: {{ .Values.usage.url | quote }}
- name: ORCH_USAGE_TOKEN
  valueFrom:
    secretKeyRef:
      name: {{ include "agents-orchestrator.usageSecretName" . }}
      key: {{ .Values.usage.existingSecretKey | default "usage-token" }}
{{- end -}}
{{- end }}

{{/*
"true" when the agents-vault client is configured, empty when it is off. vault.url and a token source
(vault.token or vault.existingSecret) go together; one without the other fails the render.
*/}}
{{- define "agents-orchestrator.vaultEnabled" -}}
{{- $u := .Values.vault | default dict -}}
{{- $token := or $u.token $u.existingSecret -}}
{{- if and $u.url $token -}}
true
{{- else if or $u.url $token -}}
{{- fail "agents-orchestrator: set vault.url together with vault.token or vault.existingSecret, or none of them" -}}
{{- end -}}
{{- end }}

{{/* Name of the Secret holding ORCH_VAULT_TOKEN: existingSecret wins over the chart Secret. */}}
{{- define "agents-orchestrator.vaultSecretName" -}}
{{- default (printf "%s-vault" (include "agents-orchestrator.fullname" .)) (.Values.vault | default dict).existingSecret -}}
{{- end }}

{{/*
ORCH_VAULT_URL and ORCH_VAULT_TOKEN env entries, always together (Settings refuses one without the
other). Only the api main container, which serves the agents-vault client, includes this; never the shared
ConfigMap, the migrate init containers or the other components. Empty when the vault is off.
*/}}
{{- define "agents-orchestrator.vaultEnv" -}}
{{- if include "agents-orchestrator.vaultEnabled" . -}}
- name: ORCH_VAULT_URL
  value: {{ .Values.vault.url | quote }}
- name: ORCH_VAULT_TOKEN
  valueFrom:
    secretKeyRef:
      name: {{ include "agents-orchestrator.vaultSecretName" . }}
      key: {{ .Values.vault.existingSecretKey | default "vault-token" }}
{{- end -}}
{{- end }}

{{/*
Admin relay upstreams (admin.webhook, admin.schedule, admin.connector, admin.history). Each needs url together
with a token source (token or existingSecret); one without the other fails the render. Emits
"<name>" lines for the configured ones.
*/}}
{{- define "agents-orchestrator.adminUpstreams" -}}
{{- range $name := list "webhook" "schedule" "connector" "history" -}}
{{- $cfg := index ($.Values.admin | default dict) $name | default dict -}}
{{- $token := or $cfg.token $cfg.existingSecret -}}
{{- if and $cfg.url $token }}
{{ $name }}
{{- else if or $cfg.url $token }}
{{- fail (printf "agents-orchestrator: set admin.%s.url together with admin.%s.token or admin.%s.existingSecret, or none of them" $name $name $name) -}}
{{- end -}}
{{- end -}}
{{- end }}

{{/* Name of the Secret holding ORCH_<NAME>_TOKEN of admin upstream .name: existingSecret wins. */}}
{{- define "agents-orchestrator.adminSecretName" -}}
{{- $cfg := index (.root.Values.admin | default dict) .name | default dict -}}
{{- default (printf "%s-admin-%s" (include "agents-orchestrator.fullname" .root) .name) $cfg.existingSecret -}}
{{- end }}

{{/*
ORCH_WEBHOOK/SCHEDULE/CONNECTOR/HISTORY _URL and _TOKEN env entries, each pair together. Only the api main
container includes this; never the ConfigMap, the init containers or the other components.
*/}}
{{- define "agents-orchestrator.adminEnv" -}}
{{- range $name := splitList "\n" (include "agents-orchestrator.adminUpstreams" . | trim) -}}
{{- if $name }}
{{- $cfg := index ($.Values.admin | default dict) $name }}
- name: ORCH_{{ upper $name }}_URL
  value: {{ $cfg.url | quote }}
- name: ORCH_{{ upper $name }}_TOKEN
  valueFrom:
    secretKeyRef:
      name: {{ include "agents-orchestrator.adminSecretName" (dict "root" $ "name" $name) }}
      key: {{ $cfg.existingSecretKey | default "token" }}
{{- end }}
{{- end -}}
{{- end }}

{{/*
"true" when the settings discard hook is configured, empty when it is off. discardHook.url and a
token source (discardHook.token or discardHook.existingSecret) go together; one without the other
fails the render.
*/}}
{{- define "agents-orchestrator.discardHookEnabled" -}}
{{- $h := .Values.discardHook | default dict -}}
{{- $token := or $h.token $h.existingSecret -}}
{{- if and $h.url $token -}}
true
{{- else if or $h.url $token -}}
{{- fail "agents-orchestrator: set discardHook.url together with discardHook.token or discardHook.existingSecret, or none of them" -}}
{{- end -}}
{{- end }}

{{/* Name of the Secret holding ORCH_DISCARD_HOOK_TOKEN: existingSecret wins over the chart Secret. */}}
{{- define "agents-orchestrator.discardHookSecretName" -}}
{{- default (printf "%s-discard-hook" (include "agents-orchestrator.fullname" .)) (.Values.discardHook | default dict).existingSecret -}}
{{- end }}

{{/*
ORCH_DISCARD_HOOK_TOKEN env entry. Only the reconciler main container, which delivers the hook,
includes this; never the ConfigMap, the init containers or the other components (the URL is in the
ConfigMap). Empty when the hook is off.
*/}}
{{- define "agents-orchestrator.discardHookEnv" -}}
{{- if include "agents-orchestrator.discardHookEnabled" . -}}
- name: ORCH_DISCARD_HOOK_TOKEN
  valueFrom:
    secretKeyRef:
      name: {{ include "agents-orchestrator.discardHookSecretName" . }}
      key: {{ .Values.discardHook.existingSecretKey | default "token" }}
{{- end -}}
{{- end }}

{{/*
ORCH_AGENT_API_URL: the cluster-internal agents Service URL, unless env.ORCH_AGENT_API_URL overrides it.
*/}}
{{- define "agents-orchestrator.agentApiUrl" -}}
{{- default (printf "http://%s-agents.%s.svc:%v" (include "agents-orchestrator.fullname" .) .Release.Namespace .Values.agentApi.port) (index .Values.env "ORCH_AGENT_API_URL") -}}
{{- end }}

{{/*
"true" when agent usage forwarding is configured, empty when it is off. agentUsage.url and
agentUsage.secretName go together; one without the other fails the render. The Secret is
only named here: the chart never holds the ingest token.
*/}}
{{- define "agents-orchestrator.agentUsageEnabled" -}}
{{- $u := .Values.agentUsage | default dict -}}
{{- if and $u.url $u.secretName -}}
true
{{- else if or $u.url $u.secretName -}}
{{- fail "agents-orchestrator: set agentUsage.url together with agentUsage.secretName, or none of them" -}}
{{- end -}}
{{- end }}
