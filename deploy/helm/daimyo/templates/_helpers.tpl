{{- /* Shared labels, names and helpers. */ -}}
{{- /* The Secret holding the database owner's password (key `password`).
       With the bundled CNPG Cluster the operator generates the owner's
       password into `<clusterName>-app` at bootstrap; `secrets.postgres` is
       only the `postgres` superuser's (`superuserSecret`). Without CNPG the
       owner password comes from `secrets.postgres`. */ -}}
{{- define "daimyo.ownerSecret" -}}
{{- if .Values.cnpg.enabled -}}
{{- printf "%s-app" .Values.cnpg.clusterName -}}
{{- else -}}
{{- .Values.secrets.postgres -}}
{{- end -}}
{{- end -}}

{{- define "daimyo.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "daimyo.fullname" -}}
{{- if .Values.fullnameOverride -}}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- $name := default .Chart.Name .Values.nameOverride -}}
{{- if contains $name .Release.Name -}}
{{- .Release.Name | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{- define "daimyo.labels" -}}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | quote }}
app.kubernetes.io/name: {{ include "daimyo.name" . | quote }}
app.kubernetes.io/instance: {{ .Release.Name | quote }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service | quote }}
{{- end -}}

{{- define "daimyo.selectorLabels" -}}
app.kubernetes.io/name: {{ include "daimyo.name" . | quote }}
app.kubernetes.io/instance: {{ .Release.Name | quote }}
{{- end -}}

{{- define "daimyo.serviceAccountName" -}}
{{- default "daimyo-server" .Values.serviceAccount.name -}}
{{- end -}}

{{- define "daimyo.image" -}}
{{- $tag := default .Chart.AppVersion .Values.image.tag -}}
{{- if hasPrefix "sha256:" $tag -}}
{{- printf "%s@%s" .Values.image.repository $tag -}}
{{- else -}}
{{- printf "%s:%s" .Values.image.repository $tag -}}
{{- end -}}
{{- end -}}

{{- define "daimyo.sidecarImage" -}}
{{- $tag := default .Chart.AppVersion .Values.sidecarImage.tag -}}
{{- if hasPrefix "sha256:" $tag -}}
{{- printf "%s@%s" .Values.sidecarImage.repository $tag -}}
{{- else -}}
{{- printf "%s:%s" .Values.sidecarImage.repository $tag -}}
{{- end -}}
{{- end -}}

{{- define "daimyo.moleculeImage" -}}
{{- $tag := default .Chart.AppVersion .Values.molecule.image.tag -}}
{{- if hasPrefix "sha256:" $tag -}}
{{- printf "%s@%s" .Values.molecule.image.repository $tag -}}
{{- else -}}
{{- printf "%s:%s" .Values.molecule.image.repository $tag -}}
{{- end -}}
{{- end -}}

{{- define "daimyo.moleculeConfigToml" -}}
{{- /* The runner's config file (bins/daimyo-molecule, camelCase keys), mounted
       at /etc/daimyo-molecule/config.toml. The StatefulSet checksums this
       helper so a config change rolls the runners. */ -}}
listen = "0.0.0.0:8090"
{{- if (.Values.molecule.metrics).enabled }}
metricsAddr = "0.0.0.0:{{ (.Values.molecule.metrics).port | default 9090 }}"
{{- end }}
tokenFile = "/var/run/daimyo/molecule/token"
components = "/opt/molecule/components"
runs = "/var/lib/daimyo-molecule/runs"
maxRuns = {{ .Values.molecule.maxRuns }}
contextWindow = {{ .Values.molecule.contextWindow }}
spawnMaxDepth = {{ .Values.molecule.spawnMaxDepth }}
spawnMaxConcurrency = {{ .Values.molecule.spawnMaxConcurrency }}
{{- if .Values.molecule.drainTimeoutSecs }}
drainTimeoutSecs = {{ int .Values.molecule.drainTimeoutSecs }}
{{- end }}
{{- if not (kindIs "invalid" .Values.molecule.maxRunDiskBytes) }}
maxRunDiskBytes = {{ int64 .Values.molecule.maxRunDiskBytes }}
{{- end }}
{{- with .Values.molecule.cache }}

[cache]
{{- if hasKey . "enabled" }}
enabled = {{ .enabled }}
{{- end }}
{{- if hasKey . "maxBytes" }}
maxBytes = {{ int64 .maxBytes }}
{{- end }}
{{- if hasKey . "memoryMaxBytes" }}
memoryMaxBytes = {{ int64 .memoryMaxBytes }}
{{- end }}
{{- end }}
{{- range .Values.molecule.mounts }}

[[mounts]]
org = {{ .org | quote }}
claim = {{ .claim | quote }}
path = {{ .path | quote }}
readOnly = {{ if hasKey . "readOnly" }}{{ .readOnly }}{{ else }}true{{ end }}
{{- end }}
{{- end -}}

{{- define "daimyo.configNamespace" -}}
{{- /* `org-<org>` (crates/daimyo-types/src/crd.rs: config_namespace). */ -}}
{{- printf "org-%s" . -}}
{{- end -}}

{{- define "daimyo.tasksNamespace" -}}
{{- /* `<org>-tasks` (crates/daimyo-types/src/crd.rs: tasks_namespace). */ -}}
{{- printf "%s-tasks" . -}}
{{- end -}}

{{- define "daimyo.instance" -}}
{{- /* The controller instance: CRs this install reconciles carry the label
       `daimyo.shdr.ch/instance: <instance>` (crates/daimyo-config: INSTANCE_LABEL). */ -}}
{{- default (include "daimyo.fullname" .) ((.Values.config.controller).instance) -}}
{{- end -}}

{{- define "daimyo.openbaoUsed" -}}
{{- /* "true" when the Transit signer or the KV secret store talks to OpenBao. */ -}}
{{- if or (eq .Values.config.signer.kind "transit") (eq .Values.config.secrets.kind "openbao") -}}
true
{{- end -}}
{{- end -}}

{{- define "daimyo.openbaoAuth" -}}
{{- /* `kubernetes` or `token` (spec §18.3). Empty `openbao.auth` picks
       `kubernetes` when `openbao.kubernetesAuth.role` is set. */ -}}
{{- $auth := .Values.openbao.auth | default (ternary "kubernetes" "token" (not (empty .Values.openbao.kubernetesAuth.role))) -}}
{{- if not (has $auth (list "kubernetes" "token")) -}}
{{- fail (printf "openbao.auth must be kubernetes or token, not %q" $auth) -}}
{{- end -}}
{{- if and (eq $auth "kubernetes") (empty .Values.openbao.kubernetesAuth.role) -}}
{{- fail "openbao.auth=kubernetes needs openbao.kubernetesAuth.role" -}}
{{- end -}}
{{- $auth -}}
{{- end -}}

{{- define "daimyo.openbaoTokenPath" -}}
{{- /* The projected ServiceAccount token (kubernetes) or the token Secret
       (token), mounted as a directory so kubelet updates reach the server. */ -}}
/var/run/secrets/openbao/token
{{- end -}}

{{- define "daimyo.openbaoAuthToml" -}}
{{- /* The `[signer]` / `[secrets]` auth keys (bins/daimyo-server/src/config.rs). */ -}}
{{- if eq (include "daimyo.openbaoAuth" .) "kubernetes" -}}
kubernetes = { mount = {{ .Values.openbao.kubernetesAuth.mount | quote }}, role = {{ .Values.openbao.kubernetesAuth.role | quote }}, jwtFile = {{ include "daimyo.openbaoTokenPath" . | quote }} }
{{- else -}}
tokenFile = {{ include "daimyo.openbaoTokenPath" . | quote }}
{{- end -}}
{{- end -}}

{{- define "daimyo.openbaoVolume" -}}
- name: openbao-token
  {{- if eq (include "daimyo.openbaoAuth" .) "kubernetes" }}
  projected:
    sources:
      - serviceAccountToken:
          audience: {{ .Values.openbao.kubernetesAuth.audience | quote }}
          expirationSeconds: {{ .Values.openbao.kubernetesAuth.expirationSeconds }}
          path: token
  {{- else }}
  secret:
    secretName: {{ .Values.openbao.token.secretName }}
    items:
      - key: {{ .Values.openbao.token.key }}
        path: token
  {{- end }}
{{- end -}}

{{/*
The create-only storage check, rendered only when migrate.storageCheck.bucket
is set. It runs before the database migration: in the migrate Job on upgrade,
and in the server Deployment on install, where that hook does not run.
*/}}
{{- define "daimyo.storageCheckInitContainer" -}}
{{- $storageCheck := .Values.migrate.storageCheck | default dict -}}
{{- with ($storageCheck.bucket | default "") -}}
- name: storage-check
  image: {{ include "daimyo.image" $ }}
  imagePullPolicy: {{ $.Values.image.pullPolicy }}
  args:
    - --config
    - /etc/daimyo/daimyo.toml
    - storage-check
    - --bucket
    - {{ . | quote }}
    - --image
    - {{ include "daimyo.image" $ | quote }}
  env:
    - name: AWS_ACCESS_KEY_ID
      valueFrom:
        secretKeyRef:
          name: {{ $.Values.secrets.s3 }}
          key: AWS_ACCESS_KEY_ID
    - name: AWS_SECRET_ACCESS_KEY
      valueFrom:
        secretKeyRef:
          name: {{ $.Values.secrets.s3 }}
          key: AWS_SECRET_ACCESS_KEY
  volumeMounts:
    - name: config
      mountPath: /etc/daimyo
      readOnly: true
  resources:
    requests:
      cpu: 100m
      memory: 128Mi
    limits:
      cpu: 500m
      memory: 512Mi
  securityContext:
    allowPrivilegeEscalation: false
    readOnlyRootFilesystem: true
    runAsNonRoot: true
    runAsUser: 65532
    capabilities:
      drop:
        - ALL
    seccompProfile:
      type: RuntimeDefault
{{- end -}}
{{- end -}}
