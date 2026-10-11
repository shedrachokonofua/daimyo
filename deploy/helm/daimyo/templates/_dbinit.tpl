{{- /* Shared initContainer + volumes that assemble /etc/daimyo/daimyo.toml.
       The server reads one TOML file whose database URLs carry the passwords
       inline, but passwords live in Secrets — so the ConfigMap holds a
       template with `__DB_PASSWORD_<owner|api|engine>__` placeholders and a
       busybox initContainer substitutes them from the Secrets' `password`
       keys into an emptyDir shared with the app container. `sed` metachars
       in passwords are escaped first, so arbitrary passwords are safe. */ -}}
{{- define "daimyo.dbPlaceholders" -}}
- __DB_PASSWORD_owner__:{{ include "daimyo.ownerSecret" . }}
- __DB_PASSWORD_api__:{{ .Values.secrets.postgresApi }}
- __DB_PASSWORD_engine__:{{ .Values.secrets.postgresEngine }}
{{- end -}}

{{- define "daimyo.renderConfigInitContainer" -}}
- name: render-config
  image: {{ .Values.initContainer.image.repository }}:{{ .Values.initContainer.image.tag }}
  imagePullPolicy: {{ .Values.initContainer.image.pullPolicy }}
  command:
    - /bin/sh
    - -c
    - |
      set -eu
      esc() { printf '%s' "$1" | sed 's/[&|\\]/\\&/g'; }
      sed -e "s|__DB_PASSWORD_owner__|$(esc "$(cat /secrets/pg-owner/password)")|g" \
          -e "s|__DB_PASSWORD_api__|$(esc "$(cat /secrets/pg-api/password)")|g" \
          -e "s|__DB_PASSWORD_engine__|$(esc "$(cat /secrets/pg-engine/password)")|g" \
          /tmpl/daimyo.toml > /etc/daimyo/daimyo.toml
      chmod 600 /etc/daimyo/daimyo.toml
      # Credential files land in the shared emptyDir too: mounting Secrets
      # with subPath directly into the read-only rootfs fails on this
      # cluster's containerd (mountpoint mkdir), and whole-dir mounts would
      # hide /etc/daimyo/daimyo.toml. The initContainer can write here.
      mkdir -p /etc/daimyo/secrets
      cp /secrets/litellm/admin-key /etc/daimyo/secrets/litellm-admin-key
      chmod 600 /etc/daimyo/secrets/litellm-admin-key
      {{- if .Values.natsAccounts.enabled }}
      # NATS account passwords (natsAccounts). The Secret is optional because
      # on install the server pods can start before this release creates it
      # (the migrate run needs no NATS); the server fails at connect when its
      # password file is missing.
      mkdir -p /etc/daimyo/secrets/nats
      for f in /secrets/nats/*; do
        if [ -f "$f" ]; then
          cp "$f" "/etc/daimyo/secrets/nats/$(basename "$f")"
          chmod 600 "/etc/daimyo/secrets/nats/$(basename "$f")"
        fi
      done
      {{- end }}
  volumeMounts:
    - name: config-tmpl
      mountPath: /tmpl
      readOnly: true
    - name: config
      mountPath: /etc/daimyo
    - name: pg-owner
      mountPath: /secrets/pg-owner
      readOnly: true
    - name: pg-api
      mountPath: /secrets/pg-api
      readOnly: true
    - name: pg-engine
      mountPath: /secrets/pg-engine
      readOnly: true
    - name: litellm-admin-key
      mountPath: /secrets/litellm
      readOnly: true
    {{- if .Values.natsAccounts.enabled }}
    - name: nats-auth
      mountPath: /secrets/nats
      readOnly: true
    {{- end }}
  resources:
    requests:
      cpu: 10m
      memory: 16Mi
    limits:
      cpu: 100m
      memory: 64Mi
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

{{- define "daimyo.configVolumes" -}}
- name: config-tmpl
  configMap:
    name: {{ include "daimyo.fullname" . }}-config
- name: config
  emptyDir:
    medium: Memory
    sizeLimit: 1Mi
- name: pg-owner
  secret:
    secretName: {{ include "daimyo.ownerSecret" . }}
    items:
      - key: password
        path: password
- name: pg-api
  secret:
    secretName: {{ .Values.secrets.postgresApi }}
    items:
      - key: password
        path: password
- name: pg-engine
  secret:
    secretName: {{ .Values.secrets.postgresEngine }}
    items:
      - key: password
        path: password
- name: litellm-admin-key
  secret:
    secretName: {{ .Values.secretFiles.litellmAdminKey.secretName }}
    items:
      - key: {{ .Values.secretFiles.litellmAdminKey.key }}
        path: admin-key
{{- if .Values.natsAccounts.enabled }}
- name: nats-auth
  secret:
    secretName: {{ .Release.Name }}-nats-auth
    optional: true
    items:
      - key: daimyo
        path: daimyo
      {{- range .Values.orgs }}
      - key: {{ printf "org-%s" .name }}
        path: {{ printf "org-%s" .name }}
      {{- end }}
{{- end }}
{{- end -}}

{{- /* The DB host:port of the owner URL, e.g. `daimyo-pg-rw:5432` (the
       `__DB_PASSWORD_*__` placeholders carry no `@` or `/`, so cutting
       around them is safe). The migrate hook's `wait-for-db` initContainer
       probes exactly this; parsing it here keeps the parse in one place. */ -}}
{{- define "daimyo.dbHostPort" -}}
{{- .Values.config.database.ownerUrl | splitList "@" | last | splitList "/" | first -}}
{{- end -}}

{{- /* Waits for the DB to accept TCP connections before migrations run. The
       migrate hook (pre-upgrade) and, on install, the server Deployment's own
       `serve --migrate` (deployment.yaml) both use it. A fresh install may
       still be bringing the DB up (the CNPG Cluster's `-rw` Service exists
       only after it bootstraps), so the wait is bounded (5 min); past the
       budget the pod or hook fails. `nc -z` is in the busybox
       `initContainer.image`. */ -}}
{{- define "daimyo.waitForDbInitContainer" -}}
- name: wait-for-db
  image: {{ .Values.initContainer.image.repository }}:{{ .Values.initContainer.image.tag }}
  imagePullPolicy: {{ .Values.initContainer.image.pullPolicy }}
  command:
    - /bin/sh
    - -c
    - |
      set -eu
      hostport={{ include "daimyo.dbHostPort" . | quote }}
      host="${hostport%%:*}"
      port="${hostport##*:}"
      deadline=$(( $(date +%s) + 300 ))
      until nc -z "$host" "$port" 2>/dev/null; do
        [ "$(date +%s)" -ge "$deadline" ] && \
          { echo "wait-for-db: $hostport not accepting connections after 300s" >&2; exit 1; }
        sleep 2
      done
  resources:
    requests:
      cpu: 10m
      memory: 16Mi
    limits:
      cpu: 100m
      memory: 64Mi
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
