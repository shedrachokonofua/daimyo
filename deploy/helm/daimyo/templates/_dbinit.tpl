{{- /* Shared initContainer + volumes that assemble /etc/daimyo/daimyo.toml.
       The server reads one TOML file whose database URLs carry the passwords
       inline, but passwords live in Secrets — so the ConfigMap holds a
       template with `__DB_PASSWORD_<owner|api|engine>__` placeholders and a
       busybox initContainer substitutes them from the Secrets' `password`
       keys into an emptyDir shared with the app container. `sed` metachars
       in passwords are escaped first, so arbitrary passwords are safe. */ -}}
{{- define "daimyo.dbPlaceholders" -}}
- __DB_PASSWORD_owner__:{{ .Values.secrets.postgres }}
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
      {{- if eq .Values.config.signer.kind "transit" }}
      cp /secrets/openbao/token /etc/daimyo/secrets/openbao-token
      chmod 600 /etc/daimyo/secrets/openbao-token
      {{- end }}
      {{- if .Values.natsAccounts.enabled }}
      # NATS account passwords (natsAccounts). The Secret is optional only
      # for the pre-install migrate hook, which runs before it exists; the
      # server fails at connect when its password file is missing.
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
    {{- if eq .Values.config.signer.kind "transit" }}
    - name: openbao-token
      mountPath: /secrets/openbao
      readOnly: true
    {{- end }}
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
    secretName: {{ .Values.secrets.postgres }}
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
{{- if eq .Values.config.signer.kind "transit" }}
- name: openbao-token
  secret:
    secretName: {{ .Values.secretFiles.openbaoToken.secretName }}
    items:
      - key: {{ .Values.secretFiles.openbaoToken.key }}
        path: token
{{- end }}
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
