#!/bin/sh
# Renders the chart and asserts the operating rules of docs/ops/upgrades.md:
#
#   - every container and initContainer of every rendered workload sets its
#     securityContext at container level. A securityContext nested under
#     `resources` is rejected by server-side apply and silently dropped by the
#     API server (campaign 2 S-D1);
#   - the migrate Job is a pre-upgrade hook only, with one attempt and a TTL
#     (S-D2, S-D8). The server Deployment migrates (`--migrate`, with the DB
#     wait) on install only;
#   - the CNPG role Secrets are basic-auth with `username` and `password`,
#     kept by `helm.sh/resource-policy: keep`, and render only with
#     `cnpg.enabled` (S-D3);
#   - e2e's CNPG values name ceph-rbd (S-D4).
#   - audit export recovery is off and the storage check absent until their
#     values are set, on install and on upgrade. Recovery requires the check,
#     which runs before the server starts on install;
#   - every container and initContainer meets the PodSecurity `restricted`
#     profile in its own securityContext, NATS subchart and dev-postgres
#     included (campaign 2 S3-03);
#
#   sh deploy/helm/operations-test.sh
#
# POSIX sh + awk + helm, so it runs in the `alpine/helm` CI image.
set -eu
chart="$(cd "$(dirname "$0")" && pwd)/daimyo"
values_dev="$chart/values-dev.yaml"
values_e2e="$chart/values-e2e.yaml"
failures=0
fail() {
  printf '%s\n' "$1" >&2
  failures=$((failures + 1))
}
render() {
  helm template rel "$chart" --namespace daimyo-system "$@"
}
# The documents of one kind from a manifest stream on stdin.
docs_of_kind() {
  awk -v want="$1" '
    /^---/ { if (keep) printf "%s", buf; buf = ""; keep = 0; next }
    { buf = buf $0 "\n"; if ($0 == "kind: " want) keep = 1 }
    END { if (keep) printf "%s", buf }
  '
}
# One line per container or initContainer: `<name> <1|0>`, 1 when the
# container has a `securityContext` key at its own level. Container items sit
# at the list key's indentation plus two, their keys at plus four; `env`,
# `volumeMounts` and `ports` entries sit deeper and are not containers.
containers() {
  awk '
    function flush() { if (name != "") print name, has; name = "" }
    /^---/ { flush(); inlist = 0; next }
    /^ *(initContainers|containers):$/ {
      flush()
      match($0, /^ */); listindent = RLENGTH; inlist = 1; next
    }
    inlist {
      if ($0 ~ /^ *(#.*)?$/) next
      match($0, /^ */); ind = RLENGTH
      if (ind <= listindent) { flush(); inlist = 0; next }
      if (ind == listindent + 2 && $0 ~ /^ *- name: /) {
        flush(); name = $0; sub(/^ *- name: /, "", name); has = 0; next
      }
      if (name != "" && ind == listindent + 4 && $0 ~ /^ *securityContext:/) has = 1
    }
    END { flush() }
  '
}
# Asserts every container of a render has a container-level securityContext.
check_containers() { # <label> <helm args...>
  label="$1"
  shift
  rendered="$(render "$@")"
  listing="$(printf '%s\n' "$rendered" | containers)"
  [ -n "$listing" ] || { fail "$label: no containers rendered"; return; }
  missing="$(printf '%s\n' "$listing" | awk '$2 != 1 { print $1 }')"
  if [ -n "$missing" ]; then
    fail "$label: containers without a container-level securityContext: $(printf '%s' "$missing" | tr '\n' ' ')"
  fi
}
check_containers "default values (install)"
check_containers "values-dev.yaml" -f "$values_dev"
check_containers "values-e2e.yaml" -f "$values_e2e"
check_containers "cnpg enabled" --set cnpg.enabled=true
check_containers "upgrade" --is-upgrade
# The expected containers exist, so the check above cannot pass vacuously.
listing="$(render | containers)"
for want in "server 1" "render-config 1" "wait-for-db 1" "migrate 1"; do
  printf '%s\n' "$listing" | grep -Fqx -- "$want" \
    || fail "default render lacks the container line '$want' (listing: $(printf '%s' "$listing" | tr '\n' ';'))"
done
printf '%s\n' "$(render -f "$values_dev" | containers)" | grep -Fqx -- "postgres 1" \
  || fail "dev render lacks the postgres container with a securityContext"

# --- restricted profile (campaign 2 S3-03) -------------------------------------
# Each container and initContainer of every rendered pod meets the PodSecurity
# `restricted` profile in its own securityContext: no privilege escalation,
# non-root, RuntimeDefault seccomp, all capabilities dropped, never uid 0 or
# privileged. Pod-level fields do not count: the chart sets every one of them
# on the container.
#
# One line per container: `<name>|<its securityContext, flattened>`.
restricted_containers() {
  awk '
    function flush() { if (name != "") print name "|" sc; name = ""; sc = "" }
    /^---/ { flush(); inlist = 0; insc = 0; next }
    /^ *(initContainers|containers):$/ {
      flush()
      match($0, /^ */); listindent = RLENGTH; inlist = 1; itemcol = -1; insc = 0; next
    }
    inlist {
      if ($0 ~ /^ *(#.*)?$/) next
      match($0, /^ */); ind = RLENGTH
      if (ind < listindent || (ind == listindent && $0 !~ /^ *- /)) {
        flush(); inlist = 0; insc = 0; next
      }
      # Items start at one column, fixed by the first dash: the subchart writes
      # the dash at the column of its list key, the chart templates two columns
      # in. A dash deeper than the item column is a nested list (args, drop, env).
      if ($0 ~ /^ *- /) {
        if (itemcol < 0 && (ind == listindent || ind == listindent + 2)) itemcol = ind
        if (itemcol >= 0 && ind == itemcol) {
          flush(); keycol = ind + 2; insc = 0
          line = $0; sub(/^ *- /, "", line)
          if (line ~ /^name: /) { name = line; sub(/^name: /, "", name) }
          next
        }
      }
      if (itemcol < 0) next
      if (ind == keycol && $0 ~ /^ *name: /) { name = $0; sub(/^ *name: /, "", name); next }
      if (insc) {
        if (ind > scind) { text = $0; sub(/^ +/, "", text); sc = sc " " text; next }
        insc = 0
      }
      if (ind == keycol && $0 ~ /^ *securityContext:/) {
        insc = 1; scind = ind; sc = ""; next
      }
    }
    END { flush() }
  '
}
# The violations of restricted_containers lines on stdin, one per container.
restricted_violations() {
  awk -F'|' '
    {
      sc = " " $2 " "
      bad = ""
      if (index(sc, " allowPrivilegeEscalation: false ") == 0) bad = bad " allowPrivilegeEscalation"
      if (index(sc, " runAsNonRoot: true ") == 0) bad = bad " runAsNonRoot"
      if (index(sc, " seccompProfile: type: RuntimeDefault ") == 0) bad = bad " seccompProfile"
      if (index(sc, " drop: - ALL ") == 0) bad = bad " capabilities.drop=ALL"
      if (index(sc, " runAsUser: 0 ") > 0) bad = bad " runAsUser=0"
      if (index(sc, " privileged: true ") > 0) bad = bad " privileged"
      if (bad != "") print $1 ":" bad
    }
  '
}
check_restricted() { # <label> <helm args...>
  label="$1"
  shift
  listing="$(render "$@" | restricted_containers)"
  [ -n "$listing" ] || { fail "$label: no containers rendered"; return; }
  violations="$(printf '%s\n' "$listing" | restricted_violations)"
  if [ -n "$violations" ]; then
    fail "$label: restricted profile violated: $(printf '%s' "$violations" | tr '\n' ';')"
  fi
}
check_restricted "default values (install)"
check_restricted "values-dev.yaml" -f "$values_dev"
check_restricted "values-e2e.yaml" -f "$values_e2e"
check_restricted "cnpg enabled" --set cnpg.enabled=true
check_restricted "upgrade" --is-upgrade
# The subchart NATS pods and dev-postgres are among the rendered pods above.
nats_listing="$(render | restricted_containers)"
for want in nats reloader; do
  printf '%s\n' "$nats_listing" | grep -q "^$want|" \
    || fail "default render has no $want container for the restricted check"
done
printf '%s\n' "$(render -f "$values_dev" | restricted_containers)" | grep -q '^postgres|' \
  || fail "dev render has no postgres container for the restricted check"

# --- migrate hook ---------------------------------------------------------------
job="$(render | docs_of_kind Job)"
[ -n "$job" ] || fail "default render has no migrate Job"
printf '%s\n' "$job" | grep -Fqx '    helm.sh/hook: pre-upgrade' \
  || fail "migrate Job is not a pre-upgrade hook: $(printf '%s\n' "$job" | grep 'helm.sh/hook')"
if printf '%s\n' "$job" | grep 'helm.sh/hook' | grep -q 'pre-install'; then
  fail "migrate Job still runs on install (pre-install hook)"
fi
printf '%s\n' "$job" | grep -Fqx '  backoffLimit: 0' \
  || fail "migrate Job does not make a single attempt (backoffLimit 0)"
printf '%s\n' "$job" | grep -Fqx '  activeDeadlineSeconds: 600' \
  || fail "migrate Job does not default activeDeadlineSeconds to 600"
custom_deadline_job="$(render --set migrate.activeDeadlineSeconds=1800 | docs_of_kind Job)"
printf '%s\n' "$custom_deadline_job" | grep -Fqx '  activeDeadlineSeconds: 1800' \
  || fail "migrate Job ignores migrate.activeDeadlineSeconds override"
printf '%s\n' "$job" | grep -Eq '^  ttlSecondsAfterFinished: [0-9]+$' \
  || fail "migrate Job has no ttlSecondsAfterFinished"
render --set-string 'nodeSelector.kubernetes\.io/arch=amd64' | docs_of_kind Job \
  | grep -Fqx '        kubernetes.io/arch: amd64' || fail "migrate Job ignores nodeSelector"
if printf '%s\n' "$job" | grep -Fq 'nodeSelector:'; then
  fail "an empty nodeSelector still renders on the migrate Job"
fi
[ -z "$(render --set migrate.enabled=false | docs_of_kind Job)" ] \
  || fail "migrate.enabled=false still renders the migrate Job"

# --- server migrates on install, not on upgrade ----------------------------------
install_dep="$(render | docs_of_kind Deployment)"
upgrade_dep="$(render --is-upgrade | docs_of_kind Deployment)"
printf '%s\n' "$install_dep" | grep -Fqx '            - --migrate' \
  || fail "install: server Deployment does not run serve --migrate"
printf '%s\n' "$install_dep" | grep -Fq 'name: wait-for-db' \
  || fail "install: server Deployment has no wait-for-db initContainer"
if printf '%s\n' "$upgrade_dep" | grep -Fq -- '--migrate'; then
  fail "upgrade: server Deployment still runs serve --migrate (the hook owns upgrades)"
fi
if printf '%s\n' "$upgrade_dep" | grep -Fq 'name: wait-for-db'; then
  fail "upgrade: server Deployment carries the install-time wait-for-db"
fi
off_dep="$(render --set migrate.enabled=false | docs_of_kind Deployment)"
if printf '%s\n' "$off_dep" | grep -Fq -- '--migrate'; then
  fail "migrate.enabled=false: server Deployment still migrates"
fi

# --- CNPG role Secrets ----------------------------------------------------------
if render --set cnpg.enabled=false | grep -Fq 'type: kubernetes.io/basic-auth'; then
  fail "cnpg disabled: a basic-auth role Secret renders"
fi
cnpg_secrets="$(render --set cnpg.enabled=true | docs_of_kind Secret)"
basic="$(printf '%s\n' "$cnpg_secrets" | grep -c 'type: kubernetes.io/basic-auth' || true)"
[ "$basic" = "2" ] || fail "cnpg enabled: $basic basic-auth Secrets, want 2 (postgresApi, postgresEngine)"
# Identical role Secret names would render one Secret twice: refuse them.
if render --set cnpg.enabled=true --set secrets.postgresEngine=daimyo-postgres-api >/dev/null 2>&1; then
  fail "cnpg enabled: identical postgresApi/postgresEngine Secret names render"
fi
api_user="$(printf '%s' daimyo_api | base64)"
engine_user="$(printf '%s' daimyo_engine | base64)"
printf '%s\n' "$cnpg_secrets" | grep -Fq "  username: $api_user" \
  || fail "cnpg enabled: no username daimyo_api in the basic-auth Secrets"
printf '%s\n' "$cnpg_secrets" | grep -Fq "  username: $engine_user" \
  || fail "cnpg enabled: no username daimyo_engine in the basic-auth Secrets"
kept="$(printf '%s\n' "$cnpg_secrets" | grep -c 'helm.sh/resource-policy: keep' || true)"
[ "$kept" = "2" ] || fail "cnpg enabled: $kept role Secrets keep their passwords, want 2"
printf '%s\n' "$cnpg_secrets" | grep -Eq '^  password: [A-Za-z0-9+/=]+$' \
  || fail "cnpg enabled: role Secrets have no password key"
# The Secret names follow `secrets.postgresApi` / `postgresEngine`.
renamed="$(render --set cnpg.enabled=true --set secrets.postgresApi=x-api \
  --set secrets.postgresEngine=x-engine | docs_of_kind Secret)"
printf '%s\n' "$renamed" | grep -Fqx '  name: x-api' \
  && printf '%s\n' "$renamed" | grep -Fqx '  name: x-engine' \
  || fail "cnpg enabled: role Secrets ignore secrets.postgresApi / postgresEngine"
# CNPG's CRD does not declare postInitSQL at spec root (only under bootstrap.initdb);
# a server-side apply of the Cluster is rejected if it is there.
if render --set cnpg.enabled=true --show-only templates/cnpg.yaml | grep -q 'postInitSQL'; then
  fail "cnpg: the Cluster renders postInitSQL, which the CNPG CRD rejects at spec root"
fi
# The Cluster's managed roles reference the same Secrets.
cluster="$(render --set cnpg.enabled=true --show-only templates/cnpg.yaml)"
printf '%s\n' "$cluster" | grep -Fq 'name: daimyo-postgres-api' \
  && printf '%s\n' "$cluster" | grep -Fq 'name: daimyo-postgres-engine' \
  || fail "cnpg enabled: managed roles do not reference the role Secrets"

# --- CNPG storage class ---------------------------------------------------------
if render --set cnpg.enabled=true --show-only templates/cnpg.yaml | grep -q 'storageClass:'; then
  fail "cnpg default: a storageClass is set although cnpg.storageClass is null"
fi
e2e_cnpg="$(render -f "$values_e2e" --set cnpg.enabled=true --set secrets.postgresApi=x-api \
  --set secrets.postgresEngine=x-engine --show-only templates/cnpg.yaml)"
printf '%s\n' "$e2e_cnpg" | grep -Fqx '    storageClass: ceph-rbd' \
  || fail "values-e2e.yaml: CNPG Cluster does not name storageClass ceph-rbd"

# WAL archiving and base backups must use the same Barman implementation.
native=$(render --show-only templates/cnpg.yaml)
echo "$native" | grep -q 'method: barmanObjectStore' || fail "missing native backup"
plugin=$(render --set cnpg.backup.objectStore=archive --set cnpg.backup.serverName=next --show-only templates/cnpg.yaml)
for field in 'method: plugin' 'isWALArchiver: true' 'barmanObjectName: "archive"' 'serverName: "next"'; do
  echo "$plugin" | grep -Fq "$field" || fail "missing plugin field $field"
done
if echo "$plugin" | grep -q 'barmanObjectStore'; then
  fail "native archive configuration leaked into plugin mode"
fi

# --- audit export recovery and storage check (both opt-in) ---------------------
for release in "" --is-upgrade; do
  label="${release:-install}"
  plain="$(render $release)" || fail "$label: the default values do not render"
  if printf '%s\n' "$plain" | grep -Eq 'reconcile_from|name: storage-check'; then
    fail "$label: default values turn on audit recovery or the storage check"
  fi
  opted="$(render $release --set migrate.storageCheck.bucket=audit-bucket \
    --set config.auditExport.reconcileFrom=2026-01-01)" \
    || fail "$label: the audit export values do not render"
  printf '%s\n' "$opted" | grep -Fqx '    reconcile_from = "2026-01-01"' \
    || fail "$label: config.auditExport.reconcileFrom does not reach daimyo.toml"
done
# The check runs before the migration: in the migrate Job on upgrade, and in
# the server Deployment on install, where the pre-upgrade hook does not run.
# Prints the initContainers and containers of one template, in order.
pod_order() { # <template> <helm args...>
  template="$1"
  shift
  render "$@" --show-only "templates/$template" | containers | awk '{ printf "%s ", $1 }'
}
storage_check_of() { # <template> <helm args...>
  template="$1"
  shift
  render "$@" --show-only "templates/$template" | awk '
    /^        - name: storage-check$/ { keep = 1; print; next }
    /^        - name: / || /^      containers:$/ { keep = 0 }
    keep'
}
bucket="--set migrate.storageCheck.bucket=audit-bucket"
order="$(pod_order migrate-job.yaml --is-upgrade $bucket)"
[ "$order" = "wait-for-db render-config storage-check migrate " ] \
  || fail "storage check: upgrade migrate Job containers are '$order'"
order="$(pod_order deployment.yaml $bucket)"
[ "$order" = "wait-for-db render-config storage-check server " ] \
  || fail "storage check: install server Deployment containers are '$order'"
order="$(pod_order deployment.yaml --is-upgrade $bucket)"
[ "$order" = "render-config server " ] \
  || fail "storage check: upgrade server Deployment containers are '$order'"
check="$(storage_check_of migrate-job.yaml --is-upgrade $bucket)"
for want in '- storage-check' '- "audit-bucket"' 'key: AWS_ACCESS_KEY_ID' \
  'key: AWS_SECRET_ACCESS_KEY' 'mountPath: /etc/daimyo'; do
  printf '%s\n' "$check" | grep -Fq -- "$want" || fail "storage check: missing '$want'"
done
[ "$(storage_check_of deployment.yaml $bucket)" = "$check" ] \
  || fail "storage check: the install check differs from the upgrade check"
for release in "" --is-upgrade; do
  if render $release --set migrate.storageCheck.bucket= | grep -q 'name: storage-check'; then
    fail "${release:-install}: an empty bucket still renders the storage check"
  fi
done

# Recovery writes archives, so it does not render without the storage check.
for release in "" --is-upgrade; do
  for unchecked in 'migrate.storageCheck.bucket=' 'migrate.enabled=false'; do
    label="${release:-install} with $unchecked"
    if error="$(render $release $bucket --set config.auditExport.reconcileFrom=2026-01-01 \
      --set "$unchecked" 2>&1)"; then
      fail "$label: reconcileFrom renders without the storage check"
    else
      printf '%s\n' "$error" | grep -Fq 'config.auditExport.reconcileFrom needs migrate.enabled=true and migrate.storageCheck.bucket' \
        || fail "$label: the render failure does not name the rule: $error"
    fi
  done
done

if [ "$failures" -ne 0 ]; then
  printf '%s assertion(s) failed\n' "$failures" >&2
  exit 1
fi
echo "operations-test: ok"
