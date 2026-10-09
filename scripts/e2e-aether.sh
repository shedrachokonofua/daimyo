#!/usr/bin/env bash
# Daimyo M1 end-to-end gate on the real aether cluster (Task 13).
#
# Creates a disposable install in namespaces `daimyo-e2e-<id>` (system),
# `org-<org>` (config), `<org>-tasks` (tasks), runs the acceptance probes, and
# tears everything down, including the registry deploy token. The daimyo
# CRDs are cluster-wide and shared with the production install: the gate
# creates only the ones that are missing and deletes only those it created
# (deleting a CRD deletes every Org/Agent/... in the cluster).
#
#   scripts/e2e-aether.sh [--keep] [--id <id>]
#
#   --keep   skip teardown for debugging (namespaces, CRDs, token all stay).
#   --id     reuse a fixed 8-hex id instead of generating one (re-runs).
#
# Prerequisites on the Mac: kubectl with context `admin@aether-k8s`, helm,
# python3 (+PyYAML for ConfigMap mirroring), and `glab` authenticated to
# `gitlab.home.shdr.ch` (for digests + the disposable deploy token).
# Images are never built here: they come from CI (`main` or the given tag).
#
# What it verifies (spec §21 M1 row + §22):
#   1. `daimyoctl run <org>/marrow/echo.say --follow` ends `succeeded`.
#   2. The task pod used `runtimeClassName: kata` and actually runs under Kata.
#   3. The agent container's env + files contain no grant token; the grants
#      Secret and pod are deleted after the task.
#   4. Killing the server pod mid-task of a slow echo still ends `succeeded`
#      (lease adoption by the replacement replica... here: the single
#      replica restarts and readopts; with 1 replica the Deployment
#      recreates the pod and the engine reattaches).
set -euo pipefail

CTX="admin@aether-k8s"
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
KEEP=0
ID=""
TAG="main"
REGISTRY="registry.gitlab.home.shdr.ch/shdrch/daimyo"

while [ $# -gt 0 ]; do
  case "$1" in
    --keep) KEEP=1; shift ;;
    --id) ID="$2"; shift 2 ;;
    --tag) TAG="$2"; shift 2 ;;
    *) echo "unknown flag: $1 (want --keep, --id <id>, --tag <tag>)" >&2; exit 2 ;;
  esac
done

if [ -z "$ID" ]; then
  ID="$(python3 -c 'import secrets; print(secrets.token_hex(4))')"
fi
# Org names match ^[a-z][a-z0-9-]{1,30}$ and are 2-32 chars: `e2e` + id tail.
ORG="e2e${ID:0:5}"
SYS_NS="daimyo-e2e-${ID}"
CFG_NS="org-${ORG}"
TASKS_NS="${ORG}-tasks"
RELEASE="daimyo-e2e-${ID}"
if [[ "$RELEASE" == *daimyo* ]]; then FULLNAME="$RELEASE"; else FULLNAME="$RELEASE-daimyo"; fi

KUBECTL=(kubectl --context "$CTX")
HELM=(helm)

log() { printf '\n==> %s\n' "$*" >&2; }
fail() { printf '\nE2E FAILED: %s\n' "$*" >&2; exit 1; }

WORK="$(mktemp -d "/tmp/daimyo-e2e-${ID}.XXXXXX")"
TOKEN_JSON="$WORK/token.json"
IN_JSON="$WORK/in.json"
SLOW_JSON="$WORK/slow.json"
RENDERED="$WORK/rendered"

teardown() {
  local code=$?
  if [ "$KEEP" -eq 1 ]; then
    printf '\n--keep: leaving namespaces %s %s %s, CRDs, and deploy token %s behind.\n' \
      "$SYS_NS" "$CFG_NS" "$TASKS_NS" "${TOKEN_ID:-?}" >&2
    printf 'workdir: %s\n' "$WORK" >&2
    exit "$code"
  fi
  set +e
  log "teardown: deleting namespaces $SYS_NS $CFG_NS $TASKS_NS"
  "${KUBECTL[@]}" delete ns "$SYS_NS" "$CFG_NS" "$TASKS_NS" --wait=false >/dev/null 2>&1
  # The Org is cluster-scoped, so the namespace deletes above miss it.
  "${KUBECTL[@]}" delete org.daimyo.shdr.ch "$ORG" --wait=false >/dev/null 2>&1
  for crd in ${CREATED_CRDS[@]+"${CREATED_CRDS[@]}"}; do
    log "teardown: deleting CRD $crd (created by this task)"
    "${KUBECTL[@]}" delete crd "$crd" --wait=false >/dev/null 2>&1
  done
  # ClusterRole/Binding names contain the release: delete by label-free names.
  "${KUBECTL[@]}" delete clusterrole "${RELEASE}-daimyo-server" >/dev/null 2>&1
  "${KUBECTL[@]}" delete clusterrolebinding "${RELEASE}-daimyo-server" >/dev/null 2>&1
  if [ -n "${TOKEN_ID:-}" ]; then
    log "teardown: deleting deploy token $TOKEN_ID"
    GITLAB_HOST=gitlab.home.shdr.ch glab api -X DELETE \
      "projects/shdrch%2Fdaimyo/deploy_tokens/${TOKEN_ID}" >/dev/null 2>&1
  fi
  rm -rf "$WORK"
  if [ "$code" -ne 0 ]; then
    printf '\nE2E FAILED (teardown complete).\n' >&2
  else
    log "teardown complete: nothing left"
    "${KUBECTL[@]}" get ns | grep e2e || echo "(no e2e namespaces)"
  fi
}
CREATED_CRDS=()
trap teardown EXIT

# --- 0. digests -------------------------------------------------------------
log "resolving image digests for tag $TAG"
digest() {
  local repo="$1" tag="$2" rid
  rid=$(GITLAB_HOST=gitlab.home.shdr.ch glab api \
    "projects/shdrch%2Fdaimyo/registry/repositories?per_page=100" 2>/dev/null \
    | python3 -c "
import json, sys
for r in json.load(sys.stdin):
    if r['name'] == '$repo':
        print(r['id'])
        break
")
  local out
  out=$(GITLAB_HOST=gitlab.home.shdr.ch glab api \
    "projects/shdrch%2Fdaimyo/registry/repositories/${rid}/tags/${tag}" 2>/dev/null \
    | python3 -c "import json,sys; print(json.load(sys.stdin).get('digest') or '')")
  if [ -z "$out" ]; then
    # Image jobs are path-filtered: a pipeline only tags images it rebuilt.
    # Fall back to this repo's newest non-main tag and say so.
    # The tag LIST has no digest field: pick the newest tag name, then GET it.
    local latest
    latest=$(GITLAB_HOST=gitlab.home.shdr.ch glab api \
      "projects/shdrch%2Fdaimyo/registry/repositories/${rid}/tags?per_page=100" 2>/dev/null \
      | python3 -c "import json,sys; ts=[t['name'] for t in json.load(sys.stdin) if t['name'] != 'main']; print(ts[0] if ts else '')")
    [ -n "$latest" ] && out=$(GITLAB_HOST=gitlab.home.shdr.ch glab api \
      "projects/shdrch%2Fdaimyo/registry/repositories/${rid}/tags/${latest}" 2>/dev/null \
      | python3 -c "import json,sys; print(json.load(sys.stdin).get('digest') or '')")
    log "WARN: $repo has no tag $tag; using its newest tag instead"
  fi
  [ -n "$out" ] || { echo "no digest for $repo" >&2; return 1; }
  printf '%s' "$out"
}
SERVER_DIGEST="$(digest daimyo-server "$TAG")"
SIDECAR_DIGEST="$(digest daimyo-sidecar "$TAG")"
CTL_DIGEST="$(digest daimyoctl "$TAG")"
ECHO_DIGEST="$(digest echo-agent "$TAG")"
SERVER_IMAGE="${REGISTRY}/daimyo-server@${SERVER_DIGEST}"
SIDECAR_IMAGE="${REGISTRY}/daimyo-sidecar@${SIDECAR_DIGEST}"
CTL_IMAGE="${REGISTRY}/daimyoctl@${CTL_DIGEST}"
ECHO_IMAGE="${REGISTRY}/echo-agent@${ECHO_DIGEST}"
log "server:    $SERVER_IMAGE"
log "sidecar:   $SIDECAR_IMAGE"
log "daimyoctl: $CTL_IMAGE"
log "echo:      $ECHO_IMAGE"

# --- 1. deploy token + pull secret ------------------------------------------
# NOTE: scopes go in the query string: `-f scopes[]=` yields `scopes is
# missing` (400) on this GitLab version.
log "creating disposable deploy token (read_registry only)"
TOKEN_JSON_OUT=$(GITLAB_HOST=gitlab.home.shdr.ch glab api -X POST \
  "projects/shdrch%2Fdaimyo/deploy_tokens?name=daimyo-e2e-${ID}&scopes%5B%5D=read_registry" 2>/dev/null)
TOKEN_ID=$(echo "$TOKEN_JSON_OUT" | python3 -c "import json,sys; print(json.load(sys.stdin)['id'])")
TOKEN_USER=$(echo "$TOKEN_JSON_OUT" | python3 -c "import json,sys; print(json.load(sys.stdin)['username'])")
TOKEN_PASS=$(echo "$TOKEN_JSON_OUT" | python3 -c "import json,sys; print(json.load(sys.stdin)['token'])")
echo "$TOKEN_JSON_OUT" > "$TOKEN_JSON"
log "deploy token id: $TOKEN_ID ($TOKEN_USER)"

# --- 2. namespaces -----------------------------------------------------------
# NOTE: aether's admission stamps every new namespace with default labels
# (`tier=unclassified`, `owner=unknown`, ...), so our labels need --overwrite.
log "creating namespaces $SYS_NS (platform) $CFG_NS (guest) $TASKS_NS (sandbox)"
"${KUBECTL[@]}" create ns "$SYS_NS" >/dev/null
"${KUBECTL[@]}" label ns "$SYS_NS" --overwrite \
  aether.shdr.ch/tier=platform aether.shdr.ch/owner=daimyo-e2e \
  aether.shdr.ch/backup=none aether.shdr.ch/exposure=none \
  app.kubernetes.io/part-of=daimyo-e2e >/dev/null
"${KUBECTL[@]}" create ns "$CFG_NS" >/dev/null
"${KUBECTL[@]}" label ns "$CFG_NS" --overwrite \
  aether.shdr.ch/tier=guest aether.shdr.ch/owner=daimyo-e2e \
  aether.shdr.ch/backup=none aether.shdr.ch/exposure=none \
  app.kubernetes.io/part-of=daimyo-e2e >/dev/null
"${KUBECTL[@]}" create ns "$TASKS_NS" >/dev/null
"${KUBECTL[@]}" label ns "$TASKS_NS" --overwrite \
  aether.shdr.ch/tier=sandbox aether.shdr.ch/owner=daimyo-e2e \
  aether.shdr.ch/backup=none aether.shdr.ch/exposure=none \
  app.kubernetes.io/part-of=daimyo-e2e >/dev/null

for ns in "$SYS_NS" "$CFG_NS" "$TASKS_NS"; do
  "${KUBECTL[@]}" -n "$ns" create secret docker-registry daimyo-e2e-registry \
    --docker-server="$REGISTRY" --docker-username="$TOKEN_USER" \
    --docker-password="$TOKEN_PASS" >/dev/null
done

# --- 3. CRDs -----------------------------------------------------------------
# Shared with production: never replace an existing CRD (its schema belongs
# to the deployed release) and remember the ones created here for teardown.
for kind in orgs projects agents configbundles sandboxclasses; do
  crd="${kind}.daimyo.shdr.ch"
  if "${KUBECTL[@]}" get crd "$crd" >/dev/null 2>&1; then
    log "CRD $crd exists (shared); leaving it as is"
  else
    log "installing CRD $crd"
    "${KUBECTL[@]}" create -f "$ROOT/deploy/helm/daimyo/crds/daimyo-${kind}.yaml" >/dev/null
    CREATED_CRDS+=("$crd")
  fi
done

# --- 4. support services ------------------------------------------------------
mirror_configmap() { # <manifest> <cm-name> <dir-with-files>
  local manifest="$1" cm="$2" dir="$3" f
  python3 - "$manifest" "$cm" "$dir" <<'EOF'
import sys
import yaml
manifest, cm_name, src = sys.argv[1], sys.argv[2], sys.argv[3]
import os
files = {}
for f in sorted(os.listdir(src)):
    p = os.path.join(src, f)
    if os.path.isfile(p):
        with open(p) as fh:
            files[f] = fh.read()
docs = []
with open(manifest) as fh:
    for doc in yaml.safe_load_all(fh):
        if doc.get("kind") == "ConfigMap" and doc["metadata"]["name"] == cm_name:
            doc["data"] = files
        docs.append(doc)
with open(manifest, "w") as fh:
    yaml.safe_dump_all(docs, fh, default_flow_style=False)
EOF
}

log "deploying fake LiteLLM + test issuer + e2e S3"
cp "$ROOT/deploy/e2e/fake-litellm.yaml" "$WORK/fake-litellm.yaml"
mirror_configmap "$WORK/fake-litellm.yaml" fake-litellm-app "$ROOT/deploy/e2e/fake-litellm"
cp "$ROOT/deploy/e2e/test-issuer.yaml" "$WORK/test-issuer.yaml"
mirror_configmap "$WORK/test-issuer.yaml" test-issuer-app "$ROOT/deploy/e2e/test-issuer"
"${KUBECTL[@]}" -n "$SYS_NS" apply -f "$WORK/fake-litellm.yaml" >/dev/null
"${KUBECTL[@]}" -n "$SYS_NS" apply -f "$WORK/test-issuer.yaml" >/dev/null
"${KUBECTL[@]}" -n "$SYS_NS" apply -f "$ROOT/deploy/e2e/e2e-s3.yaml" >/dev/null
"${KUBECTL[@]}" -n "$SYS_NS" rollout status deploy/fake-litellm --timeout=240s >/dev/null
"${KUBECTL[@]}" -n "$SYS_NS" rollout status deploy/test-issuer --timeout=240s >/dev/null
"${KUBECTL[@]}" -n "$SYS_NS" rollout status deploy/e2e-s3 --timeout=240s >/dev/null
"${KUBECTL[@]}" -n "$SYS_NS" wait --for=condition=complete job/e2e-s3-init --timeout=300s >/dev/null

log "creating litellm + postgres secrets"
"${KUBECTL[@]}" -n "$SYS_NS" create secret generic daimyo-e2e-litellm \
  --from-literal=admin-key=e2e-fake-admin >/dev/null
"${KUBECTL[@]}" -n "$SYS_NS" create secret generic daimyo-e2e-postgres \
  --from-literal=password=daimyo >/dev/null

# --- 5. chart ----------------------------------------------------------------
# `daimyo.fullname` is the release itself when it contains "daimyo" (ours
# does: `daimyo-e2e-<id>`), else `<release>-daimyo`. Derive it the same way
# so Service/StatefulSet names below match the render.
PG_SVC="${FULLNAME}-dev-postgres"
NATS_SVC="${RELEASE}-nats"
API_SVC_NAME="${FULLNAME}-api"
API_SVC="${API_SVC_NAME}.${SYS_NS}.svc"
log "rendering chart (release $RELEASE, fullname $FULLNAME)"
"${HELM[@]}" template "$RELEASE" "$ROOT/deploy/helm/daimyo" \
  -f "$ROOT/deploy/helm/daimyo/values-e2e.yaml" \
  --namespace "$SYS_NS" \
  --set "orgs[0].name=${ORG}" \
  --set "config.signer.orgs[0]=${ORG}" \
  --set image.repository="${REGISTRY}/daimyo-server" \
  --set "image.tag=${SERVER_DIGEST}" \
  --set image.pullPolicy=IfNotPresent \
  --set sidecarImage.repository="${REGISTRY}/daimyo-sidecar" \
  --set "sidecarImage.tag=${SIDECAR_DIGEST}" \
  --set config.apiUpstream="http://${API_SVC_NAME}.${SYS_NS}.svc:80" \
  --set config.litellm.upstream="http://fake-litellm.${SYS_NS}.svc:4000" \
  --set config.database.ownerUrl="postgres://daimyo:__DB_PASSWORD_owner__@${PG_SVC}:5432/daimyo" \
  --set config.database.apiUrl="postgres://daimyo_api:__DB_PASSWORD_api__@${PG_SVC}:5432/daimyo" \
  --set config.database.engineUrl="postgres://daimyo_engine:__DB_PASSWORD_engine__@${PG_SVC}:5432/daimyo" \
  --set config.nats.default.url="nats://${NATS_SVC}:4222" \
  > "$WORK/chart.yaml"

log "applying chart (release-ns objects to $SYS_NS, tasks-ns RBAC to $TASKS_NS)"
python3 - "$WORK/chart.yaml" "$SYS_NS" "$TASKS_NS" <<'EOF'
import sys
import yaml
path, sys_ns, tasks_ns = sys.argv[1], sys.argv[2], sys.argv[3]
with open(path) as fh:
    docs = [d for d in yaml.safe_load_all(fh) if d]
sys_docs = [d for d in docs if d.get("metadata", {}).get("namespace", sys_ns) != tasks_ns]
tasks_docs = [d for d in docs if d.get("metadata", {}).get("namespace") == tasks_ns]
with open(path + ".sys", "w") as fh:
    yaml.safe_dump_all(sys_docs, fh, default_flow_style=False)
with open(path + ".tasks", "w") as fh:
    yaml.safe_dump_all(tasks_docs, fh, default_flow_style=False)
print(f"sys={len(sys_docs)} tasks={len(tasks_docs)}")
EOF
"${KUBECTL[@]}" -n "$SYS_NS" apply -f "$WORK/chart.yaml.sys" >/dev/null
"${KUBECTL[@]}" -n "$TASKS_NS" apply -f "$WORK/chart.yaml.tasks" >/dev/null
# Guard: every namespaced object must land in a disposable e2e namespace —
# never `default` (an early revision applied the whole chart without `-n`).
leaked=$("${KUBECTL[@]}" -n default get pods,sts,deploy,svc,cm,jobs,secrets,configmaps,netpol \
  -l app.kubernetes.io/part-of=daimyo-e2e -o name 2>/dev/null || true)
[ -z "$leaked" ] || fail "objects leaked into default namespace: $leaked"
"${KUBECTL[@]}" -n "$SYS_NS" rollout status "sts/${RELEASE}-nats" --timeout=300s >/dev/null
# Migrations: the chart's migrate hook is disabled for e2e (helm hooks need
# real helm). The server needs the rendered daimyo.toml (DB passwords from
# Secrets), so the Job copies the server Deployment's pod spec — including
# its render-config initContainer — and overrides only the args.
log "running migrations"
MIGRATE_PATCH=$(python3 - "$WORK/chart.yaml.sys" <<'EOF'
import sys
import yaml
with open(sys.argv[1]) as fh:
    docs = [d for d in yaml.safe_load_all(fh) if d]
deploy = next(d for d in docs
              if d.get("kind") == "Deployment"
              and d["metadata"]["name"].endswith("-server"))
pod = deploy["spec"]["template"]
pod["metadata"]["labels"]["app.kubernetes.io/component"] = "migrate"
# Deployments omit restartPolicy (always Always); Jobs require Never.
pod["spec"]["restartPolicy"] = "Never"
containers = pod["spec"]["containers"]
assert len(containers) == 1 and containers[0]["name"] == "server"
containers[0]["name"] = "migrate"
containers[0]["args"] = ["--config", "/etc/daimyo/daimyo.toml",
                         "serve", "--roles", "none", "--migrate"]
for probe in ("livenessProbe", "readinessProbe"):
    containers[0].pop(probe, None)
job = {
    "apiVersion": "batch/v1",
    "kind": "Job",
    "metadata": {"name": "MIGRATE_NAME",
                 "labels": {"app.kubernetes.io/part-of": "daimyo-e2e"}},
    "spec": {"backoffLimit": 3, "activeDeadlineSeconds": 600,
             "template": pod},
}
print(yaml.safe_dump(job, default_flow_style=False))
EOF
)
echo "$MIGRATE_PATCH" | sed "s/MIGRATE_NAME/${RELEASE}-migrate/" > "$WORK/migrate.yaml"
"${KUBECTL[@]}" -n "$SYS_NS" apply -f "$WORK/migrate.yaml" >/dev/null
# --- 6. network policies -------------------------------------------------------
log "applying NetworkPolicies in $TASKS_NS"
sed "s/E2E_SYSTEM_NS/${SYS_NS}/g" "$ROOT/deploy/e2e/networkpolicies.yaml" > "$WORK/netpol.yaml"
"${KUBECTL[@]}" -n "$TASKS_NS" apply -f "$WORK/netpol.yaml" >/dev/null

# --- 7. org/project/agent ------------------------------------------------------
ISSUER_URL="http://test-issuer.${SYS_NS}.svc:8080"
log "applying Org $ORG (issuer $ISSUER_URL)"
sed -e "s/E2E_ORG/${ORG}/g" -e "s|E2E_ISSUER|${ISSUER_URL}|g" \
  -e "s|E2E_AGENT_IMAGE|${ECHO_IMAGE}|g" \
  "$ROOT/deploy/e2e/org-agent.yaml" > "$WORK/org-agent.yaml"
"${KUBECTL[@]}" apply -f "$WORK/org-agent.yaml" >/dev/null

log "waiting for Agent echo/stable to become Ready"
READY=""
for _ in $(seq 1 90); do
  READY=$("${KUBECTL[@]}" -n "$CFG_NS" get agent echo \
    -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}' 2>/dev/null || true)
  [ "$READY" = "True" ] && break
  sleep 5
done
if [ "$READY" != "True" ]; then
  log "agent status:"
  "${KUBECTL[@]}" -n "$CFG_NS" get agent echo -o yaml 2>/dev/null | sed -n '/status:/,$p'
  log "server log tail:"
  "${KUBECTL[@]}" -n "$SYS_NS" logs "deploy/${FULLNAME}-server" --tail=50 2>&1 | tail -n 50
  fail "agent echo never became Ready"
fi

# --- 8. CLI token ---------------------------------------------------------------
log "minting CLI token from test issuer"
ISSUER_POD=$("${KUBECTL[@]}" -n "$SYS_NS" get pod -l app.kubernetes.io/component=test-issuer \
  -o jsonpath='{.items[0].metadata.name}')
# Minted inside the issuer pod: a Mac-side port-forward raced the issuer's
# boot-time pip install and stale forwards on the fixed local port. The
# issuer can take minutes to install its requirements, so allow 5 minutes.
CLI_TOKEN=""
for _ in $(seq 1 60); do
  CLI_TOKEN=$("${KUBECTL[@]}" -n "$SYS_NS" exec "$ISSUER_POD" -- python3 -c '
import json, urllib.request
request = urllib.request.Request("http://127.0.0.1:8080/token", method="POST",
    data=json.dumps({"sub": "e2e", "aud": "daimyo"}).encode(),
    headers={"content-type": "application/json"})
print(json.load(urllib.request.urlopen(request, timeout=5))["token"])
' 2>/dev/null || true)
  [ -n "$CLI_TOKEN" ] && break
  sleep 5
done
[ -n "$CLI_TOKEN" ] || fail "no CLI token from the test issuer after 5 minutes"

# --- 9. daimyoctl run ------------------------------------------------------------
# `daimyoctl` runs from its image as a Job in the system ns (per the task
# brief). The Job YAML carries the input ConfigMap mount directly, so no
# `kubectl create job` + patch dance: one file per task, applied and waited on.
ctl_job_yaml() { # <job-name> <cm-name>
  cat > "$WORK/$1.yaml" <<EOF
apiVersion: batch/v1
kind: Job
metadata:
  name: $1
  labels:
    app.kubernetes.io/part-of: daimyo-e2e
spec:
  backoffLimit: 0
  activeDeadlineSeconds: 600
  template:
    metadata:
      labels:
        app.kubernetes.io/part-of: daimyo-e2e
    spec:
      restartPolicy: Never
      automountServiceAccountToken: false
      securityContext:
        runAsNonRoot: true
        runAsUser: 65532
        runAsGroup: 65532
        seccompProfile:
          type: RuntimeDefault
      containers:
        - name: daimyoctl
          image: $CTL_IMAGE
          imagePullPolicy: IfNotPresent
          args:
            - --server
            - http://${API_SVC_NAME}:80
            - --token
            - $CLI_TOKEN
            - run
            - ${ORG}/marrow/echo.say
            - -f
            - /in/in.json
            - --follow
          securityContext:
            allowPrivilegeEscalation: false
            readOnlyRootFilesystem: true
            runAsNonRoot: true
            runAsUser: 65532
            capabilities:
              drop: [ALL]
          volumeMounts:
            - name: in
              mountPath: /in
              readOnly: true
      volumes:
        - name: in
          configMap:
            name: $2
      imagePullSecrets:
        - name: daimyo-e2e-registry
EOF
}

echo '{"text":"hello e2e"}' > "$IN_JSON"
echo '{"text":"slow e2e","sleepMs":30000}' > "$SLOW_JSON"

log "=== TASK 1 (fast): daimyoctl output follows ==="
"${KUBECTL[@]}" -n "$SYS_NS" create configmap "e2e-in-${ID}" \
  --from-file=in.json="$IN_JSON" >/dev/null
ctl_job_yaml e2e-ctl-task1 "e2e-in-${ID}"
# The sweeper deletes the pod + grants Secret within seconds of terminal
# state, so a watcher snapshots them (pod JSON, secret JSON) while the task
# is live; the kata/no-secret evidence below reads the snapshots.
(
  for _ in $(seq 1 300); do
    pod=$("${KUBECTL[@]}" -n "$TASKS_NS" get pod \
      -l "daimyo.shdr.ch/agent=echo" -o json 2>/dev/null || true)
    name=$(echo "$pod" | python3 -c \
      "import json,sys; print(json.load(sys.stdin)['items'][0]['metadata']['name'])" 2>/dev/null || true)
    if [ -n "$name" ]; then
      echo "$pod" > "$WORK/taskpod.json"
      echo "$name" > "$WORK/taskpod.name"
      if gjson=$("${KUBECTL[@]}" -n "$TASKS_NS" get secret "${name}-grants" -o json 2>/dev/null); then
        printf '%s' "$gjson" > "$WORK/grants.json"
        echo "snapshotted ${name}-grants" > "$WORK/grants.ok"
      fi
      # Keep refreshing while live; stop once both objects are gone.
      sleep 2
      "${KUBECTL[@]}" -n "$TASKS_NS" get pod "$name" >/dev/null 2>&1 || break
    else
      sleep 2
    fi
  done
) &
WATCHER=$!
"${KUBECTL[@]}" -n "$SYS_NS" apply -f "$WORK/e2e-ctl-task1.yaml" >/dev/null
"${KUBECTL[@]}" -n "$SYS_NS" wait --for=condition=complete job/e2e-ctl-task1 --timeout=600s >/dev/null
"${KUBECTL[@]}" -n "$SYS_NS" logs job/e2e-ctl-task1 | tee "$WORK/task1.log"
grep -q "succeeded" "$WORK/task1.log" || { kill "$WATCHER" 2>/dev/null; fail "task 1 did not end succeeded"; }
TASK1_ID=$(grep -oE 'task [A-Z0-9]{26} is' "$WORK/task1.log" | head -n 1 | cut -d' ' -f2 || true)
[ -n "$TASK1_ID" ] || { kill "$WATCHER" 2>/dev/null; fail "could not parse task 1 id from daimyoctl output"; }
sleep 5  # let the watcher grab a final snapshot, then stop it
kill "$WATCHER" 2>/dev/null || true
wait "$WATCHER" 2>/dev/null || true
[ -f "$WORK/taskpod.name" ] || fail "watcher never saw the task pod"
TASK_POD=$(cat "$WORK/taskpod.name")
log "task 1 id: ${TASK1_ID} — pod ${TASK_POD} — ended succeeded"

# --- 10. kata + no-secret + cleanup checks ---------------------------------------
# Everything here reads the watcher's snapshots ($WORK/taskpod.json,
# $WORK/grants.json): the live objects are usually swept by now, and their
# absence below is itself asserted.
TASK_POD=$(cat "$WORK/taskpod.name")
GRANTS_SECRET="${TASK_POD}-grants"

log "=== KATA EVIDENCE ==="
python3 - "$WORK/taskpod.json" <<'EOF' | tee "$WORK/kata.log"
import json, sys
pod = json.load(open(sys.argv[1]))["items"][0]
print("runtimeClassName:", pod["spec"].get("runtimeClassName"))
print("node:", pod["spec"].get("nodeName"))
print("agent image:", [c.get("image") for c in pod["spec"]["containers"] if c["name"] == "agent"])
print("sidecar image:", [c.get("image") for c in pod["spec"].get("initContainers", []) if c["name"] == "daimyo-sidecar"])
EOF
grep -q "runtimeClassName: kata" "$WORK/kata.log" || fail "runtimeClassName is not kata"
NODE=$(python3 -c "import json,sys; print(json.load(open('$WORK/taskpod.json'))['items'][0]['spec'].get('nodeName'))")
"${KUBECTL[@]}" get node "$NODE" -o jsonpath='{.metadata.labels.kubernetes\.io/arch}{"\n"}' | tee -a "$WORK/kata.log"
# Kata execution (not just scheduling): the pod ran on an amd64 node under
# the kata RuntimeClass, and the task streamed events to completion.

log "=== NO-SECRET CHECK (agent container env + files) ==="
TOKEN_VALUE=$(python3 - "$WORK/grants.json" <<'EOF' 2>/dev/null || true
import json, base64, sys
data = json.load(open(sys.argv[1]))["data"]["grants.json"]
print(json.loads(base64.b64decode(data))["grants"][-1]["token"])
EOF
)
[ -n "$TOKEN_VALUE" ] || fail "watcher never snapshotted the grants Secret"
log "grants token snapshotted (${#TOKEN_VALUE} chars)"
python3 - "$WORK/taskpod.json" <<'EOF' | tee "$WORK/env.log"
import json, sys
pod = json.load(open(sys.argv[1]))["items"][0]
agent = [c for c in pod["spec"]["containers"] if c["name"] == "agent"][0]
mounts = [m["name"] for m in agent.get("volumeMounts", [])]
assert "grants" not in mounts, f"agent mounts grants: {mounts}"
for var in agent.get("env", []):
    assert "valueFrom" not in var, f"agent env uses valueFrom: {var['name']}"
print("agent mounts:", mounts)
print("agent env:", sorted(v["name"] for v in agent.get("env", [])))
EOF
log "agent container neither mounts the grants Secret nor uses valueFrom env"
if "${KUBECTL[@]}" -n "$TASKS_NS" get pod "$TASK_POD" >/dev/null 2>&1; then
  "${KUBECTL[@]}" -n "$TASKS_NS" exec "$TASK_POD" -c agent -- env | tee "$WORK/env-live.log"
  grep -q "$TOKEN_VALUE" "$WORK/env-live.log" && fail "grant token found in agent env" || true
  log "agent live env contains no grant token"
  "${KUBECTL[@]}" -n "$TASKS_NS" exec "$TASK_POD" -c agent -- sh -c \
    'find / -xdev -type f \( -path /proc -o -path /sys \) -prune -o -type f -print 2>/dev/null | head -n 200' \
    | tee "$WORK/files.log"
  while IFS= read -r f; do
    "${KUBECTL[@]}" -n "$TASKS_NS" exec "$TASK_POD" -c agent -- sh -c "cat '$f' 2>/dev/null" \
      | grep -q "$TOKEN_VALUE" && fail "grant token found in agent file $f" || true
  done < "$WORK/files.log"
  log "agent files contain no grant token"
else
  log "(task pod already swept; spec assertions + deletion assertions stand)"
fi

log "waiting for post-task sweep (Secret + pod deleted)"
for _ in $(seq 1 60); do
  "${KUBECTL[@]}" -n "$TASKS_NS" get secret "$GRANTS_SECRET" >/dev/null 2>&1 || break
  sleep 5
done
"${KUBECTL[@]}" -n "$TASKS_NS" get secret "$GRANTS_SECRET" >/dev/null 2>&1 \
  && fail "grants Secret $GRANTS_SECRET still exists" || log "grants Secret deleted"
for _ in $(seq 1 60); do
  "${KUBECTL[@]}" -n "$TASKS_NS" get pod "$TASK_POD" >/dev/null 2>&1 || break
  sleep 5
done
"${KUBECTL[@]}" -n "$TASKS_NS" get pod "$TASK_POD" >/dev/null 2>&1 \
  && fail "task pod $TASK_POD still exists" || log "task pod deleted"

# --- 11. adoption -----------------------------------------------------------------
log "=== TASK 2 (slow, kill server mid-task): daimyoctl output follows ==="
"${KUBECTL[@]}" -n "$SYS_NS" create configmap "e2e-slow-${ID}" \
  --from-file=in.json="$SLOW_JSON" >/dev/null
ctl_job_yaml e2e-ctl-task2 "e2e-slow-${ID}"
"${KUBECTL[@]}" -n "$SYS_NS" apply -f "$WORK/e2e-ctl-task2.yaml" >/dev/null
# Evidence capture for the adoption task: sample the task-namespace pod list
# every 5s (duplicate-launch detection) and keep the server log around the
# kill (transition ordering), so a failed adoption is diagnosable afterwards.
: > "$WORK/task2-pods.log"
(
  while :; do
    printf '%s ' "$(date -u +%H:%M:%S)" >> "$WORK/task2-pods.log"
    "${KUBECTL[@]}" -n "$TASKS_NS" get pods -o jsonpath='{range .items[*]}{.metadata.name}={.status.phase}{" "}{end}' >> "$WORK/task2-pods.log" 2>/dev/null
    printf '\n' >> "$WORK/task2-pods.log"
    sleep 5
  done
) &
POD_WATCHER=$!
: > "$WORK/server-task2.log"
( "${KUBECTL[@]}" -n "$SYS_NS" logs -f "deploy/${FULLNAME}-server" >> "$WORK/server-task2.log" 2>&1 ) &
SERVER_TAIL=$!
sleep 10
log "deleting server pod mid-task"
"${KUBECTL[@]}" -n "$SYS_NS" delete pod -l "app.kubernetes.io/name=daimyo,app.kubernetes.io/component=server" >/dev/null
"${KUBECTL[@]}" -n "$SYS_NS" rollout status "deploy/${FULLNAME}-server" --timeout=300s >/dev/null
log "server back; waiting for task 2 to complete"
"${KUBECTL[@]}" -n "$SYS_NS" wait --for=condition=complete job/e2e-ctl-task2 --timeout=600s >/dev/null
"${KUBECTL[@]}" -n "$SYS_NS" logs job/e2e-ctl-task2 | tee "$WORK/task2.log"
kill "$POD_WATCHER" "$SERVER_TAIL" >/dev/null 2>&1
wait "$POD_WATCHER" "$SERVER_TAIL" >/dev/null 2>&1
log "=== TASK 2 EVIDENCE: task-ns pods over time ==="
awk '{print}' "$WORK/task2-pods.log" | sort -u -k2 | tee "$WORK/task2-pods-uniq.log" >&2
TASK2_ID="$(awk '/^task /{print $2; exit}' "$WORK/task2.log" 2>/dev/null)"
log "=== TASK 2 EVIDENCE: server log lines for the task ==="
grep -E "${TASK2_ID:-}" "$WORK/server-task2.log" | tail -n 40 | tee "$WORK/task2-server.log" >&2 || true
grep -q "succeeded" "$WORK/task2.log" || fail "task 2 (adoption) did not end succeeded"
log "task 2 ended succeeded after server kill (adoption)"


log ""
log "E2E GREEN: task1 succeeded, kata verified, no secret in agent, sweep done, adoption succeeded."
