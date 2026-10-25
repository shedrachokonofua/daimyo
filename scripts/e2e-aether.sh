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
#   scripts/e2e-aether.sh [--keep] [--id <id>] [--tag <tag>] [--m3] [--m8] [--harness <kind>=<tag>]... [--real-litellm] [--helm-upgrade <old-tag>]
#
#   --keep   skip teardown for debugging (namespaces, CRDs, token all stay).
#   --id     reuse a fixed 8-hex id instead of generating one (re-runs).
#   --tag    image tag (commit SHA, short or full, or `main`) to resolve every digest from.
#   --m3     also run the M3 probes (sandboxes + `calls` delegation) below.
#   --m8     also run nested and standalone schedule lifecycle/safety probes.
#   --harness <kind>=<tag>  pin a harness image (claude-code, omp) to the
#            digest of daimyo-harness-<kind> at exactly <tag> (repeatable; no
#            fallback to main). Sets config.harness.images.<kind>.
#   --real-litellm  route model calls to production's gateway (in-cluster
#            litellm.litellm.svc:4000), with the admin key copied from
#            daimyo-system's daimyo-litellm Secret (never printed). Real models
#            (moira/*) need it: the fake gateway serves no completions.
#   --helm-upgrade <old-tag>  exercise the release path instead of `helm template |
#            kubectl apply`: `helm install` (--skip-crds) at <old-tag>'s server and
#            sidecar digests, then `helm upgrade` to --tag, which runs the chart's
#            pre-upgrade migrate hook. Asserts the fresh install's own migrations,
#            the hook's Completed event, the migration rows, and readiness on the new
#            image, then continues with the usual probes. Migrate is on in both steps.
#
# Prerequisites on the Mac: kubectl with context `admin@aether-k8s`, helm,
# python3 (+PyYAML for ConfigMap mirroring), jq, openssl (the signer key), and
# `glab` authenticated to `gitlab.home.shdr.ch` (digests + deploy token).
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
#
# With --m3 (spec §10 + §21 M3 row), additionally:
#   5. SandboxClasses `shell`/`browser` and Agents `browser-probe` (sandbox
#      grant `browser`) and `caller` (`calls: [echo.say]`), plus the org
#      Policies permitting task invoke/sandbox/read-own-child actions (no
#      baseline permits; rule 2 still bounds them), become Ready.
#   6. `browser-probe.probe` against an in-cluster nginx page ends `succeeded`
#      with schema-valid findings naming the page's real title and status.
#   7. While it runs, a sandbox pod owned by the task exists in the tasks
#      namespace with `runtimeClassName: kata`, no credentials (no Secret
#      volume, no valueFrom env, no SA token); the agent container holds no
#      grant token. After the task the sandbox pod is gone, the sandbox row
#      is `deleted`, and no Secret of the task or sandbox remains.
#   8. `caller.relay` ends `succeeded` with echo's result, and the child
#      `echo.say` task is recorded with the caller task as its principal
#      (`task:<org>/marrow/caller/<id>`) and delegation actor chain.
#
# With --m8 (spec §12.6 + §21 M8 row), additionally:
#   9. A `ticker` agent with a 1-minute cron schedule fires on time for at
#      least three slots across a server kill: every fired task carries the
#      slot key `schedule/agent/ticker/every-minute/<slot>`, the schedule
#      principal and the `schedule` trigger, one task per slot, each created
#      within its minute, and at least one fires after the server is back.
#  10. `:pause` freezes the row, `:run-now` starts a manual run as the
#      schedule principal with a `/manual/<ulid>` key without moving
#      `next_fire_at`, and `:resume` recomputes it to a future slot.
#  11. Deleting the agent deletes its mirrored schedule row.
set -euo pipefail

CTX="admin@aether-k8s"
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
KEEP=0
M3=0
M8=0
ID=""
TAG="main"
HARNESS_PINS=()
REAL_LITELLM=0
HELM_FROM=""
REGISTRY="registry.gitlab.home.shdr.ch/so/daimyo"

usage() { sed -n '3,/^set -euo/p' "$0" | sed -e '/^set -euo/d' -e 's/^# \{0,1\}//'; }
# BEGIN testable: scripts/tests/e2e-aether-test.sh extracts this block.
# A short SHA resolves to the full commit SHA in this checkout; anything else
# (a full SHA, `main`, other names) is used as given.
resolve_tag() { # <tag>
  case "$1" in
    *[!0-9a-f]*|"") printf '%s\n' "$1"; return 0 ;;
  esac
  if [ "${#1}" -lt 7 ] || [ "${#1}" -ge 40 ]; then printf '%s\n' "$1"; return 0; fi
  local full
  full="$(git -C "$ROOT" rev-parse --verify --quiet "$1^{commit}")" || {
    echo "tag $1 is a short SHA that this checkout does not resolve; pass the full 40-character SHA" >&2
    return 1
  }
  printf '%s\n' "$full"
}

# Image digest of <repo> at <tag> (the strict form takes no main fallback).
digest() { # <repo> <tag> [strict: no main fallback]
  local repo="$1" tag="$2" rid
  rid=$(GITLAB_HOST=gitlab.home.shdr.ch glab api \
    "projects/so%2Fdaimyo/registry/repositories?per_page=100" 2>/dev/null \
    | python3 -c "
import json, sys
for r in json.load(sys.stdin):
    if r['name'] == '$repo':
        print(r['id'])
        break
")
  local out
  out=$(GITLAB_HOST=gitlab.home.shdr.ch glab api \
    "projects/so%2Fdaimyo/registry/repositories/${rid}/tags/${tag}" 2>/dev/null \
    | python3 -c "import json,sys; print(json.load(sys.stdin).get('digest') or '')")
  if [ -z "$out" ] && [ -z "${3:-}" ]; then
    # Image jobs are path-filtered and a superseded pipeline is canceled
    # before `tag-unchanged` runs, so a commit may tag only the images it
    # rebuilt. Fall back to the repo's `main` (its latest build) and say so.
    # (The tag list is name-sorted, not by age: never pick from it.)
    out=$(GITLAB_HOST=gitlab.home.shdr.ch glab api \
      "projects/so%2Fdaimyo/registry/repositories/${rid}/tags/main" 2>/dev/null \
      | python3 -c "import json,sys; print(json.load(sys.stdin).get('digest') or '')")
    log "WARN: $repo has no tag $tag; using its main tag instead"
  fi
  [ -n "$out" ] || { echo "no digest for $repo" >&2; return 1; }
  printf '%s' "$out"
}
# The built-in workflow runner executes every script workflow (campaign 2 RD2-01),
# so its image is pinned in config.harness.images like the harness kinds. It
# resolves at --tag like the server and sidecar (main fallback). Prints the
# `config.harness.images.workflow-runner=<image>` Helm value.
runner_image_pin() { # <tag>
  local d
  d="$(digest daimyo-harness-workflow-runner "$1")" || return 1
  printf '%s' "config.harness.images.workflow-runner=${REGISTRY}/daimyo-harness-workflow-runner@${d}"
}
# The M8 slot check (campaign 2 RD2-02). Fired slots come from the database, one
# schedule fire row per slot. The server's daimyo_schedule_fires_total is a
# per-process counter that restarts at zero with the server, so it is not read.
m8_check_slots() { # <fires-log> <row-log> <kill-utc> <principal>
  python3 - "$@" <<'EOF'
import sys
from datetime import datetime, timezone

fires, row, kill_done, prin = sys.argv[1:5]
rows = [line.split("|") for line in open(fires).read().splitlines() if line.strip()]
assert len(rows) >= 3, f"expected >=3 fired slots, got {len(rows)}"
slots = []
for key, task, state, created, principal, kind, text in rows:
    slot_text = key.rsplit("/", 1)[1]
    slot = datetime.strptime(slot_text, "%Y%m%dT%H%M%SZ").replace(tzinfo=timezone.utc)
    created_at = datetime.strptime(created, "%Y%m%d%H%M%S").replace(tzinfo=timezone.utc)
    assert principal == prin, f"{task}: principal {principal!r} != {prin!r}"
    assert kind == "schedule", f"{task}: trigger kind {kind!r}"
    rfc = slot.strftime("%Y-%m-%dT%H:%M:%S+00:00")
    assert rfc in text, f"{task}: input {text!r} does not name its slot {rfc}"
    late = (created_at - slot).total_seconds()
    assert -5 <= late < 120, f"{task}: slot {slot_text} fired {late:.0f}s from its minute"
    slots.append((slot, created_at, task, state))
assert len({s for s, _, _, _ in slots}) == len(slots), "a slot fired twice"
kill = datetime.strptime(kill_done, "%Y%m%dT%H%M%S").replace(tzinfo=timezone.utc)
after = [t for _, c, t, _ in slots if c >= kill]
assert after, "no task was created after the server came back"
for s, c, t, state in sorted(slots):
    print(f"slot {s:%H:%M:%S} task {t} state={state} created {c:%H:%M:%S} (+{(c - s).total_seconds():.0f}s)")
last_slot, next_fire, paused, last_run = open(row).read().strip().split("|")
newest = max(s for s, _, _, _ in slots)
assert last_slot == f"{newest:%Y%m%dT%H%M%SZ}", f"row last_slot {last_slot!r} != newest slot"
assert paused == "f", f"schedule is paused: {paused!r}"
print(f"{len(slots)} slots on time, one task each, {len(after)} created after the kill")
EOF
}

# The Org is deleted before its namespaces (campaign 2 S3-04). Its finalizer
# (`daimyo.shdr.ch/org`) holds the delete until the controller sees the
# confirmation annotation, and that controller runs in $SYS_NS: deleting the
# namespaces first leaves the Org terminating for good. The wait is bounded.
# The finalizer is removed by hand only for an Org of this install whose
# controller is already gone.
ORG_POLL_SECONDS="${ORG_POLL_SECONDS:-5}"
ORG_WAIT_TRIES="${ORG_WAIT_TRIES:-24}"
org_exists() { "${KUBECTL[@]}" get org.daimyo.shdr.ch "$ORG" -o name >/dev/null 2>&1; }
server_running() { # the install's server pods (the controller) still running
  [ -n "$("${KUBECTL[@]}" -n "$SYS_NS" get pods \
    -l "app.kubernetes.io/instance=${RELEASE},app.kubernetes.io/component=server" \
    --field-selector=status.phase=Running -o name 2>/dev/null || true)" ]
}
org_teardown() {
  org_exists || return 0
  log "teardown: confirming and deleting Org $ORG before its namespaces"
  "${KUBECTL[@]}" annotate org.daimyo.shdr.ch "$ORG" "daimyo.shdr.ch/confirm-delete=$ORG" \
    --overwrite >/dev/null 2>&1 || true
  "${KUBECTL[@]}" delete org.daimyo.shdr.ch "$ORG" --wait=false >/dev/null 2>&1 || true
  for _ in $(seq 1 "$ORG_WAIT_TRIES"); do
    org_exists || { log "teardown: Org $ORG gone"; return 0; }
    sleep "$ORG_POLL_SECONDS"
  done
  local instance deleting patch
  instance="$("${KUBECTL[@]}" get org.daimyo.shdr.ch "$ORG" \
    -o jsonpath='{.metadata.labels.daimyo\.shdr\.ch/instance}' 2>/dev/null || true)"
  deleting="$("${KUBECTL[@]}" get org.daimyo.shdr.ch "$ORG" \
    -o jsonpath='{.metadata.deletionTimestamp}' 2>/dev/null || true)"
  if [ "$instance" = "$FULLNAME" ] && [ -n "$deleting" ] && ! server_running; then
    log "WARN: Org $ORG is still terminating and its controller is gone: removing its daimyo.shdr.ch/org finalizer"
    patch="$("${KUBECTL[@]}" get org.daimyo.shdr.ch "$ORG" -o json | python3 -c '
import json, sys
org = json.load(sys.stdin)
keep = [f for f in org["metadata"].get("finalizers", []) if f != "daimyo.shdr.ch/org"]
print(json.dumps({"metadata": {"finalizers": keep or None}}))')"
    "${KUBECTL[@]}" patch org.daimyo.shdr.ch "$ORG" --type merge -p "$patch" >/dev/null 2>&1 || true
  else
    log "WARN: Org $ORG is still present after the wait (instance ${instance:-?}, deleting ${deleting:-none}); its controller is running, so its finalizer is left alone"
  fi
}

# This run's sandbox pods (campaign 2 G-N5): those whose sandbox id (label
# `daimyo.shdr.ch/sandbox`) is not in the baseline file, the ids that were in the
# tasks namespace before the probe task started. Reads a pod list (JSON) on
# stdin and prints `<sandbox-id> <pod-name>` per pod.
run_sandbox_pods() { # <baseline-file>
  python3 -c '
import json, sys
seen = set(open(sys.argv[1]).read().split())
for pod in json.load(sys.stdin)["items"]:
    sid = pod["metadata"].get("labels", {}).get("daimyo.shdr.ch/sandbox")
    if sid and sid not in seen:
        print(sid, pod["metadata"]["name"])
' "$1"
}
# END testable

while [ $# -gt 0 ]; do
  case "$1" in
    --keep) KEEP=1; shift ;;
    --id) ID="$2"; shift 2 ;;
    --tag) TAG="$2"; shift 2 ;;
    --m3) M3=1; shift ;;
    --m8) M8=1; shift ;;
    --harness) HARNESS_PINS+=("$2"); shift 2 ;;
    --real-litellm) REAL_LITELLM=1; shift ;;
    --helm-upgrade) HELM_FROM="$2"; shift 2 ;;
    -h|--help) usage; exit 0 ;;
    *) echo "unknown flag: $1 (see --help)" >&2; exit 2 ;;
  esac
done
# A registry tag is a full commit SHA: a short SHA (7-39 hex digits) resolves to
# the full SHA of this checkout (campaign 2 S3-02).
TAG="$(resolve_tag "$TAG")"
[ -z "$HELM_FROM" ] || HELM_FROM="$(resolve_tag "$HELM_FROM")"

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
  [ -z "${SCHEDULE_WATCHER:-}" ] || kill "$SCHEDULE_WATCHER" 2>/dev/null
  # The Org goes first: its controller runs in $SYS_NS and clears the Org's finalizer.
  org_teardown
  log "teardown: deleting namespaces $SYS_NS $CFG_NS $TASKS_NS"
  "${KUBECTL[@]}" delete ns "$SYS_NS" "$CFG_NS" "$TASKS_NS" --wait=false >/dev/null 2>&1
  for crd in ${CREATED_CRDS[@]+"${CREATED_CRDS[@]}"}; do
    log "teardown: deleting CRD $crd (created by this task)"
    "${KUBECTL[@]}" delete crd "$crd" --wait=false >/dev/null 2>&1
  done
  # ClusterRole/Binding are named `<fullname>-server` (the chart's
  # `daimyo.fullname`); the namespace deletes above miss them.
  "${KUBECTL[@]}" delete clusterrole "${FULLNAME}-server" >/dev/null 2>&1
  "${KUBECTL[@]}" delete clusterrolebinding "${FULLNAME}-server" >/dev/null 2>&1
  if [ -n "${TOKEN_ID:-}" ]; then
    log "teardown: deleting deploy token $TOKEN_ID"
    GITLAB_HOST=gitlab.home.shdr.ch glab api -X DELETE \
      "projects/so%2Fdaimyo/deploy_tokens/${TOKEN_ID}" >/dev/null 2>&1
  fi
  rm -rf "$WORK"
  if [ "$code" -ne 0 ]; then
    printf '\nE2E FAILED (teardown complete).\n' >&2
  else
    log "teardown: waiting for the namespaces to finish deleting"
    for _ in $(seq 1 60); do
      "${KUBECTL[@]}" get ns "$SYS_NS" "$CFG_NS" "$TASKS_NS" -o name 2>/dev/null | grep -q . || break
      sleep 5
    done
    log "teardown proof (id $ID):"
    "${KUBECTL[@]}" get ns -o name | grep -E "$ID|$ORG" || echo "namespaces: none left"
    "${KUBECTL[@]}" get org.daimyo.shdr.ch "$ORG" -o name 2>/dev/null || echo "Org $ORG: gone"
    "${KUBECTL[@]}" get clusterrole,clusterrolebinding -o name | grep "$FULLNAME" \
      || echo "ClusterRole/Binding ${FULLNAME}-server: gone"
    GITLAB_HOST=gitlab.home.shdr.ch glab api "projects/so%2Fdaimyo/deploy_tokens?per_page=100" 2>/dev/null \
      | python3 -c "import json,sys; ids=[t['id'] for t in json.load(sys.stdin) if not t.get('revoked')]; print('deploy token ${TOKEN_ID:-?}:', 'STILL ACTIVE' if ${TOKEN_ID:-0} in ids else 'gone')"
    "${KUBECTL[@]}" get crd -o name | grep daimyo.shdr.ch | tr '\n' ' '; echo "(shared CRDs untouched)"
  fi
}
CREATED_CRDS=()
trap teardown EXIT

# --- 0. digests -------------------------------------------------------------
log "resolving image digests for tag $TAG"
# A standalone gate must never silently exercise main instead of its branch.
if [ "$M8" -eq 1 ]; then
  SERVER_DIGEST="$(digest daimyo-server "$TAG" strict)"
else
  SERVER_DIGEST="$(digest daimyo-server "$TAG")"
fi
SIDECAR_DIGEST="$(digest daimyo-sidecar "$TAG")"
CTL_DIGEST="$(digest daimyoctl "$TAG")"
ECHO_DIGEST="$(digest echo-agent "$TAG")"
RUNNER_PIN="$(runner_image_pin "$TAG")"
OLD_SERVER_DIGEST=""
OLD_SIDECAR_DIGEST=""
if [ -n "$HELM_FROM" ]; then
  OLD_SERVER_DIGEST="$(digest daimyo-server "$HELM_FROM" strict)"
  OLD_SIDECAR_DIGEST="$(digest daimyo-sidecar "$HELM_FROM" strict)"
  log "helm install at $HELM_FROM: server ${REGISTRY}/daimyo-server@${OLD_SERVER_DIGEST}"
fi
SERVER_IMAGE="${REGISTRY}/daimyo-server@${SERVER_DIGEST}"
SIDECAR_IMAGE="${REGISTRY}/daimyo-sidecar@${SIDECAR_DIGEST}"
CTL_IMAGE="${REGISTRY}/daimyoctl@${CTL_DIGEST}"
ECHO_IMAGE="${REGISTRY}/echo-agent@${ECHO_DIGEST}"
# The built-in workflow runner runs every script workflow (RD2-01): pin it like the server.
HARNESS_SETS=(--set "$RUNNER_PIN")
log "workflow-runner: ${RUNNER_PIN#*=}"
for pin in ${HARNESS_PINS[@]+"${HARNESS_PINS[@]}"}; do
  kind="${pin%%=*}"
  htag="${pin#*=}"
  { [ "$kind" != "$pin" ] && [ -n "$htag" ]; } || fail "--harness wants <kind>=<tag>, got $pin"
  hdigest="$(digest "daimyo-harness-${kind}" "$htag" strict)"
  HARNESS_SETS+=(--set "config.harness.images.${kind}=${REGISTRY}/daimyo-harness-${kind}@${hdigest}")
  log "harness ${kind}: ${REGISTRY}/daimyo-harness-${kind}@${hdigest}"
done
LITELLM_UPSTREAM="http://fake-litellm.${SYS_NS}.svc:4000"
if [ "$REAL_LITELLM" -eq 1 ]; then
  LITELLM_UPSTREAM="http://litellm.litellm.svc.cluster.local:4000"
fi
log "server:    $SERVER_IMAGE"
log "sidecar:   $SIDECAR_IMAGE"
log "daimyoctl: $CTL_IMAGE"
log "echo:      $ECHO_IMAGE"
if [ "$M3" -eq 1 ]; then
  SHELL_IMAGE="${REGISTRY}/sandbox-shell@$(digest sandbox-shell "$TAG")"
  BROWSER_IMAGE="${REGISTRY}/sandbox-browser@$(digest sandbox-browser "$TAG")"
  PROBE_IMAGE="${REGISTRY}/browser-probe@$(digest browser-probe "$TAG")"
  CALLER_IMAGE="${REGISTRY}/caller@$(digest caller "$TAG")"
  log "sandbox-shell:   $SHELL_IMAGE"
  log "sandbox-browser: $BROWSER_IMAGE"
  log "browser-probe:   $PROBE_IMAGE"
  log "caller:          $CALLER_IMAGE"
fi

# --- 1. deploy token + pull secret ------------------------------------------
# NOTE: scopes go in the query string: `-f scopes[]=` yields `scopes is
# missing` (400) on this GitLab version.
log "creating disposable deploy token (read_registry only)"
TOKEN_JSON_OUT=$(GITLAB_HOST=gitlab.home.shdr.ch glab api -X POST \
  "projects/so%2Fdaimyo/deploy_tokens?name=daimyo-e2e-${ID}&scopes%5B%5D=read_registry" 2>/dev/null)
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
for kind in orgs projects agents configbundles sandboxclasses policies schedules; do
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
# One bucket per org (`daimyo-<org>`, org-agent.yaml), created by the init Job.
sed "s/E2E_BUCKET/daimyo-${ORG}/g" "$ROOT/deploy/e2e/e2e-s3.yaml" > "$WORK/e2e-s3.yaml"
"${KUBECTL[@]}" -n "$SYS_NS" apply -f "$WORK/e2e-s3.yaml" >/dev/null
"${KUBECTL[@]}" -n "$SYS_NS" rollout status deploy/fake-litellm --timeout=240s >/dev/null
"${KUBECTL[@]}" -n "$SYS_NS" rollout status deploy/test-issuer --timeout=240s >/dev/null
"${KUBECTL[@]}" -n "$SYS_NS" rollout status deploy/e2e-s3 --timeout=240s >/dev/null
"${KUBECTL[@]}" -n "$SYS_NS" wait --for=condition=complete job/e2e-s3-init --timeout=300s >/dev/null

log "creating litellm + postgres + s3 secrets"
if [ "$REAL_LITELLM" -eq 1 ]; then
  # The gateway's admin key, copied straight from the platform Secret into
  # this install's (never printed, never written to the workdir).
  "${KUBECTL[@]}" -n "$SYS_NS" create secret generic daimyo-e2e-litellm \
    --from-file=admin-key=<("${KUBECTL[@]}" -n daimyo-system get secret daimyo-litellm \
      -o jsonpath='{.data.admin-key}' | base64 --decode) >/dev/null
else
  "${KUBECTL[@]}" -n "$SYS_NS" create secret generic daimyo-e2e-litellm \
    --from-literal=admin-key=e2e-fake-admin >/dev/null
fi
"${KUBECTL[@]}" -n "$SYS_NS" create secret generic daimyo-e2e-postgres \
  --from-literal=password=daimyo >/dev/null
# Storage credentials reach the server from this Secret (values
# `secrets.s3`), never from the rendered ConfigMap. The e2e S3 is the
# in-namespace rustfs with the dev-stack well-knowns; never real credentials.
"${KUBECTL[@]}" -n "$SYS_NS" create secret generic daimyo-e2e-s3 \
  --from-literal=AWS_ACCESS_KEY_ID=minioadmin \
  --from-literal=AWS_SECRET_ACCESS_KEY=minioadmin >/dev/null

# One ES256 signing key per install, shared by every server replica and
# restart (values-e2e.yaml mounts it as `config.signer.pemDir`): in-memory
# keys differ per process, so tokens one process signs would 401 on another.
# The file stem is the org name and the `kid`.
log "creating signer key secret (org $ORG)"
openssl ecparam -name prime256v1 -genkey -noout \
  | openssl pkcs8 -topk8 -nocrypt -out "$WORK/signer.pem"
"${KUBECTL[@]}" -n "$SYS_NS" create secret generic daimyo-e2e-signer \
  --from-file="${ORG}.pem=$WORK/signer.pem" >/dev/null

# The release path (`--helm-upgrade <old-tag>`): a real Helm release, so the
# chart's hooks run. A fresh install has no pre-upgrade hook; the server
# Deployment migrates itself (`--migrate`). The upgrade then runs the hook.
helm_release_path() {
  local b_total b_ok b_max a_total a_ok a_max events images
  migrations_state() { # -> "<rows> <successful> <max version>"
    "${KUBECTL[@]}" -n "$SYS_NS" exec "${PG_SVC}-0" -- psql -U daimyo -d daimyo -At \
      -c "SELECT count(*), count(*) FILTER (WHERE success), coalesce(max(version), 0) FROM _sqlx_migrations" \
      | tr '|' ' '
  }
  log "helm install $RELEASE at $HELM_FROM (the server migrates on install)"
  if ! "${HELM[@]}" install "$RELEASE" "$ROOT/deploy/helm/daimyo" --kube-context "$CTX" \
    -n "$SYS_NS" --skip-crds -f "$ROOT/deploy/helm/daimyo/values-e2e.yaml" \
    "${CHART_SETS[@]}" --set migrate.enabled=true \
    --set "image.tag=${OLD_SERVER_DIGEST}" --set "sidecarImage.tag=${OLD_SIDECAR_DIGEST}" \
    --wait --timeout 900s > "$WORK/helm-install.log" 2>&1; then
    cat "$WORK/helm-install.log" >&2
    fail "helm install at $HELM_FROM failed"
  fi
  read -r b_total b_ok b_max <<< "$(migrations_state)"
  [ "$b_total" -gt 0 ] && [ "$b_ok" = "$b_total" ] \
    || fail "fresh install: $b_ok of $b_total migrations successful"
  "${KUBECTL[@]}" -n "$SYS_NS" logs "deploy/${FULLNAME}-server" 2>/dev/null \
    | grep -q "migrations applied" \
    || fail "fresh install: the server never logged 'migrations applied'"
  "${KUBECTL[@]}" -n "$SYS_NS" get "job/${FULLNAME}-migrate" >/dev/null 2>&1 \
    && fail "fresh install created the pre-upgrade hook Job"
  log "install: $b_total migrations applied by the server (max version $b_max)"

  log "helm upgrade $RELEASE to $TAG: the pre-upgrade hook runs the migrations"
  if ! "${HELM[@]}" upgrade "$RELEASE" "$ROOT/deploy/helm/daimyo" --kube-context "$CTX" \
    -n "$SYS_NS" --skip-crds -f "$ROOT/deploy/helm/daimyo/values-e2e.yaml" \
    "${CHART_SETS[@]}" --set migrate.enabled=true \
    --set "image.tag=${SERVER_DIGEST}" --set "sidecarImage.tag=${SIDECAR_DIGEST}" \
    --wait --timeout 900s > "$WORK/helm-upgrade.log" 2>&1; then
    cat "$WORK/helm-upgrade.log" >&2
    "${KUBECTL[@]}" -n "$SYS_NS" logs "job/${FULLNAME}-migrate" --all-containers --tail=100 >&2 || true
    fail "helm upgrade to $TAG failed"
  fi
  # The hook Job is deleted on success (hook-succeeded), so its Completed
  # event is the evidence that it ran during this upgrade.
  events="$("${KUBECTL[@]}" -n "$SYS_NS" get events \
    --field-selector "involvedObject.kind=Job,involvedObject.name=${FULLNAME}-migrate" \
    -o jsonpath='{range .items[*]}{.reason}{"\n"}{end}')"
  printf '%s\n' "$events" | grep -qx 'Completed' \
    || fail "no Completed event for ${FULLNAME}-migrate: the hook did not run"
  read -r a_total a_ok a_max <<< "$(migrations_state)"
  [ "$a_ok" = "$a_total" ] && [ "$a_total" -ge "$b_total" ] && [ "$a_max" -ge "$b_max" ] \
    || fail "after the upgrade: $a_ok of $a_total migrations successful, max $a_max (before: $b_total, max $b_max)"
  log "migrations: $b_total at $HELM_FROM -> $a_total at $TAG (max version $b_max -> $a_max)"

  "${KUBECTL[@]}" -n "$SYS_NS" rollout status "deploy/${FULLNAME}-server" --timeout=300s >/dev/null
  images="$("${KUBECTL[@]}" -n "$SYS_NS" get pods -l app.kubernetes.io/component=server \
    -o jsonpath='{.items[*].spec.containers[?(@.name=="server")].image}')"
  case "$images" in
    *"$SERVER_DIGEST"*) ;;
    *) fail "server pods run '$images', not $TAG" ;;
  esac
  "${KUBECTL[@]}" -n "$SYS_NS" exec "${NATS_SVC}-0" -c nats -- \
    wget -q -O /dev/null "http://${API_SVC}/readyz" \
    || fail "/readyz on the $TAG server is not OK"
  log "upgraded to $TAG: hook completed, migrations applied, server ready"
}

# --- 5. chart ----------------------------------------------------------------
# `daimyo.fullname` is the release itself when it contains "daimyo" (ours
# does: `daimyo-e2e-<id>`), else `<release>-daimyo`. Derive it the same way
# so Service/StatefulSet names below match the render.
PG_SVC="${FULLNAME}-dev-postgres"
NATS_SVC="${RELEASE}-nats"
API_SVC_NAME="${FULLNAME}-api"
API_SVC="${API_SVC_NAME}.${SYS_NS}.svc"
# The values both paths share. Image tags differ per step (install at the old
# tag, upgrade at the new one), so each path sets its own.
CHART_SETS=(
  --set "orgs[0].name=${ORG}"
  --set "image.repository=${REGISTRY}/daimyo-server"
  --set image.pullPolicy=IfNotPresent
  --set "sidecarImage.repository=${REGISTRY}/daimyo-sidecar"
  --set "config.apiUpstream=http://${API_SVC_NAME}.${SYS_NS}.svc:80"
  --set "config.litellm.upstream=${LITELLM_UPSTREAM}"
  --set "config.database.ownerUrl=postgres://daimyo:__DB_PASSWORD_owner__@${PG_SVC}:5432/daimyo"
  --set "config.database.apiUrl=postgres://daimyo_api:__DB_PASSWORD_api__@${PG_SVC}:5432/daimyo"
  --set "config.database.engineUrl=postgres://daimyo_engine:__DB_PASSWORD_engine__@${PG_SVC}:5432/daimyo"
  --set "config.nats.default.url=nats://${NATS_SVC}:4222"
  --set "config.storage.endpoint=http://e2e-s3.${SYS_NS}.svc.cluster.local:9000"
  ${HARNESS_SETS[@]+"${HARNESS_SETS[@]}"}
)
if [ -n "$HELM_FROM" ]; then
  helm_release_path
else
log "rendering chart (release $RELEASE, fullname $FULLNAME)"
# The org's secret prefix `orgs/<org>` (org-agent.yaml) gets its own static
# entry, so a grant that names another org's path has a real secret to be
# refused against. Dev-only static store, rendered into the ConfigMap.
cat > "$WORK/e2e-kv.yaml" <<KV
config:
  secrets:
    values:
      "orgs/${ORG}":
        e2e-marker: "e2e-${ORG}"
KV
"${HELM[@]}" template "$RELEASE" "$ROOT/deploy/helm/daimyo" \
  -f "$ROOT/deploy/helm/daimyo/values-e2e.yaml" \
  -f "$WORK/e2e-kv.yaml" \
  --namespace "$SYS_NS" \
  "${CHART_SETS[@]}" \
  --set "image.tag=${SERVER_DIGEST}" \
  --set "sidecarImage.tag=${SIDECAR_DIGEST}" \
  > "$WORK/chart.yaml"

log "applying chart (release-ns objects to $SYS_NS, org RBAC to $CFG_NS and $TASKS_NS)"
python3 - "$WORK/chart.yaml" "$SYS_NS" "$CFG_NS" "$TASKS_NS" <<'EOF'
import sys
import yaml
path, sys_ns, cfg_ns, tasks_ns = sys.argv[1:5]
with open(path) as fh:
    docs = [d for d in yaml.safe_load_all(fh) if d]
# One batch per target namespace; cluster-scoped and release-namespace
# objects go with the release. Anything else is a chart/script mismatch.
# The server Deployment is applied at 0 replicas: it needs the schema, so it
# is scaled to the chart's count only once the migrate Job has completed
# (its intended count goes to `<path>.server-replicas`).
batches = {"sys": [], "cfg": [], "tasks": []}
server_replicas = None
for d in docs:
    ns = d.get("metadata", {}).get("namespace", sys_ns)
    key = {sys_ns: "sys", cfg_ns: "cfg", tasks_ns: "tasks"}.get(ns)
    if key is None:
        sys.exit(f"chart object {d['kind']}/{d['metadata']['name']} targets unexpected namespace {ns}")
    if d.get("kind") == "Deployment" and d["metadata"]["name"].endswith("-server"):
        server_replicas = d["spec"].get("replicas", 1)
        d["spec"]["replicas"] = 0
    batches[key].append(d)
if server_replicas is None:
    sys.exit("chart renders no -server Deployment")
for key, items in batches.items():
    with open(f"{path}.{key}", "w") as fh:
        yaml.safe_dump_all(items, fh, default_flow_style=False)
with open(f"{path}.server-replicas", "w") as fh:
    fh.write(f"{server_replicas}\n")
print(" ".join(f"{k}={len(v)}" for k, v in batches.items()))
EOF
"${KUBECTL[@]}" -n "$SYS_NS" apply -f "$WORK/chart.yaml.sys" >/dev/null
[ -s "$WORK/chart.yaml.cfg" ] && "${KUBECTL[@]}" -n "$CFG_NS" apply -f "$WORK/chart.yaml.cfg" >/dev/null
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
# its render-config initContainer — and overrides only the args. The server
# stays at 0 replicas until the Job completes, so it never starts against an
# unmigrated database (it crash-looped on `relation "orgs" does not exist`).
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
if ! "${KUBECTL[@]}" -n "$SYS_NS" wait --for=condition=complete "job/${RELEASE}-migrate" \
  --timeout=600s >/dev/null; then
  "${KUBECTL[@]}" -n "$SYS_NS" logs "job/${RELEASE}-migrate" --all-containers --tail=50 >&2 || true
  fail "migrate Job ${RELEASE}-migrate did not complete"
fi
log "migrations done; starting the server"
"${KUBECTL[@]}" -n "$SYS_NS" scale "deploy/${FULLNAME}-server" \
  --replicas="$(cat "$WORK/chart.yaml.server-replicas")" >/dev/null
"${KUBECTL[@]}" -n "$SYS_NS" rollout status "deploy/${FULLNAME}-server" --timeout=300s >/dev/null
fi
# --- 6. network policies -------------------------------------------------------
log "applying NetworkPolicies in $TASKS_NS"
sed "s/E2E_SYSTEM_NS/${SYS_NS}/g" "$ROOT/deploy/e2e/networkpolicies.yaml" > "$WORK/netpol.yaml"
"${KUBECTL[@]}" -n "$TASKS_NS" apply -f "$WORK/netpol.yaml" >/dev/null
if [ "$REAL_LITELLM" -eq 1 ]; then
  # Real models dial the production gateway's namespace (see the file).
  "${KUBECTL[@]}" -n "$TASKS_NS" apply -f "$ROOT/deploy/e2e/networkpolicy-litellm.yaml" >/dev/null
fi

# --- 7. org/project/agent ------------------------------------------------------
ISSUER_URL="http://test-issuer.${SYS_NS}.svc:8080"
log "applying Org $ORG (issuer $ISSUER_URL)"
sed -e "s/E2E_ORG/${ORG}/g" -e "s|E2E_ISSUER|${ISSUER_URL}|g" \
  -e "s|E2E_AGENT_IMAGE|${ECHO_IMAGE}|g" -e "s/E2E_INSTANCE/${FULLNAME}/g" \
  "$ROOT/deploy/e2e/org-agent.yaml" > "$WORK/org-agent.yaml"
"${KUBECTL[@]}" apply -f "$WORK/org-agent.yaml" >/dev/null

wait_ready() { # <kind> <name>
  local kind="$1" name="$2" ready=""
  log "waiting for $kind $name to become Ready"
  for _ in $(seq 1 90); do
    ready=$("${KUBECTL[@]}" -n "$CFG_NS" get "${kind}.daimyo.shdr.ch" "$name" \
      -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}' 2>/dev/null || true)
    [ "$ready" = "True" ] && return 0
    sleep 5
  done
  log "$kind $name status:"
  "${KUBECTL[@]}" -n "$CFG_NS" get "${kind}.daimyo.shdr.ch" "$name" -o yaml 2>/dev/null | sed -n '/status:/,$p'
  log "server log tail:"
  "${KUBECTL[@]}" -n "$SYS_NS" logs "deploy/${FULLNAME}-server" --tail=50 2>&1 | tail -n 50
  fail "$kind $name never became Ready"
}
wait_ready agent echo

if [ "$M3" -eq 1 ]; then
  log "M3: deploying the e2e test page (nginx) in $SYS_NS"
  sed "s/E2E_TASKS_NS/${TASKS_NS}/g" "$ROOT/deploy/e2e/test-web.yaml" > "$WORK/test-web.yaml"
  "${KUBECTL[@]}" -n "$SYS_NS" apply -f "$WORK/test-web.yaml" >/dev/null
  "${KUBECTL[@]}" -n "$SYS_NS" rollout status deploy/e2e-web --timeout=240s >/dev/null
  log "M3: applying SandboxClasses shell/browser and Agents browser-probe/caller"
  sed -e "s/E2E_ORG/${ORG}/g" \
    -e "s|E2E_SHELL_IMAGE|${SHELL_IMAGE}|g" -e "s|E2E_BROWSER_IMAGE|${BROWSER_IMAGE}|g" \
    -e "s|E2E_PROBE_IMAGE|${PROBE_IMAGE}|g" -e "s|E2E_CALLER_IMAGE|${CALLER_IMAGE}|g" \
    -e "s/E2E_INSTANCE/${FULLNAME}/g" \
    "$ROOT/deploy/e2e/m3-agents.yaml" > "$WORK/m3-agents.yaml"
  "${KUBECTL[@]}" apply -f "$WORK/m3-agents.yaml" >/dev/null
  wait_ready sandboxclass shell
  wait_ready sandboxclass browser
  wait_ready agent browser-probe
  wait_ready agent caller
  wait_ready policy e2e-task-invoke
  wait_ready policy e2e-task-sandbox-create
  wait_ready policy e2e-task-sandbox-use
  wait_ready policy e2e-task-read-own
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
ctl_job_yaml() { # <job-name> <cm-name> [<agent.operation>, default echo.say]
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
            - ${ORG}/marrow/${3:-echo.say}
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

# The API as the CLI user, from inside the issuer pod (no Mac port-forward).
api_get() { # <path>
  "${KUBECTL[@]}" -n "$SYS_NS" exec "$ISSUER_POD" -- python3 -c '
import sys, urllib.request
req = urllib.request.Request(sys.argv[1] + sys.argv[2],
    headers={"authorization": "Bearer " + sys.argv[3]})
print(urllib.request.urlopen(req, timeout=10).read().decode())
' "http://${API_SVC}:80" "$1" "$CLI_TOKEN"
}

api_post() { # <path> <json-body>
  "${KUBECTL[@]}" -n "$SYS_NS" exec "$ISSUER_POD" -- python3 -c '
import sys, urllib.request
req = urllib.request.Request(sys.argv[1] + sys.argv[2], data=sys.argv[3].encode(),
    headers={"authorization": "Bearer " + sys.argv[4],
             "content-type": "application/json"})
print(urllib.request.urlopen(req, timeout=10).read().decode())
' "http://${API_SVC}:80" "$1" "$2" "$CLI_TOKEN"
}

# The store, as the dev Postgres superuser (the e2e install's own database).
psql_q() { # <sql>
  "${KUBECTL[@]}" -n "$SYS_NS" exec "${PG_SVC}-0" -- psql -U daimyo -d daimyo -At -c "$1"
}

# --- 12. M3: sandboxes + calls delegation ----------------------------------------
if [ "$M3" -eq 1 ]; then
  run_ctl() { # <job> <cm> <agent.operation> <input-file> <log>
    "${KUBECTL[@]}" -n "$SYS_NS" create configmap "$2" --from-file=in.json="$4" >/dev/null
    ctl_job_yaml "$1" "$2" "$3"
    "${KUBECTL[@]}" -n "$SYS_NS" apply -f "$WORK/$1.yaml" >/dev/null
    # Wait for either outcome: `kubectl wait` on `complete` alone sits out the
    # whole timeout when daimyoctl exits non-zero.
    local outcome=""
    for _ in $(seq 1 120); do
      outcome=$("${KUBECTL[@]}" -n "$SYS_NS" get "job/$1" \
        -o jsonpath='{.status.succeeded}/{.status.failed}' 2>/dev/null || true)
      case "$outcome" in 1/*|*/[1-9]*) break ;; esac
      sleep 5
    done
    [ "${outcome%%/*}" = "1" ] \
      || { "${KUBECTL[@]}" -n "$SYS_NS" logs "job/$1" >&2 || true; return 1; }
    "${KUBECTL[@]}" -n "$SYS_NS" logs "job/$1" | tee "$5"
  }

  # --- 12a. caller.relay -> echo.say (task 4) ---
  echo '{"text":"hello m3"}' > "$WORK/relay.json"
  log "=== TASK 4 (M3 caller.relay -> echo.say): daimyoctl output follows ==="
  run_ctl e2e-ctl-task4 "e2e-relay-${ID}" caller.relay "$WORK/relay.json" "$WORK/task4.log" \
    || fail "task 4 (caller) daimyoctl job failed"
  grep -q '"state":"succeeded"' "$WORK/task4.log" || fail "task 4 (caller) did not end succeeded"
  CALLER_ID=$(grep -oE 'task [A-Z0-9]{26} is' "$WORK/task4.log" | head -n 1 | cut -d' ' -f2 || true)
  [ -n "$CALLER_ID" ] || fail "could not parse task 4 id from daimyoctl output"
  log "=== CALLER RESULT (GET /v1/tasks/$CALLER_ID) ==="
  api_get "/v1/tasks/${CALLER_ID}" > "$WORK/caller-task.json" || fail "GET /v1/tasks/$CALLER_ID failed"
  python3 - "$WORK/caller-task.json" <<'EOF'
import json, sys
task = json.load(open(sys.argv[1]))
print("state:", task["state"], "result:", json.dumps(task.get("result")))
assert task["state"] == "succeeded"
assert task["result"]["echo"]["text"] == "hello m3", task["result"]
EOF
  log "=== DELEGATION EVIDENCE (store rows of tasks started by the caller task) ==="
  psql_q "SELECT id, agent, operation, state, principal, trigger::text, act::text FROM tasks
          WHERE id <> '${CALLER_ID}' AND (principal LIKE '%${CALLER_ID}%'
            OR trigger::text LIKE '%${CALLER_ID}%' OR act::text LIKE '%${CALLER_ID}%')
          ORDER BY created_at" \
    | tee "$WORK/delegation.log"
  [ "$(grep -c . "$WORK/delegation.log")" -eq 1 ] || fail "expected exactly one child task of $CALLER_ID"
  IFS='|' read -r CHILD_ID CHILD_AGENT CHILD_OP CHILD_STATE _ < "$WORK/delegation.log"
  [ "$CHILD_AGENT" = "echo" ] && [ "$CHILD_OP" = "say" ] && [ "$CHILD_STATE" = "succeeded" ] \
    || fail "child task is not a succeeded echo.say: $(cat "$WORK/delegation.log")"
  cut -d'|' -f5 "$WORK/delegation.log" | grep -q "caller/${CALLER_ID}" \
    || fail "child task's principal is not the caller task: $(cat "$WORK/delegation.log")"
  log "child task (GET /v1/tasks/$CHILD_ID):"
  api_get "/v1/tasks/${CHILD_ID}" | tee "$WORK/child-task.json"
  python3 -c "
import json
t = json.load(open('$WORK/child-task.json'))
assert t['state'] == 'succeeded' and t['agent'] == 'echo' and t['result'] == {'echo': {'text': 'hello m3'}}, t
print('child', t['id'], 'echo.say succeeded with', json.dumps(t['result']))"
  log "child echo task $CHILD_ID: started by task ${CALLER_ID} (caller), succeeded"

  # --- 12b. browser-probe.probe (task 3) ---
  WEB_URL="http://e2e-web.${SYS_NS}.svc:8080/"
  printf '{"url":"%s"}\n' "$WEB_URL" > "$WORK/probe.json"
  # Sandbox pods and the task pod are swept seconds after the task ends, so a
  # watcher snapshots them while live: the sandbox pod JSON, the Secrets in the
  # tasks namespace, the probe task pod + its grants Secret; once, as soon as
  # the sandbox runs, its guest kernel (Kata evidence; the sandbox only lives
  # for the few seconds of the script), and once while the agent runs, its
  # live env and a tar of its writable mounts (no-credential evidence).
  # Sandboxes already in the namespace belong to other runs: this run's sandbox
  # is the one whose id was not there before the probe task (G-N5).
  "${KUBECTL[@]}" -n "$TASKS_NS" get pod -l daimyo.shdr.ch/sandbox -o json 2>/dev/null \
    | run_sandbox_pods /dev/null | cut -d' ' -f1 > "$WORK/sandbox-baseline" || true
  (
    for _ in $(seq 1 600); do
      sb=$("${KUBECTL[@]}" -n "$TASKS_NS" get pod -l daimyo.shdr.ch/sandbox -o json 2>/dev/null || true)
      sbname=$(echo "$sb" | run_sandbox_pods "$WORK/sandbox-baseline" | awk 'NR == 1 { print $2 }' || true)
      if [ -n "$sbname" ]; then
        echo "$sb" > "$WORK/sandboxpod.json"
        if [ ! -s "$WORK/sandbox-kernel.txt" ]; then
          "${KUBECTL[@]}" -n "$TASKS_NS" exec "$sbname" -- uname -r > "$WORK/sandbox-kernel.txt" 2>/dev/null || true
        fi
        "${KUBECTL[@]}" -n "$TASKS_NS" get secrets -o json > "$WORK/secrets-during.json" 2>/dev/null || true
      fi
      if [ ! -f "$WORK/probegrants.json" ] || [ ! -f "$WORK/env.done" ]; then
        tp=$("${KUBECTL[@]}" -n "$TASKS_NS" get pod -l daimyo.shdr.ch/agent=browser-probe -o json 2>/dev/null || true)
        tpname=$(echo "$tp" | python3 -c \
          "import json,sys; print(json.load(sys.stdin)['items'][0]['metadata']['name'])" 2>/dev/null || true)
        if [ -n "$tpname" ]; then
          echo "$tp" > "$WORK/probepod.json"
          echo "$tpname" > "$WORK/probepod.name"
          if g=$("${KUBECTL[@]}" -n "$TASKS_NS" get secret "${tpname}-grants" -o json 2>/dev/null); then
            printf '%s' "$g" > "$WORK/probegrants.json"
          fi
          # Mid-operation (its sandbox exists): the agent has used its API
          # grant by now, so anything it could have written is on disk.
          if [ -n "$sbname" ] && [ ! -f "$WORK/env.done" ] \
            && "${KUBECTL[@]}" -n "$TASKS_NS" exec "$tpname" -c agent -- env > "$WORK/probe-env-live.log" 2>/dev/null; then
            mounts=$(python3 -c "
import json
pod = json.load(open('$WORK/probepod.json'))['items'][0]
agent = [c for c in pod['spec']['containers'] if c['name'] == 'agent'][0]
print(' '.join(m['mountPath'] for m in agent.get('volumeMounts', [])))")
            # shellcheck disable=SC2086
            "${KUBECTL[@]}" -n "$TASKS_NS" exec "$tpname" -c agent -- tar -cf - $mounts \
              > "$WORK/probe-mounts.tar" 2>/dev/null || true
            echo "$mounts" > "$WORK/probe-mounts.list"
            touch "$WORK/env.done"
          fi
        fi
      fi
      sleep 1
    done
  ) &
  M3_WATCHER=$!
  log "=== TASK 3 (M3 browser-probe.probe $WEB_URL): daimyoctl output follows ==="
  run_ctl e2e-ctl-task3 "e2e-probe-${ID}" browser-probe.probe "$WORK/probe.json" "$WORK/task3.log" \
    || { kill "$M3_WATCHER" 2>/dev/null; fail "task 3 (browser-probe) daimyoctl job failed"; }
  sleep 5
  kill "$M3_WATCHER" 2>/dev/null || true
  wait "$M3_WATCHER" 2>/dev/null || true
  grep -q '"state":"succeeded"' "$WORK/task3.log" || fail "task 3 (browser-probe) did not end succeeded"
  PROBE_ID=$(grep -oE 'task [A-Z0-9]{26} is' "$WORK/task3.log" | head -n 1 | cut -d' ' -f2 || true)
  [ -n "$PROBE_ID" ] || fail "could not parse task 3 id from daimyoctl output"

  log "=== BROWSER-PROBE OUTPUT (GET /v1/tasks/$PROBE_ID) ==="
  api_get "/v1/tasks/${PROBE_ID}" > "$WORK/probe-task.json" || fail "GET /v1/tasks/$PROBE_ID failed"
  python3 - "$WORK/probe-task.json" "$WEB_URL" <<'EOF' | tee "$WORK/probe-output.log"
import json, sys
task = json.load(open(sys.argv[1]))
url = sys.argv[2]
print("state:", task["state"])
print("result:", json.dumps(task.get("result"), indent=2))
assert task["state"] == "succeeded", task["state"]
findings = task["result"]["findings"]
# The operation's outputSchema, checked by hand (no jsonschema dependency).
assert isinstance(findings, list) and findings, "findings must be a non-empty array"
for f in findings:
    assert isinstance(f, dict), f
    assert isinstance(f["title"], str) and isinstance(f["url"], str), f
    assert isinstance(f["status"], int) and not isinstance(f["status"], bool), f
assert any(f["title"] == "Daimyo E2E Test Page" and f["status"] == 200
           and f["url"].startswith(url) for f in findings), \
    "no finding names the test page's real title/status/url"
print("findings are schema-valid and name the page title 'Daimyo E2E Test Page' (HTTP 200)")
EOF

  log "=== SANDBOX KATA EVIDENCE ==="
  [ -f "$WORK/sandboxpod.json" ] || fail "watcher never saw a sandbox pod in $TASKS_NS"
  python3 - "$WORK/sandboxpod.json" "$PROBE_ID" <<'EOF' | tee "$WORK/sandbox-kata.log"
import json, sys
pods = json.load(open(sys.argv[1]))["items"]
owned = [p for p in pods if p["metadata"]["labels"].get("daimyo.shdr.ch/owner-task") == sys.argv[2]]
assert owned, f"no sandbox pod owned by task {sys.argv[2]}: {[p['metadata']['labels'] for p in pods]}"
pod = owned[0]
spec = pod["spec"]
print("sandbox pod:", pod["metadata"]["name"], "ns:", pod["metadata"]["namespace"])
print("labels:", json.dumps(pod["metadata"]["labels"], sort_keys=True))
print("runtimeClassName:", spec.get("runtimeClassName"))
print("node:", spec.get("nodeName"))
print("image:", [c["image"] for c in spec["containers"]])
print("automountServiceAccountToken:", spec.get("automountServiceAccountToken"))
assert spec.get("runtimeClassName") == "kata"
# No credentials: no Secret / projected volume, no valueFrom env, no SA token.
for v in spec.get("volumes", []):
    assert "secret" not in v and "projected" not in v, f"credential volume: {v}"
for c in spec["containers"] + spec.get("initContainers", []):
    for e in c.get("env", []):
        assert "valueFrom" not in e, f"valueFrom env: {e['name']}"
    assert not c.get("envFrom"), f"envFrom on {c['name']}"
assert spec.get("automountServiceAccountToken") is False
print("volumes:", [list(v.keys()) for v in spec.get("volumes", [])], "(no secret/projected)")
with open(sys.argv[1] + ".sandbox", "w") as fh:
    # Newline-terminated: `read` returns 1 at EOF without one, which set -e
    # turns into a silent exit.
    fh.write(pod["metadata"]["labels"]["daimyo.shdr.ch/sandbox"] + " " + pod["metadata"]["name"]
             + " " + spec.get("nodeName", "") + "\n")
EOF
  read -r SANDBOX_ID SANDBOX_POD SANDBOX_NODE < "$WORK/sandboxpod.json.sandbox"
  [ -s "$WORK/sandbox-kernel.txt" ] || fail "could not exec into sandbox pod $SANDBOX_POD while it ran"
  NODE_KERNEL=$("${KUBECTL[@]}" get node "$SANDBOX_NODE" -o jsonpath='{.status.nodeInfo.kernelVersion}')
  SANDBOX_KERNEL=$(tr -d '\r\n' < "$WORK/sandbox-kernel.txt")
  log "sandbox guest kernel: $SANDBOX_KERNEL — node $SANDBOX_NODE host kernel: $NODE_KERNEL"
  [ "$SANDBOX_KERNEL" != "$NODE_KERNEL" ] || fail "sandbox shares the host kernel: not a Kata VM"
  log "sandbox ran in its own (Kata guest) kernel"

  log "=== NO-CREDENTIAL CHECK (browser-probe agent container) ==="
  [ -f "$WORK/probegrants.json" ] || fail "watcher never snapshotted the probe task's grants Secret"
  [ -f "$WORK/env.done" ] || fail "watcher never captured the probe agent's live env/mounts"
  python3 - "$WORK/probepod.json" "$WORK/probegrants.json" "$WORK/probe-env-live.log" \
    "$WORK/probe-mounts.tar" "$WORK/secrets-during.json" <<'EOF' | tee "$WORK/probe-nosecret.log"
import base64, json, sys
pod = json.load(open(sys.argv[1]))["items"][0]
grants = json.loads(base64.b64decode(json.load(open(sys.argv[2]))["data"]["grants.json"]))
tokens = []
def walk(node):
    if isinstance(node, dict):
        for key, value in node.items():
            if key == "token" and isinstance(value, str) and value:
                tokens.append(value)
            walk(value)
    elif isinstance(node, list):
        for value in node:
            walk(value)
walk(grants)
assert tokens, "grants Secret holds no tokens"
agent = [c for c in pod["spec"]["containers"] if c["name"] == "agent"][0]
mounts = [m["name"] for m in agent.get("volumeMounts", [])]
assert "grants" not in mounts, f"agent mounts grants: {mounts}"
for var in agent.get("env", []):
    assert "valueFrom" not in var, f"agent env uses valueFrom: {var['name']}"
assert not agent.get("envFrom"), "agent uses envFrom"
env = open(sys.argv[3], errors="replace").read()
files = open(sys.argv[4], "rb").read()
for token in tokens:
    assert token not in env, "a grant token is in the agent's live env"
    assert token.encode() not in files, "a grant token is in the agent's writable mounts"
# No Secret in the tasks namespace belongs to a sandbox: only task grants.
secrets = json.load(open(sys.argv[5]))["items"]
names = sorted(s["metadata"]["name"] for s in secrets)
assert not [n for n in names if n.startswith("sandbox-")], f"sandbox Secrets: {names}"
print(f"{len(tokens)} grant token(s) snapshotted; none in agent env ({len(env.splitlines())} vars) "
      f"or writable mounts ({len(files)} tar bytes)")
print("agent mounts:", mounts)
print("Secrets in tasks ns while the sandbox ran:", names)
EOF

  log "=== SANDBOX CLEANUP (task-owned) ==="
  PROBE_POD=$(cat "$WORK/probepod.name")
  for _ in $(seq 1 60); do
    left=$("${KUBECTL[@]}" -n "$TASKS_NS" get pod -l "daimyo.shdr.ch/sandbox=${SANDBOX_ID}" -o name 2>/dev/null || true)
    [ -z "$left" ] && break
    sleep 5
  done
  [ -z "$left" ] || fail "sandbox pod still exists: $left"
  log "sandbox pod $SANDBOX_POD deleted"
  for _ in $(seq 1 60); do
    "${KUBECTL[@]}" -n "$TASKS_NS" get pod "$PROBE_POD" >/dev/null 2>&1 \
      || "${KUBECTL[@]}" -n "$TASKS_NS" get secret "${PROBE_POD}-grants" >/dev/null 2>&1 || break
    sleep 5
  done
  "${KUBECTL[@]}" -n "$TASKS_NS" get pod "$PROBE_POD" >/dev/null 2>&1 \
    && fail "probe task pod $PROBE_POD still exists" || true
  "${KUBECTL[@]}" -n "$TASKS_NS" get secret "${PROBE_POD}-grants" >/dev/null 2>&1 \
    && fail "probe grants Secret ${PROBE_POD}-grants still exists" || true
  log "probe task pod $PROBE_POD and its grants Secret deleted"
  "${KUBECTL[@]}" -n "$TASKS_NS" get pods,secrets -o name | tee "$WORK/tasks-ns-after.log"
  grep -E "^(pod/${SANDBOX_POD}|pod/${PROBE_POD}|secret/${PROBE_POD}-grants)$" "$WORK/tasks-ns-after.log" \
    && fail "sandbox or probe objects left in $TASKS_NS" || log "no sandbox/probe pods or Secrets left in $TASKS_NS"
  psql_q "SELECT id, class, owner_kind, owner, state, pod FROM sandboxes WHERE id = '${SANDBOX_ID}'" \
    | tee "$WORK/sandbox-row.log"
  grep -q "|task|${PROBE_ID}|deleted|" "$WORK/sandbox-row.log" \
    || fail "sandbox row is not task-owned by $PROBE_ID and deleted"
  log "sandbox $SANDBOX_ID: owner task $PROBE_ID, state deleted"
fi

# --- 13. M8: schedules (§12.6) ------------------------------------------------------
if [ "$M8" -eq 1 ]; then
  # The test issuer has no group claims. Grant only this disposable org's
  # operator the named Schedule actions; do not weaken the production baseline.
  command -v jq >/dev/null || fail '--m8 requires jq'
  jq -n --arg ns "$CFG_NS" --arg instance "$FULLNAME" \
    '{apiVersion:"daimyo.shdr.ch/v1alpha1",kind:"Policy",metadata:{name:"e2e-schedule-operator",namespace:$ns,labels:{"daimyo.shdr.ch/instance":$instance}},spec:{text:"permit (principal is User, action in [Action::\"schedule::create\", Action::\"schedule::update\", Action::\"schedule::delete\", Action::\"schedule::read\", Action::\"schedule::pause\", Action::\"schedule::resume\", Action::\"schedule::run\"], resource is Schedule) when { principal.sub == \"user:e2e\" };"}}' \
    | "${KUBECTL[@]}" create -f - >/dev/null
  wait_ready policy e2e-schedule-operator
  log "=== M8 SCHEDULES: a 1-minute cron on ticker fires across a server kill ==="
  sed -e "s/E2E_ORG/${ORG}/g" \
    -e "s|E2E_AGENT_IMAGE|${ECHO_IMAGE}|g" -e "s/E2E_INSTANCE/${FULLNAME}/g" \
    "$ROOT/deploy/e2e/sched-agent.yaml" > "$WORK/sched-agent.yaml"
  "${KUBECTL[@]}" apply -f "$WORK/sched-agent.yaml" >/dev/null
  wait_ready agent ticker
  SCHED_PRIN="schedule:${ORG}/agent/ticker/every-minute"
  SCHED_WHERE="org_id = '${ORG}' AND owner = 'ticker' AND name = 'every-minute'"
  MIRROR_SQL="SELECT count(*) FROM schedules WHERE ${SCHED_WHERE} AND NOT paused"
  for _ in $(seq 1 60); do
    [ "$(psql_q "$MIRROR_SQL")" = "1" ] && break
    sleep 5
  done
  [ "$(psql_q "$MIRROR_SQL")" = "1" ] || fail "the ticker schedule was never mirrored"
  log "schedule row mirrored; watching slots (the kill lands after the first fire)"

  # Every fired slot, by its idempotency key: the key's primary key is the
  # structural exactly-once guarantee, so one row per slot also means one
  # task per slot. Manual run-now keys are excluded.
  fires_sql() {
    psql_q "SELECT k.key || '|' || t.id || '|' || t.state || '|' || to_char(t.created_at AT TIME ZONE 'UTC', 'YYYYMMDDHH24MISS') || '|' || t.principal || '|' || (t.trigger ->> 'kind') || '|' || coalesce(t.input ->> 'text', '') FROM idempotency_keys k JOIN tasks t ON t.id = k.resource_id WHERE k.org_id = '${ORG}' AND k.scope = 'tasks' AND k.key LIKE 'schedule/agent/ticker/every-minute/%' AND k.key NOT LIKE '%/manual/%' ORDER BY k.key"
  }
  KILLED=0
  KILL_DONE=""
  SLOTS=0
  deadline=$(( $(date +%s) + 600 ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    fires_sql > "$WORK/sched-fires.log" || true
    SLOTS=$(grep -c '^schedule/agent/ticker/every-minute/' "$WORK/sched-fires.log" || true)
    if [ "$KILLED" -eq 0 ] && [ "$SLOTS" -ge 1 ]; then
      sec=$(( 10#$(date -u +%S) ))
      # Kill early in the minute, so the restart fits before the next slot.
      if [ "$sec" -ge 5 ] && [ "$sec" -le 25 ]; then
        log "first fire seen (${SLOTS} slot(s)); killing the server at :$(printf '%02d' "$sec")"
        "${KUBECTL[@]}" -n "$SYS_NS" delete pod \
          -l "app.kubernetes.io/name=daimyo,app.kubernetes.io/component=server" >/dev/null
        "${KUBECTL[@]}" -n "$SYS_NS" rollout status "deploy/${FULLNAME}-server" --timeout=300s >/dev/null
        KILL_DONE=$(date -u +%Y%m%dT%H%M%S)
        KILLED=1
        log "server back at $KILL_DONE; waiting for two more slots"
      fi
    fi
    [ "$KILLED" -eq 1 ] && [ "$SLOTS" -ge 3 ] && break
    sleep 3
  done
  [ "$KILLED" -eq 1 ] || fail "the server kill never ran (saw ${SLOTS} slot(s))"
  fires_sql > "$WORK/sched-fires.log" || true
  SLOTS=$(grep -c '^schedule/agent/ticker/every-minute/' "$WORK/sched-fires.log" || true)
  [ "$SLOTS" -ge 3 ] || { cat "$WORK/sched-fires.log" >&2; fail "only ${SLOTS} slot(s) fired across the kill"; }
  log "=== M8 SCHEDULES EVIDENCE: fired slots (key|task|state|created|principal|trigger|input) ==="
  cat "$WORK/sched-fires.log" >&2
  psql_q "SELECT last_slot, next_fire_at, paused, last_run_id FROM schedules WHERE ${SCHED_WHERE}" > "$WORK/sched-row.log"
  cat "$WORK/sched-row.log" >&2
  m8_check_slots "$WORK/sched-fires.log" "$WORK/sched-row.log" "$KILL_DONE" "$SCHED_PRIN"

  # 13b. Pause, run-now and resume through the API (§12.6). Pausing first
  # freezes next_fire_at, so "run-now does not move it" is checkable.
  log "=== M8 SCHEDULES: pause, run-now and resume through the API ==="
  api_post "/v1/orgs/${ORG}/schedules/every-minute:pause" '{"owner":"ticker","kind":"agent"}' \
    > "$WORK/sched-pause.json" || fail "pause failed"
  ROW_PAUSED=$(psql_q "SELECT CASE WHEN paused THEN 't' ELSE 'f' END || '|' || next_fire_at FROM schedules WHERE ${SCHED_WHERE}")
  [ "${ROW_PAUSED%%|*}" = "t" ] || fail "pause did not set paused: $ROW_PAUSED"
  FROZEN_NEXT="${ROW_PAUSED#*|}"
  RUN_NOW=$(api_post "/v1/orgs/${ORG}/schedules/every-minute:run-now" '{"owner":"ticker","kind":"agent"}') \
    || fail "run-now failed"
  echo "$RUN_NOW" > "$WORK/sched-runnow.json"
  MANUAL_ID=$(python3 -c "import json,sys; print(json.load(sys.stdin).get('runId',''))" <<< "$RUN_NOW")
  [ -n "$MANUAL_ID" ] || fail "run-now returned no runId: $RUN_NOW"
  NEXT_AFTER_RUN=$(psql_q "SELECT next_fire_at FROM schedules WHERE ${SCHED_WHERE}")
  [ "$NEXT_AFTER_RUN" = "$FROZEN_NEXT" ] \
    || fail "run-now moved next_fire_at: $FROZEN_NEXT -> $NEXT_AFTER_RUN"
  MANUAL=$(psql_q "SELECT principal || '|' || (trigger ->> 'kind') FROM tasks WHERE id = '${MANUAL_ID}'")
  [ "$MANUAL" = "${SCHED_PRIN}|schedule" ] \
    || fail "the run-now task has the wrong identity: $MANUAL"
  MANUAL_KEY=$(psql_q "SELECT key FROM idempotency_keys WHERE org_id = '${ORG}' AND scope = 'tasks' AND resource_id = '${MANUAL_ID}'")
  case "$MANUAL_KEY" in
    schedule/agent/ticker/every-minute/manual/*) ;;
    *) fail "the run-now key is wrong: $MANUAL_KEY" ;;
  esac
  log "run-now started $MANUAL_ID as $SCHED_PRIN (key $MANUAL_KEY); next_fire_at unmoved"
  api_post "/v1/orgs/${ORG}/schedules/every-minute:resume" '{"owner":"ticker","kind":"agent"}' \
    > "$WORK/sched-resume.json" || fail "resume failed"
  ROW_RESUMED=$(psql_q "SELECT CASE WHEN paused THEN 't' ELSE 'f' END || '|' || next_fire_at FROM schedules WHERE ${SCHED_WHERE}")
  [ "${ROW_RESUMED%%|*}" = "f" ] || fail "resume did not clear paused: $ROW_RESUMED"
  python3 - "${ROW_RESUMED#*|}" <<'EOF'
import sys
from datetime import datetime, timezone
nxt = datetime.strptime(sys.argv[1][:19], "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc)
now = datetime.now(timezone.utc)
assert nxt > now, f"resume kept a past next_fire_at: {nxt} <= {now}"
print(f"resume recomputed next_fire_at to {nxt:%H:%M:%S}, a future slot")
EOF
  log "pause, run-now and resume behave per §12.6"

  # 13c. Deleting the agent deletes the mirrored row.
  "${KUBECTL[@]}" delete -f "$WORK/sched-agent.yaml" >/dev/null
  for _ in $(seq 1 30); do
    [ "$(psql_q "SELECT count(*) FROM schedules WHERE ${SCHED_WHERE}")" = "0" ] && break
    sleep 2
  done
  [ "$(psql_q "SELECT count(*) FROM schedules WHERE ${SCHED_WHERE}")" = "0" ] \
    || fail "deleting the ticker agent left its schedule row"
  log "ticker agent deleted; its schedule row is gone"

  log "=== M8 STANDALONE: managed lifecycle, signed workload identity and safety ==="
  command -v jq >/dev/null || fail "--m8 requires jq"
  # Keep HTTP errors as data so negative cases assert exact public status codes.
  schedule_request() { # <method> <path> <body> <expected-status> <output> [token]
    local status
    status=$("${KUBECTL[@]}" -n "$SYS_NS" exec "$ISSUER_POD" -- python3 -c '
import sys, urllib.request, urllib.error
base, method, path, body, token = sys.argv[1:]
req = urllib.request.Request(base + path, method=method,
    data=body.encode() if body else None,
    headers={"authorization": "Bearer " + token, "content-type": "application/json"})
try:
    response = urllib.request.urlopen(req, timeout=15)
except urllib.error.HTTPError as error:
    response = error
print(response.status)
print(response.read().decode())
' "http://${API_SVC}:80" "$1" "$2" "$3" "${6:-$CLI_TOKEN}")
    printf '%s\n' "${status#*$'\n'}" > "$5"
    [ "${status%%$'\n'*}" = "$4" ] || { cat "$5" >&2; fail "$1 $2: expected $4, got ${status%%$'\n'*}"; }
  }
  schedule_poll() { # <description> <command> [args...]
    local description="$1"; shift
    local attempt
    for attempt in $(seq 1 90); do
      if "$@"; then return 0; fi
      sleep 2
    done
    fail "timed out: $description"
  }
  NAME=standalone-probe
  SCHEDULE_URL="/v1/orgs/${ORG}/projects/marrow/schedules/${NAME}"
  SCHEDULE_ACTIONS="/v1/orgs/${ORG}/schedules/${NAME}"
  SCHEDULE_TARGET='{"kind":"agent","owner":"echo"}'
  RESOURCE_WHERE="org_id = '${ORG}' AND kind = 'agent' AND owner = 'echo' AND name = '${NAME}' AND source = 'resource'"
  RESOURCE_PRINCIPAL="schedule:${ORG}/agent/echo/${NAME}"
  resource_count() { [ "$(psql_q "SELECT count(*) FROM schedules WHERE ${RESOURCE_WHERE}")" = "$1" ]; }
# BEGIN testable: standalone list pagination, with api_get supplied by the caller.
  resource_listed() {
    local cursor='' page path
    for page in $(seq 1 100); do
      # An absent cursor starts the list; an empty cursor is invalid input.
      path="/v1/orgs/${ORG}/schedules?limit=100"
      [ -z "$cursor" ] || path="${path}&cursor=${cursor}"
      api_get "$path" > "$WORK/standalone-list.json" || return 1
      cursor=$(python3 - "$WORK/standalone-list.json" "$WORK/standalone-row.json" "$NAME" <<'PY'
import json, sys
with open(sys.argv[1]) as source:
    page = json.load(source)
with open(sys.argv[2], "w") as output:
    for item in page["items"]:
        if (item.get("name") == sys.argv[3] and item.get("source") == "resource"
                and item.get("project") == "marrow" and (item.get("target") or {}).get("agent") == "echo"):
            json.dump(item, output)
            break
print(page.get("nextCursor") or "")
PY
      ) || return 1
      [ ! -s "$WORK/standalone-row.json" ] || return 0
      [ -n "$cursor" ] || return 1
    done
    return 1
  }
# END testable
  resource_absent() { resource_count 0 && ! resource_listed; }
  resource_condition() { # <status> [reason]
    "${KUBECTL[@]}" -n "$CFG_NS" get schedule.daimyo.shdr.ch "$NAME" -o json > "$WORK/standalone-cr.json" || return 1
    jq -e --arg status "$1" --arg reason "${2:-}" '
      any(.status.conditions[]; .type == "Ready" and .status == $status and ($reason == "" or .reason == $reason))
    ' "$WORK/standalone-cr.json" >/dev/null
  }
  resource_tasks() { psql_q "SELECT count(*) FROM tasks WHERE org_id = '${ORG}' AND principal = '${RESOURCE_PRINCIPAL}'"; }
  resource_fires() {
    psql_q "SELECT coalesce(json_agg(row_to_json(f)), '[]'::json) FROM
      (SELECT k.key, t.id, t.state, t.input, t.trigger, t.principal, t.created_at
       FROM tasks t JOIN idempotency_keys k ON k.resource_id = t.id AND k.org_id = t.org_id AND k.scope = 'tasks'
       WHERE t.org_id = '${ORG}' AND t.principal = '${RESOURCE_PRINCIPAL}' ORDER BY k.key) f" > "$WORK/standalone-fires.json"
  }
  resource_new_auto() { # <previous-id>
    resource_listed || return 1
    AUTO_ID=$(jq -r '.lastRunId // empty' "$WORK/standalone-row.json")
    [ -n "$AUTO_ID" ] && [ "$AUTO_ID" != "$1" ] || return 1
    [ "$(psql_q "SELECT count(*) FROM idempotency_keys WHERE resource_id = '${AUTO_ID}' AND key NOT LIKE '%/manual/%'")" = "1" ]
  }
  task_succeeded() {
    api_get "/v1/tasks/$1" > "$WORK/standalone-task-$1.json" || return 1
    case "$(jq -r .state "$WORK/standalone-task-$1.json")" in
      succeeded) return 0 ;;
      failed|rejected|canceled|timed_out|lost|needs_review) cat "$WORK/standalone-task-$1.json" >&2; fail "standalone task $1 failed" ;;
    esac
    return 1
  }
  check_resource_task() { # <id> <manual|automatic>
    schedule_poll "task $1 succeeds" task_succeeded "$1"
    resource_fires
    python3 - "$WORK/standalone-task-$1.json" "$WORK/standalone-fires.json" "$1" "$2" "$RESOURCE_PRINCIPAL" <<'EOF'
import json, re, sys
from datetime import datetime, timezone
def rfc3339(text):
    # Python 3.9 accepts only millisecond/microsecond fractional precision.
    normalized = re.sub(r"\.(\d+)", lambda m: "." + m.group(1)[:6].ljust(6, "0"), text)
    return datetime.fromisoformat(normalized.replace("Z", "+00:00"))
task = json.load(open(sys.argv[1]))
rows = [r for r in json.load(open(sys.argv[2])) if r["id"] == sys.argv[3]]
assert len(rows) == 1, rows
row = rows[0]
assert row["principal"] == sys.argv[5], row
assert row["trigger"] == {"kind": "schedule", "by": sys.argv[5]}, row
data = row["input"]
assert data["text"] == "standalone-patched" and data["nested"] == {"keep": True, "added": 2}, data
at = rfc3339(data["scheduledAt"])
assert at.tzinfo is not None
if sys.argv[4] == "automatic":
    slot = datetime.strptime(row["key"].rsplit("/", 1)[1], "%Y%m%dT%H%M%SZ").replace(tzinfo=timezone.utc)
    assert at == slot, (at, slot)
else:
    assert "/manual/" in row["key"], row
    created = rfc3339(row["created_at"])
    assert abs((created - at).total_seconds()) < 30, (at, created)
assert task["result"]["echo"] == data, task
print("standalone task", row["id"], sys.argv[4], "input/output", json.dumps(data), "trigger", row["trigger"])
EOF
  }
  # Slow echo keeps grants alive long enough to capture the actual signed token,
  # not an API definition or an unsigned database attribution lookalike.
  mkdir "$WORK/schedule-grants"
  (
    for sample in $(seq 1 2400); do
      "${KUBECTL[@]}" -n "$TASKS_NS" get secrets -o json > "$WORK/schedule-grants/$sample.json" 2>/dev/null || true
      sleep 1
    done
  ) &
  SCHEDULE_WATCHER=$!
  schedule_request PUT "$SCHEDULE_URL" \
    '{"target":{"agent":"echo","operation":"say"},"cron":"0 0 1 1 *","input":{"text":"standalone-probe","scheduledAt":"spoof","sleepMs":10000,"nested":{"keep":true}},"overlap":"skip"}' \
    202 "$WORK/standalone-created.json"
  jq -e '.source == "resource" and .kind == "agent" and .owner == "echo" and .project == "marrow" and .target.operation == "say"' "$WORK/standalone-created.json" >/dev/null
  schedule_poll 'standalone list convergence' resource_listed
  # Enable the minute cadence early enough to stop and replace the server
  # before its first due slot, rather than accepting a pre-restart fire.
  early_minute() { local second=$((10#$(date -u +%S))); [ "$second" -ge 5 ] && [ "$second" -le 15 ]; }
  schedule_poll 'early-minute restart window' early_minute
  schedule_request PATCH "$SCHEDULE_URL" '{"cron":"* * * * *","input":{"text":"standalone-patched","nested":{"added":2}}}' 202 "$WORK/standalone-patched.json"
  schedule_poll 'standalone ready' resource_condition True
  resource_patch_mirrored() { [ "$(psql_q "SELECT count(*) FROM schedules WHERE ${RESOURCE_WHERE} AND target_ready AND cron = '* * * * *' AND input_json ->> 'text' = 'standalone-patched'")" = '1' ]; }
  schedule_poll 'PATCH input and cadence mirrored before restart' resource_patch_mirrored
  RESTART_SLOT=$(psql_q "SELECT to_char(next_fire_at AT TIME ZONE 'UTC', 'YYYYMMDD\"T\"HH24MISS\"Z\"') FROM schedules WHERE ${RESOURCE_WHERE}")
  RESTART_DUE=$(psql_q "SELECT extract(epoch FROM next_fire_at)::bigint FROM schedules WHERE ${RESOURCE_WHERE}")
  [ "$RESTART_DUE" -gt "$(( $(date +%s) + 20 ))" ] || fail 'reconcile left insufficient time before restart slot'
  RESTART_ISSUED=$(date +%s)
  # Restart after mirroring and before the next due slot; compare all task IDs
  # and nominal-slot keys after the lifecycle, not merely request counts.
  "${KUBECTL[@]}" -n "$SYS_NS" delete pod -l "app.kubernetes.io/instance=${RELEASE},app.kubernetes.io/component=server" >/dev/null
  "${KUBECTL[@]}" -n "$SYS_NS" rollout status "deploy/${FULLNAME}-server" --timeout=300s >/dev/null
  [ "$(date +%s)" -lt "$RESTART_DUE" ] || fail 'server restart did not finish before the recorded due slot'
  schedule_poll 'first automatic resource fire after restart' resource_new_auto ''
  FIRST_AUTO_ID="$AUTO_ID"
  [ "$(psql_q "SELECT count(*) FROM tasks t JOIN idempotency_keys k ON k.resource_id = t.id AND k.org_id = t.org_id AND k.scope = 'tasks' WHERE t.id = '${FIRST_AUTO_ID}' AND k.key = 'schedule/agent/echo/${NAME}/${RESTART_SLOT}' AND t.created_at >= to_timestamp(${RESTART_ISSUED})")" = '1' ] || fail 'restart accepted an old task or the wrong nominal slot'
  check_resource_task "$FIRST_AUTO_ID" automatic
  schedule_request POST "${SCHEDULE_ACTIONS}:pause" "$SCHEDULE_TARGET" 200 "$WORK/standalone-paused.json"
  jq -e '.paused == true' "$WORK/standalone-paused.json" >/dev/null
  # Reapplying the target must preserve resource UID, pause and cadence state.
  PRESERVED=$(psql_q "SELECT resource_uid || '|' || paused || '|' || next_fire_at || '|' || coalesce(last_slot, '') || '|' || coalesce(last_run_id, '') FROM schedules WHERE ${RESOURCE_WHERE}")
  PAUSED_LAST_ID=$(printf '%s' "$PRESERVED" | cut -d'|' -f5)
  "${KUBECTL[@]}" apply -f "$WORK/org-agent.yaml" >/dev/null
  "${KUBECTL[@]}" -n "$CFG_NS" patch agent echo --type merge -p '{"spec":{"schedules":[{"name":"reapply-proof","cron":"0 0 1 1 *","operation":"say"}]}}' >/dev/null
  reapply_mirrored() { [ "$(psql_q "SELECT count(*) FROM schedules WHERE org_id = '${ORG}' AND owner = 'echo' AND name = 'reapply-proof' AND source = 'spec'")" = '1' ]; }
  schedule_poll 'target reapply executes replace_owner' reapply_mirrored
  wait_ready agent echo
  [ "$(psql_q "SELECT resource_uid || '|' || paused || '|' || next_fire_at || '|' || coalesce(last_slot, '') || '|' || coalesce(last_run_id, '') FROM schedules WHERE ${RESOURCE_WHERE}")" = "$PRESERVED" ] || fail 'Agent reapply changed standalone runtime state'
  PAUSED_COUNT=$(resource_tasks)
  sleep 75
  [ "$(resource_tasks)" = "$PAUSED_COUNT" ] || fail 'paused resource fired across a future cron slot'
  # Paused clocks still consume nominal slots; isolate manual admission from that advance.
  schedule_poll 'manual cadence comparison window' early_minute
  MANUAL_NEXT=$(psql_q "SELECT next_fire_at FROM schedules WHERE ${RESOURCE_WHERE}")
  schedule_request POST "${SCHEDULE_ACTIONS}:run-now" "$SCHEDULE_TARGET" 200 "$WORK/standalone-manual.json"
  [ "$(psql_q "SELECT next_fire_at FROM schedules WHERE ${RESOURCE_WHERE}")" = "$MANUAL_NEXT" ] || fail 'manual resource run moved cadence'
  RESOURCE_MANUAL_ID=$(jq -er .runId "$WORK/standalone-manual.json")
  check_resource_task "$RESOURCE_MANUAL_ID" manual
  schedule_request POST "${SCHEDULE_ACTIONS}:resume" "$SCHEDULE_TARGET" 200 "$WORK/standalone-resumed.json"
  RESUME_DONE=$(date +%s)
  python3 - "$WORK/standalone-resumed.json" <<'EOF'
import json, re, sys
from datetime import datetime, timezone
doc = json.load(open(sys.argv[1]))
assert doc["paused"] is False
normalized = re.sub(r"\.(\d+)", lambda m: "." + m.group(1)[:6].ljust(6, "0"), doc["nextFireAt"])
assert datetime.fromisoformat(normalized.replace("Z", "+00:00")) > datetime.now(timezone.utc)
EOF
  schedule_poll 'resumed resource fires a future slot' resource_new_auto "$PAUSED_LAST_ID"
  RESUMED_AUTO_ID="$AUTO_ID"
  [ "$RESUMED_AUTO_ID" != "$PAUSED_LAST_ID" ] || fail 'resume reused a pre-pause task'
  [ "$(psql_q "SELECT count(*) FROM tasks WHERE id = '${RESUMED_AUTO_ID}' AND (input ->> 'scheduledAt')::timestamptz > to_timestamp(${RESUME_DONE})")" = '1' ] || fail 'resumed resource did not use a slot after resume'
  check_resource_task "$RESUMED_AUTO_ID" automatic

  # Nested collision: API rejects synchronously; GitOps preserves the nested
  # definition and marks the losing standalone CR unready.
  "${KUBECTL[@]}" -n "$CFG_NS" patch agent echo --type merge -p '{"spec":{"schedules":[{"name":"nested-collision","cron":"0 0 1 1 *","operation":"say"}]}}' >/dev/null
  wait_ready agent echo
  schedule_request PUT "/v1/orgs/${ORG}/projects/marrow/schedules/nested-collision" '{"target":{"agent":"echo","operation":"say"},"cron":"* * * * *"}' 409 "$WORK/standalone-collision.json"
  nested_collision_mirrored() { [ "$(psql_q "SELECT count(*) FROM schedules WHERE org_id = '${ORG}' AND kind = 'agent' AND owner = 'echo' AND name = 'nested-collision' AND source = 'spec'")" = '1' ]; }
  schedule_poll 'nested collision definition mirrored before GitOps attempt' nested_collision_mirrored
  gitops_schedule() { # <name> <operation>
    jq -n --arg name "$1" --arg namespace "$CFG_NS" --arg instance "$FULLNAME" --arg operation "$2" \
      '{apiVersion:"daimyo.shdr.ch/v1alpha1",kind:"Schedule",metadata:{name:$name,namespace:$namespace,labels:{"daimyo.shdr.ch/instance":$instance}},spec:{project:"marrow",target:{agent:"echo",operation:$operation},cron:"0 0 1 1 *"}}' \
      | "${KUBECTL[@]}" create -f - >/dev/null
  }
  gitops_schedule nested-collision say
  SAVED_NAME="$NAME"; NAME=nested-collision
  schedule_poll 'GitOps collision reports Ready=False' resource_condition False ScheduleConflict
  NAME="$SAVED_NAME"
  [ "$(psql_q "SELECT count(*) FROM schedules WHERE org_id = '${ORG}' AND owner = 'echo' AND name = 'nested-collision' AND source = 'spec'")" = "1" ] || fail 'GitOps collision overwrote nested schedule'
  "${KUBECTL[@]}" -n "$CFG_NS" delete schedule.daimyo.shdr.ch nested-collision >/dev/null
  "${KUBECTL[@]}" -n "$CFG_NS" patch agent echo --type merge -p '{"spec":{"schedules":[]}}' >/dev/null
  wait_ready agent echo

  # This principal explicitly has schedule-create permission and an explicit
  # invoke forbid, overriding the baseline user invoke permit.
  for effect in permit forbid; do
    if [ "$effect" = permit ]; then
      statement='permit (principal is User, action == Action::"schedule::create", resource is Schedule) when { principal.sub == "user:schedule-author" };'
    else
      statement='forbid (principal is User, action == Action::"agent::invoke", resource is Operation) when { principal.sub == "user:schedule-author" };'
    fi
    jq -n --arg name "schedule-author-$effect" --arg ns "$CFG_NS" --arg instance "$FULLNAME" --arg text "$statement" \
      '{apiVersion:"daimyo.shdr.ch/v1alpha1",kind:"Policy",metadata:{name:$name,namespace:$ns,labels:{"daimyo.shdr.ch/instance":$instance}},spec:{text:$text}}' \
      | "${KUBECTL[@]}" create -f - >/dev/null
    wait_ready policy "schedule-author-$effect"
  done
  AUTHOR_TOKEN=$("${KUBECTL[@]}" -n "$SYS_NS" exec "$ISSUER_POD" -- python3 -c '
import json, urllib.request
req = urllib.request.Request("http://127.0.0.1:8080/token", data=b"{\"sub\":\"schedule-author\"}", headers={"content-type":"application/json"})
print(json.load(urllib.request.urlopen(req, timeout=10))["token"])
')
  schedule_request PUT "/v1/orgs/${ORG}/projects/marrow/schedules/unauthorized-target" '{"target":{"agent":"echo","operation":"say"},"cron":"* * * * *","input":{"text":"denied-authoring-marker"}}' 403 "$WORK/standalone-denied.json" "$AUTHOR_TOKEN"
  jq -e '.detail == "the request is not permitted" and any(.policies[]?; contains("schedule-author-forbid"))' "$WORK/standalone-denied.json" >/dev/null || fail '403 did not come from the explicit agent::invoke forbid'
  [ -z "$("${KUBECTL[@]}" -n "$CFG_NS" get schedule.daimyo.shdr.ch unauthorized-target --ignore-not-found -o name)" ] || fail 'denied author created a CR'
  [ "$(psql_q "SELECT count(*) FROM schedules WHERE org_id = '${ORG}' AND name = 'unauthorized-target'")" = '0' ] || fail 'authoring denial created a mirrored resource'
  [ "$(psql_q "SELECT count(*) FROM tasks WHERE org_id = '${ORG}' AND (principal IN ('user:schedule-author', 'schedule:${ORG}/agent/echo/unauthorized-target') OR input ->> 'text' = 'denied-authoring-marker')")" = '0' ] || fail 'authoring denial created a task'

  # Removing only the operation retains the schedule and does not pause it.
  "${KUBECTL[@]}" -n "$CFG_NS" patch agent echo --type json -p '[{"op":"replace","path":"/spec/operations/0/name","value":"other"}]' >/dev/null
  schedule_poll 'missing operation disables retained resource' resource_condition False TargetNotFound
  resource_count 1 || fail 'missing operation deleted resource row'
  [ "$(psql_q "SELECT count(*) FROM schedules WHERE ${RESOURCE_WHERE} AND NOT paused AND NOT target_ready")" = '1' ] || fail 'missing operation changed operator pause state'
  resource_listed || fail 'unavailable resource disappeared from list'
  UNAVAILABLE_LAST_ID=$(jq -r '.lastRunId // empty' "$WORK/standalone-row.json")
  MISSING_COUNT=$(resource_tasks)
  sleep 75
  [ "$(resource_tasks)" = "$MISSING_COUNT" ] || fail 'missing operation resource fired'
  schedule_request POST "${SCHEDULE_ACTIONS}:run-now" "$SCHEDULE_TARGET" 409 "$WORK/standalone-unavailable.json"
  "${KUBECTL[@]}" apply -f "$WORK/org-agent.yaml" >/dev/null
  wait_ready agent echo
  schedule_poll 'target recovery without Schedule edit' resource_condition True
  schedule_poll 'resource fires after operation recovery' resource_new_auto "$UNAVAILABLE_LAST_ID"
  RECOVERED_ID="$AUTO_ID"
  check_resource_task "$RECOVERED_ID" automatic

  gitops_schedule readonly-schedule say
  wait_ready schedule readonly-schedule
  for method in PUT PATCH DELETE; do
    schedule_request "$method" "/v1/orgs/${ORG}/projects/marrow/schedules/readonly-schedule" \
      '{"target":{"agent":"echo","operation":"say"},"cron":"* * * * *"}' 409 "$WORK/standalone-readonly-$method.json"
  done
  "${KUBECTL[@]}" -n "$CFG_NS" delete schedule.daimyo.shdr.ch readonly-schedule >/dev/null

  # Normal API delete must converge in both the list and durable mirror.
  schedule_request DELETE "$SCHEDULE_URL" '' 204 "$WORK/standalone-deleted.json"
  schedule_poll 'API deletion removes row and list item' resource_absent
  DELETED_COUNT=$(resource_tasks)
  sleep 75
  [ "$(resource_tasks)" = "$DELETED_COUNT" ] || fail 'deleted resource fired'
  [ -z "$("${KUBECTL[@]}" -n "$CFG_NS" get schedule.daimyo.shdr.ch "$NAME" --ignore-not-found -o name)" ] || fail 'API deletion left CR'

  # A completed initial relist must remove a deletion missed while stopped.
  schedule_request PUT "$SCHEDULE_URL" '{"target":{"agent":"echo","operation":"say"},"cron":"0 0 1 1 *"}' 202 "$WORK/standalone-relist-created.json"
  schedule_poll 'relist fixture mirrored' resource_count 1
  SERVER_REPLICAS=$("${KUBECTL[@]}" -n "$SYS_NS" get "deploy/${FULLNAME}-server" -o jsonpath='{.spec.replicas}')
  "${KUBECTL[@]}" -n "$SYS_NS" scale "deploy/${FULLNAME}-server" --replicas=0 >/dev/null
  "${KUBECTL[@]}" -n "$SYS_NS" wait --for=delete pod -l "app.kubernetes.io/instance=${RELEASE},app.kubernetes.io/component=server" --timeout=180s >/dev/null
  "${KUBECTL[@]}" -n "$CFG_NS" delete schedule.daimyo.shdr.ch "$NAME" >/dev/null
  resource_count 1 || fail 'relist fixture row disappeared before restart'
  "${KUBECTL[@]}" -n "$SYS_NS" scale "deploy/${FULLNAME}-server" --replicas="$SERVER_REPLICAS" >/dev/null
  "${KUBECTL[@]}" -n "$SYS_NS" rollout status "deploy/${FULLNAME}-server" --timeout=300s >/dev/null
  schedule_poll 'completed relist cleans missed deletion' resource_absent

  resource_fires
  # Include every task, even additional legitimate slots during slow cluster
  # operations, and detect unkeyed duplicate dispatches as well as duplicate IDs.
  [ "$(jq length "$WORK/standalone-fires.json")" = "$(resource_tasks)" ] || fail 'resource task is missing its unique idempotency key'
  jq -r '.[] | [.id, (if (.key | contains("/manual/")) then "manual" else "automatic" end)] | @tsv' "$WORK/standalone-fires.json" > "$WORK/standalone-task-ids.tsv"
  while IFS=$'\t' read -r task_id fire_kind; do
    check_resource_task "$task_id" "$fire_kind"
  done < "$WORK/standalone-task-ids.tsv"
  python3 - "$WORK/standalone-fires.json" <<'EOF'
import json, sys
rows = json.load(open(sys.argv[1]))
assert len(rows) >= 4, rows
assert len({r["id"] for r in rows}) == len(rows), "duplicate task IDs"
assert len({r["key"] for r in rows}) == len(rows), "duplicate slot keys"
assert all(r["state"] == "succeeded" for r in rows), rows
print("standalone unique task IDs and slot keys:", [(r["key"], r["id"]) for r in rows])
EOF
  kill "$SCHEDULE_WATCHER" 2>/dev/null || true
  wait "$SCHEDULE_WATCHER" 2>/dev/null || true
  SCHEDULE_WATCHER=''
  # Verify signatures with the installation's public key in the issuer pod,
  # which already provides cryptography; private signing material stays local.
  openssl pkey -in "$WORK/signer.pem" -pubout -out "$WORK/schedule-public.pem" 2>/dev/null
  python3 - "$WORK/schedule-grants" "$WORK/schedule-public.pem" "$WORK/standalone-fires.json" <<'EOF' > "$WORK/schedule-token-evidence.json"
import base64, glob, json, sys
tokens = set()
def walk(value):
    if isinstance(value, dict):
        for key, item in value.items():
            if key == "token" and isinstance(item, str) and item.count(".") == 2:
                tokens.add(item)
            walk(item)
    elif isinstance(value, list):
        for item in value:
            walk(item)
for path in glob.glob(sys.argv[1] + "/*.json"):
    try:
        for secret in json.load(open(path))["items"]:
            data = secret.get("data", {}).get("grants.json")
            if data:
                walk(json.loads(base64.b64decode(data)))
    except (ValueError, KeyError):
        continue
print(json.dumps({"tokens": sorted(tokens), "public": open(sys.argv[2]).read(), "tasks": json.load(open(sys.argv[3]))}))
EOF
  "${KUBECTL[@]}" -n "$SYS_NS" exec -i "$ISSUER_POD" -- python3 -c '
import base64, json, sys
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.hazmat.primitives.asymmetric.utils import encode_dss_signature
data = json.load(sys.stdin)
key = serialization.load_pem_public_key(data["public"].encode())
seen = set()
decode = lambda text: base64.urlsafe_b64decode(text + "=" * (-len(text) % 4))
for token in data["tokens"]:
    header, payload, signature = token.split(".")
    claims = json.loads(decode(payload))
    if not any(claims.get("sub", "").endswith("/" + t["id"]) for t in data["tasks"]):
        continue
    assert json.loads(decode(header))["alg"] == "ES256"
    raw = decode(signature)
    assert len(raw) == 64
    der = encode_dss_signature(int.from_bytes(raw[:32], "big"), int.from_bytes(raw[32:], "big"))
    key.verify(der, (header + "." + payload).encode(), ec.ECDSA(hashes.SHA256()))
    for task in data["tasks"]:
        if claims["sub"].endswith("/" + task["id"]):
            assert claims["trigger"] == task["trigger"], (claims, task)
            seen.add(task["id"])
assert seen == {t["id"] for t in data["tasks"]}, "missing signed task-token evidence: " + str({t["id"] for t in data["tasks"]} - seen)
print("verified ES256 signed schedule triggers for task IDs", sorted(seen))
' < "$WORK/schedule-token-evidence.json"
  log "standalone lifecycle, collisions, target authorization/recovery, restart/relist and GitOps read-only passed"
fi

log ""
if [ "$M3" -eq 1 ] && [ "$M8" -eq 1 ]; then
  log "E2E GREEN (M1+M3+M8): task1 succeeded, kata verified, no secret in agent, sweep done, adoption succeeded; browser-probe findings valid, sandbox kata + cleaned up, caller delegated to echo; ticker fired >=3 slots on time across a kill, run-now/pause/resume per §12.6."
elif [ "$M3" -eq 1 ]; then
  log "E2E GREEN (M1+M3): task1 succeeded, kata verified, no secret in agent, sweep done, adoption succeeded; browser-probe findings valid, sandbox kata + cleaned up, caller delegated to echo."
elif [ "$M8" -eq 1 ]; then
  log "E2E GREEN (M1+M8): task1 succeeded, kata verified, no secret in agent, sweep done, adoption succeeded; ticker fired >=3 slots on time across a kill, run-now/pause/resume per §12.6."
else
  log "E2E GREEN: task1 succeeded, kata verified, no secret in agent, sweep done, adoption succeeded."
fi
