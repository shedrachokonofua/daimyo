#!/usr/bin/env bash
# Restart every pod of the chart's NATS StatefulSet at the same moment.
#
# NATS config that must be identical on all JetStream nodes (accounts, JetStream
# settings) cannot roll out one pod at a time: a rolling restart leaves old and
# new nodes in one cluster, the cluster splits, and streams created under the
# old `$G` account can no longer load once accounts exist. That is exactly how
# the 2026-10-10 accounts rollout failed (docs/ops/upgrades.md). This script
# switches the StatefulSet to OnDelete, deletes all pods together, waits until
# every replacement pod is Ready and its monitoring `/healthz` reports ok, and
# restores RollingUpdate.
#
#   scripts/nats-coordinated-restart.sh <kube-context> <namespace> <release>
#
# Order matters. The new config must not roll pod by pod, so park first:
#   1. park:    patch the StatefulSet to OnDelete (the patch this script
#               applies; `kubectl patch statefulset <release>-nats --type merge
#               -p '{"spec":{"updateStrategy":{"type":"OnDelete","rollingUpdate":null}}}'`)
#   2. upgrade: `helm upgrade` WITHOUT --wait: it returns without replacing any
#               NATS pod (campaign 2 S3-05; docs/ops/upgrades.md)
#   3. restart: this script with --wait-helm, which starts once helm reports
#               the release `deployed`
#
#   --wipe-jetstream   also delete /data/jetstream on every pod before the
#                      restart, for account-model changes whose old JetStream
#                      state cannot load (the `$G` case). Destroys every stream
#                      and consumer; asks for confirmation unless `--yes`.
#   --yes              skip the --wipe-jetstream confirmation prompt.
#   --wait-helm        wait until `helm status` reports no pending operation.
#   --health-timeout S seconds for the whole wait: every pod replaced and Ready,
#                      then `/healthz` ok on each (default 300).
#
# The StatefulSet, pod labels and JetStream mount are what the nats subchart
# renders (deploy/helm/daimyo/charts/nats-2.15.0.tgz): `<release>-nats`,
# `app.kubernetes.io/instance=<release>`, store at /data.
set -euo pipefail

usage() { sed -n '2,/^set -euo/p' "$0" | sed '$d' >&2; exit 2; }

wipe=false
yes=false
wait_helm=false
health_timeout=300
# Seconds between polls of a pod's state and of /healthz (tests shorten it).
poll_seconds="${NATS_RESTART_POLL_SECONDS:-3}"
while [ $# -gt 0 ]; do
  case "$1" in
    --wipe-jetstream) wipe=true ;;
    --yes) yes=true ;;
    --wait-helm) wait_helm=true ;;
    --health-timeout) health_timeout="${2:?--health-timeout needs seconds}"; shift ;;
    --) shift; break ;;
    -*) usage ;;
    *) break ;;
  esac
  shift
done
[ $# -eq 3 ] || usage
context="$1"
namespace="$2"
release="$3"

sts="${release}-nats"
kubectl=(kubectl --context "$context" -n "$namespace")
helm=(helm --kube-context "$context" -n "$namespace")

log() { printf 'nats-coordinated-restart: %s\n' "$*" >&2; }
die() { printf 'nats-coordinated-restart: %s\n' "$*" >&2; exit 1; }

[ "$health_timeout" -gt 0 ] 2>/dev/null || die "--health-timeout wants a positive number of seconds"

if [ "$wipe" = true ] && [ "$yes" != true ]; then
  printf 'This DELETES the JetStream state of %s/%s (every stream and consumer) before restarting. Type the release name to confirm: ' "$namespace" "$sts" >&2
  read -r answer
  [ "$answer" = "$release" ] || die "confirmation did not match '$release'; aborted"
fi

if [ "$wait_helm" = true ]; then
  log "waiting for helm release $release to finish"
  deadline=$((SECONDS + health_timeout))
  while true; do
    # `info.status` of the release (`deployed`, `failed`, `pending-upgrade`, ...).
    # The first `"status"` in the JSON is a container's readiness, not the release's.
    status="$("${helm[@]}" status "$release" -o json 2>/dev/null \
      | python3 -c 'import json, sys; print(json.load(sys.stdin)["info"]["status"])' 2>/dev/null || true)"
    case "$status" in
      deployed) break ;;
      failed) die "helm release $release is failed; fix it before restarting NATS" ;;
      pending-*|uninstalling|"") ;;
      *) die "helm release $release is '$status'; fix it before restarting NATS" ;;
    esac
    [ "$SECONDS" -lt "$deadline" ] || die "helm release $release still '$status' after ${health_timeout}s"
    sleep 5
  done
fi

log "setting $sts update strategy to OnDelete"
"${kubectl[@]}" patch statefulset "$sts" --type merge \
  -p '{"spec":{"updateStrategy":{"type":"OnDelete","rollingUpdate":null}}}' >/dev/null

# Name and UID of every NATS pod before the delete: the UID tells the old pod
# (still terminating, still answering /healthz) from its replacement.
pods=()
old_uids=()
while read -r name uid; do
  [ -n "$name" ] || continue
  pods+=("$name")
  old_uids+=("$uid")
done < <("${kubectl[@]}" get pods -l "app.kubernetes.io/instance=${release},app.kubernetes.io/name=nats" -o jsonpath='{range .items[*]}{.metadata.name} {.metadata.uid}{"\n"}{end}')
[ "${#pods[@]}" -gt 0 ] || die "no NATS pods found for release $release in $namespace"

if [ "$wipe" = true ]; then
  for pod in "${pods[@]}"; do
    log "wiping /data/jetstream on $pod"
    "${kubectl[@]}" exec "$pod" -c nats -- rm -rf /data/jetstream
  done
fi

log "deleting ${#pods[@]} NATS pods together: ${pods[*]}"
"${kubectl[@]}" delete pod --wait=false "${pods[@]}" >/dev/null

# Restoring RollingUpdate is cleanup, not success: do it even when the health
# wait fails, so a half-restarted cluster is not left parked on OnDelete.
restore() {
  log "restoring $sts update strategy to RollingUpdate"
  "${kubectl[@]}" patch statefulset "$sts" --type merge \
    -p '{"spec":{"updateStrategy":{"type":"RollingUpdate","rollingUpdate":{"partition":0}}}}' >/dev/null \
    || log "WARNING: could not restore RollingUpdate; set it back by hand"
}
trap restore EXIT

# The gate looks at the replacements only. A pod being deleted keeps answering
# /healthz for its whole grace period, and the StatefulSet creates the new pod
# (new UID) only once the old one is gone. So each pod must show a UID other
# than the recorded one, no deletionTimestamp, and Ready=True; then /healthz.
# "<uid>/<deletionTimestamp>/<Ready>" of a pod; empty when the pod does not exist.
pod_state() {
  "${kubectl[@]}" get pod "$1" \
    -o jsonpath='{.metadata.uid}/{.metadata.deletionTimestamp}/{.status.conditions[?(@.type=="Ready")].status}' \
    2>/dev/null || true
}
deadline=$((SECONDS + health_timeout))
new_uids=()
for i in "${!pods[@]}"; do
  pod="${pods[$i]}"
  log "waiting for $pod to be replaced by a Ready pod"
  while :; do
    IFS=/ read -r uid deleting ready <<<"$(pod_state "$pod")" || true
    if [ -n "$uid" ] && [ "$uid" != "${old_uids[$i]}" ] && [ -z "$deleting" ] && [ "$ready" = True ]; then
      break
    fi
    [ "$SECONDS" -lt "$deadline" ] || die "$pod was not replaced by a Ready pod within ${health_timeout}s"
    sleep "$poll_seconds"
  done
  new_uids+=("$uid")
done
for i in "${!pods[@]}"; do
  pod="${pods[$i]}"
  log "waiting for $pod /healthz"
  until "${kubectl[@]}" exec "$pod" -c nats -- wget -q -O - http://127.0.0.1:8222/healthz >/dev/null 2>&1; do
    [ "$SECONDS" -lt "$deadline" ] || die "$pod /healthz not ok within ${health_timeout}s"
    sleep "$poll_seconds"
  done
  # `exec` resolves the pod by name: the check counts only if it still is the replacement.
  IFS=/ read -r uid deleting ready <<<"$(pod_state "$pod")" || true
  [ "$uid" = "${new_uids[$i]}" ] || die "$pod was replaced during the health gate; rerun the restart"
done
log "all ${#pods[@]} new pods are Ready and report /healthz ok"
