#!/usr/bin/env bash
# Tests scripts/nats-coordinated-restart.sh against a fake kubectl (no cluster).
#
# The fake keeps every pod's state in a file and advances a tick on each
# kubectl call. A deleted pod keeps answering `exec` (so `/healthz` answers)
# through its grace period; the StatefulSet creates the replacement, with a new
# UID, only after that, and the replacement turns Ready a few ticks later. That
# is the sequence that let the old health gate pass against the terminating pod
# (campaign 2 S3-01).
#
#   bash scripts/tests/nats-coordinated-restart-test.sh
set -euo pipefail

here="$(cd "$(dirname "$0")" && pwd)"
script="$here/../nats-coordinated-restart.sh"
work="$(mktemp -d "${TMPDIR:-/tmp}/nats-restart-test.XXXXXX")"
trap 'rm -rf "$work"' EXIT
mkdir -p "$work/bin"

cat > "$work/bin/kubectl" <<'FAKE'
#!/usr/bin/env bash
# Fake kubectl. State in $FAKE_DIR/state, one line per pod:
#   name uid phase ready terminate_at replace_at ready_at generation
# phase: up | terminating | absent. Actions are appended to $FAKE_DIR/log.
set -u
dir="$FAKE_DIR"
grace=4 replace_delay=2 ready_delay=2
tick=$(( $(cat "$dir/tick") + 1 ))
echo "$tick" > "$dir/tick"

# Moves every pod along its timeline to the current tick.
advance() {
  local tmp="$dir/state.tmp" name uid phase ready tt rt rdy gen
  : > "$tmp"
  while read -r name uid phase ready tt rt rdy gen; do
    if [ "$phase" = terminating ] && [ "$tick" -ge "$tt" ]; then
      phase=absent; rt=$((tick + replace_delay))
    fi
    if [ "$phase" = absent ] && [ "$tick" -ge "$rt" ]; then
      phase=up; gen=$((gen + 1)); uid="new-$name-$gen"; ready=False
      rdy=$((tick + ready_delay))
      [ "${FAKE_NEVER_READY:-0}" = 1 ] && rdy=999999999
    fi
    if [ "$phase" = up ] && [ "$ready" = False ] && [ "$tick" -ge "$rdy" ]; then
      ready=True
    fi
    echo "$name $uid $phase $ready $tt $rt $rdy $gen" >> "$tmp"
  done < "$dir/state"
  mv "$tmp" "$dir/state"
}

# The state line of pod $1, empty when there is none.
line_of() { awk -v n="$1" '$1 == n' "$dir/state"; }

# Marks pod $1 as $2 (terminating, with terminate_at $3).
mark() {
  local tmp="$dir/state.tmp" name uid phase ready tt rt rdy gen
  : > "$tmp"
  while read -r name uid phase ready tt rt rdy gen; do
    if [ "$name" = "$1" ]; then phase="$2"; tt="$3"; fi
    echo "$name $uid $phase $ready $tt $rt $rdy $gen" >> "$tmp"
  done < "$dir/state"
  mv "$tmp" "$dir/state"
}

# Skip the `--context X -n NS` prefix the script passes.
[ "$1" = --context ] && shift 2
[ "$1" = -n ] && shift 2
cmd="$1"; shift
advance

case "$cmd" in
  patch)
    echo "patch $*" >> "$dir/log"
    ;;
  get)
    if [ "$1" = pods ]; then
      # Honor the requested jsonpath: `name uid` when it asks for UIDs, else names.
      withuid=0
      case "$*" in *metadata.uid*) withuid=1 ;; esac
      while read -r name uid phase _; do
        [ "$phase" = absent ] && continue
        if [ "$withuid" = 1 ]; then echo "$name $uid"; else echo "$name"; fi
      done < "$dir/state"
    elif [ "$1" = pod ]; then
      l="$(line_of "$2")"
      [ -n "$l" ] || { echo 'Error from server (NotFound)' >&2; exit 1; }
      read -r _ uid phase ready _ <<<"$l"
      [ "$phase" != absent ] || { echo 'Error from server (NotFound)' >&2; exit 1; }
      deleting=""
      [ "$phase" = terminating ] && deleting="2026-10-11T22:00:00Z"
      echo "$uid/$deleting/$ready"
    fi
    ;;
  delete)
    shift # `pod`
    for a in "$@"; do
      case "$a" in
        --*) ;;
        *) mark "$a" terminating $((tick + grace)); echo "delete $a" >> "$dir/log" ;;
      esac
    done
    ;;
  exec)
    pod="$1"; shift
    l="$(line_of "$pod")"
    [ -n "$l" ] || exit 1
    read -r _ uid phase _ <<<"$l"
    [ "$phase" != absent ] || exit 1
    while [ "$#" -gt 0 ] && [ "$1" != -- ]; do shift; done
    shift
    echo "exec $pod uid=$uid $*" >> "$dir/log"
    ;;
  *)
    echo "fake kubectl: unhandled '$cmd'" >&2; exit 2
    ;;
esac
FAKE
chmod +x "$work/bin/kubectl"

failures=0
pass() { printf 'ok    %s\n' "$1"; }
bad() { printf 'FAIL  %s\n' "$1" >&2; failures=$((failures + 1)); }

# A fresh fake cluster: three NATS pods, all Ready, on their first UIDs.
new_cluster() { # <name>
  local d="$work/$1"
  mkdir -p "$d"
  echo 0 > "$d/tick"
  : > "$d/log"
  printf '%s\n' "nats-0 old-nats-0 up True 0 0 0 0" \
    "nats-1 old-nats-1 up True 0 0 0 0" \
    "nats-2 old-nats-2 up True 0 0 0 0" > "$d/state"
  echo "$d"
}

# Runs the script with the given options against cluster dir $1.
restart() { # <dir> [options...]
  local d="$1"; shift
  FAKE_DIR="$d" FAKE_NEVER_READY="${FAKE_NEVER_READY:-0}" PATH="$work/bin:$PATH" NATS_RESTART_POLL_SECONDS=0 \
    bash "$script" "$@" ctx ns rel >"$d/out" 2>&1
}

# --- 1. replacements are waited for before /healthz --------------------------
d="$(new_cluster replaced)"
rc=0; restart "$d" --health-timeout 60 || rc=$?
log="$d/log"
if [ "$rc" -eq 0 ]; then pass "replaced: exits 0 once every pod is replaced and Ready"
else bad "replaced: exit $rc, want 0 ($(tail -n 3 "$d/out" | tr '\n' ' '))"; fi
if grep -q 'uid=old-' <(grep wget "$log"); then
  bad "replaced: /healthz was answered by a pod that was being deleted (old UID)"
else pass "replaced: no /healthz against an old (terminating) pod"; fi
healthz="$(grep -c wget "$log" || true)"
new_healthz="$(grep wget "$log" | grep -c 'uid=new-' || true)"
if [ "$healthz" -eq 3 ] && [ "$new_healthz" -eq 3 ]; then
  pass "replaced: /healthz checked on all three replacement pods"
else bad "replaced: $new_healthz of $healthz /healthz checks on new pods, want 3 of 3"; fi
delete_line="$(grep -n '^delete ' "$log" | tail -n 1 | cut -d: -f1)"
first_healthz="$(grep -n wget "$log" | head -n 1 | cut -d: -f1)"
restore_line="$(grep -n 'RollingUpdate' "$log" | tail -n 1 | cut -d: -f1)"
if [ -n "$delete_line" ] && [ "$delete_line" -lt "$first_healthz" ] && [ "$first_healthz" -lt "$restore_line" ]; then
  pass "replaced: delete, then /healthz, then RollingUpdate restored"
else bad "replaced: order wrong (delete $delete_line, first /healthz $first_healthz, restore $restore_line)"; fi
if grep -q 'OnDelete' "$log"; then pass "replaced: parked on OnDelete before the delete"
else bad "replaced: no OnDelete park"; fi

# --- 2. replacement never becomes Ready: fail, and restore RollingUpdate -----
d="$(new_cluster never-ready)"
rc=0; FAKE_NEVER_READY=1 restart "$d" --health-timeout 2 || rc=$?
if [ "$rc" -ne 0 ]; then pass "never-ready: exits non-zero"
else bad "never-ready: exit 0 although no replacement became Ready"; fi
if grep -q 'not replaced by a Ready pod' "$d/out"; then pass "never-ready: says why"
else bad "never-ready: message missing: $(tail -n 2 "$d/out")"; fi
if grep -q wget "$d/log"; then bad "never-ready: /healthz was checked before a Ready replacement"
else pass "never-ready: no /healthz without a Ready replacement"; fi
if grep -q 'RollingUpdate' "$d/log"; then pass "never-ready: RollingUpdate restored on failure"
else bad "never-ready: StatefulSet left parked on OnDelete"; fi

# --- 3. --wipe-jetstream wipes before the delete ----------------------------
d="$(new_cluster wipe)"
rc=0; restart "$d" --health-timeout 60 --wipe-jetstream --yes || rc=$?
if [ "$rc" -eq 0 ] && grep -q 'uid=old-nats-0 rm -rf /data/jetstream' "$d/log"; then
  wipe_line="$(grep -n 'rm -rf' "$d/log" | head -n 1 | cut -d: -f1)"
  delete_line="$(grep -n '^delete ' "$d/log" | head -n 1 | cut -d: -f1)"
  if [ "$wipe_line" -lt "$delete_line" ]; then pass "wipe: /data/jetstream wiped before the delete, exits 0"
  else bad "wipe: wipe after the delete"; fi
else bad "wipe: exit $rc or no wipe of the old pod"; fi

if [ "$failures" -ne 0 ]; then
  printf '%s nats-coordinated-restart test(s) failed\n' "$failures" >&2
  exit 1
fi
echo "nats-coordinated-restart-test: ok"
