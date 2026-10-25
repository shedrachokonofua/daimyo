#!/usr/bin/env bash
# Tests the cluster-free helpers of scripts/e2e-aether.sh. The helpers live
# between the `# BEGIN testable` and `# END testable` markers; this test
# extracts that block, so it tests the code the gate runs:
#   - resolve_tag: a short commit SHA becomes the full one (campaign 2 S3-02);
#   - org_teardown: the Org is confirmed and deleted before its namespaces, with
#     a bounded wait, and its finalizer is removed by hand only for an Org of
#     this install whose controller is gone (S3-04), against a fake kubectl;
#   - run_sandbox_pods: only this run's sandbox is picked (G-N5).
#   - runner_image_pin: the built-in workflow runner is pinned at --tag, with the
#     main fallback (campaign 2 RD2-01);
#   - m8_check_slots: the M8 fired slots are counted from the database rows, not the
#     server's per-process metrics (campaign 2 RD2-02).
#   - resource_listed: the first page omits cursor and later pages use nextCursor.
#
#   bash scripts/tests/e2e-aether-test.sh
set -euo pipefail

here="$(cd "$(dirname "$0")" && pwd)"
script="$here/../e2e-aether.sh"
work="$(mktemp -d "${TMPDIR:-/tmp}/e2e-aether-test.XXXXXX")"
trap 'rm -rf "$work"' EXIT
sed -n '/^# BEGIN testable/,/^# END testable/p' "$script" > "$work/lib.sh"
[ -s "$work/lib.sh" ] || { echo "no testable block in $script" >&2; exit 1; }

# The globals the block reads; the wait is shortened for the fake.
export ORG_POLL_SECONDS=0 ORG_WAIT_TRIES=2
ID=abcd1234
ORG="e2eabcd"
SYS_NS="daimyo-e2e-$ID"
RELEASE="daimyo-e2e-$ID"
FULLNAME="$RELEASE"
KUBECTL=(kubectl --context ctx)
ROOT="$work/repo"
REGISTRY="registry.test/so/daimyo"
log() { printf 'log: %s\n' "$*" >&2; }
# shellcheck source=/dev/null
source "$work/lib.sh"

failures=0
pass() { printf 'ok    %s\n' "$1"; }
bad() { printf 'FAIL  %s\n' "$1" >&2; failures=$((failures + 1)); }

# --- 1. tag resolution ----------------------------------------------------------
git init -q "$ROOT"
git -C "$ROOT" -c user.email=t@example.test -c user.name=test commit -q --allow-empty -m init
full="$(git -C "$ROOT" rev-parse HEAD)"
short="${full:0:7}"
if [ "$(resolve_tag "$short")" = "$full" ]; then pass "tag: short SHA resolves to the full SHA"
else bad "tag: short SHA did not resolve to $full"; fi
if [ "$(resolve_tag "$full")" = "$full" ]; then pass "tag: full SHA unchanged"
else bad "tag: full SHA changed"; fi
if [ "$(resolve_tag main)" = main ]; then pass "tag: main unchanged"
else bad "tag: main changed"; fi
if resolve_tag deadbee >/dev/null 2>&1; then bad "tag: unknown short SHA accepted"
else pass "tag: unknown short SHA refused"; fi

# --- 2. Org teardown against a fake kubectl ----------------------------------------
mkdir -p "$work/bin"
cat > "$work/bin/kubectl" <<'FAKE'
#!/usr/bin/env bash
# Fake kubectl for org_teardown. The Org is `live`; a delete makes it
# `terminating`; it is gone at the next read once annotated, unless FAKE_STUCK=1.
# Actions go to $FAKE_DIR/log.
set -u
d="$FAKE_DIR"
[ "$1" = --context ] && shift 2
[ "$1" = -n ] && shift 2
cmd="$1"; shift
state() { cat "$d/org"; }
json() { # <org-name>
  local del=""
  [ "$(state)" = terminating ] && del=',"deletionTimestamp":"2026-10-11T22:00:00Z"'
  printf '{"metadata":{"name":"%s","labels":{"daimyo.shdr.ch/instance":"%s"},"finalizers":["daimyo.shdr.ch/org","other.example/keep"]%s}}\n' \
    "$1" "${FAKE_INSTANCE:-}" "$del"
}
case "$cmd" in
  get)
    if [ "$1" = pods ]; then
      [ "${FAKE_CONTROLLER:-running}" = running ] && echo "pod/server-0"
      exit 0
    fi
    s="$(state)"
    if [ "$s" = terminating ] && [ "${FAKE_STUCK:-0}" != 1 ] && [ -f "$d/annotated" ]; then
      echo gone > "$d/org"; s=gone
    fi
    if [ "$s" = gone ]; then echo NotFound >&2; exit 1; fi
    case "$*" in
      *"-o name"*) echo "organization/$2" ;;
      *labels*) echo "${FAKE_INSTANCE:-}" ;;
      *deletionTimestamp*) [ "$s" = terminating ] && echo "2026-10-11T22:00:00Z" ;;
      *"-o json"*) json "$2" ;;
    esac
    ;;
  annotate) echo "annotate $*" >> "$d/log"; touch "$d/annotated" ;;
  delete)
    if [ "$1" = org.daimyo.shdr.ch ]; then
      echo terminating > "$d/org"; echo "delete-org $*" >> "$d/log"
    else
      echo "delete $*" >> "$d/log"
    fi
    ;;
  patch) echo "patch $*" >> "$d/log" ;;
  *) ;;
esac
FAKE
chmod +x "$work/bin/kubectl"

# org_case <name> <org-state> <stuck 0|1> <controller running|gone> <instance>
org_case() {
  local d="$work/org-$1"
  mkdir -p "$d"
  echo "$2" > "$d/org"
  : > "$d/log"
  rm -f "$d/annotated"
  (
    export FAKE_DIR="$d" FAKE_STUCK="$3" FAKE_CONTROLLER="$4" FAKE_INSTANCE="$5"
    export PATH="$work/bin:$PATH"
    org_teardown
  ) > "$d/out" 2>&1
}

# (a) An Org the controller releases: confirmed, deleted, gone, no finalizer work.
org_case deletable live 0 running "$FULLNAME"
a="$work/org-deletable"
annotate_line="$(grep -n '^annotate ' "$a/log" | head -n 1 | cut -d: -f1 || true)"
delete_line="$(grep -n '^delete-org ' "$a/log" | head -n 1 | cut -d: -f1 || true)"
if [ -n "$annotate_line" ] && [ -n "$delete_line" ] && [ "$annotate_line" -lt "$delete_line" ] \
  && grep -q "daimyo.shdr.ch/confirm-delete=$ORG" "$a/log"; then
  pass "org: annotated with confirm-delete, then deleted"
else bad "org: confirm-delete annotation must precede the Org delete ($(cat "$a/log"))"; fi
if grep -q '^patch ' "$a/log"; then bad "org: finalizer patched though the controller released the Org"
else pass "org: no finalizer patch when the controller releases the Org"; fi
if grep -q 'Org '"$ORG"' gone' "$a/out"; then pass "org: waits until the Org is gone"
else bad "org: did not report the Org gone: $(cat "$a/out")"; fi

# (b) Stuck while its controller still runs: left alone, with a warning.
org_case stuck-live live 1 running "$FULLNAME"
b="$work/org-stuck-live"
if grep -q '^patch ' "$b/log"; then bad "org: finalizer removed while its controller runs"
else pass "org: finalizer kept while its controller runs"; fi
if grep -q 'controller is running' "$b/out"; then pass "org: warns that a running controller owns the finalizer"
else bad "org: no warning for a stuck Org with a running controller: $(cat "$b/out")"; fi

# (c) Stuck, controller gone, this install's Org: only our finalizer is removed.
org_case orphan live 1 gone "$FULLNAME"
c="$work/org-orphan"
if grep -q '^patch .*"finalizers": \["other.example/keep"\]' "$c/log"; then
  pass "org: controller gone, finalizer removed, other finalizers kept"
else bad "org: expected a finalizer patch keeping other.example/keep, got: $(cat "$c/log")"; fi

# (d) Stuck, controller gone, but another install's Org: not ours to touch.
org_case foreign live 1 gone "daimyo-e2e-zzzzzzzz"
if grep -q '^patch ' "$work/org-foreign/log"; then bad "org: finalizer removed on another install's Org"
else pass "org: another install's Org is left alone"; fi

# (e) No Org at all: nothing to delete.
org_case absent gone 0 running "$FULLNAME"
if [ -s "$work/org-absent/log" ]; then bad "org: actions taken for an absent Org: $(cat "$work/org-absent/log")"
else pass "org: absent Org needs no action"; fi

# --- 3. this run's sandbox (G-N5) ------------------------------------------------
cat > "$work/pods.json" <<'JSON'
{"items": [
  {"metadata": {"name": "sb-old", "labels": {"daimyo.shdr.ch/sandbox": "01AAA"}}},
  {"metadata": {"name": "sb-new", "labels": {"daimyo.shdr.ch/sandbox": "01BBB"}}},
  {"metadata": {"name": "not-a-sandbox", "labels": {"app": "x"}}}
]}
JSON
echo 01AAA > "$work/baseline"
got="$(run_sandbox_pods "$work/baseline" < "$work/pods.json")"
if [ "$got" = "01BBB sb-new" ]; then pass "sandbox: another run's sandbox is not picked"
else bad "sandbox: want '01BBB sb-new', got '$got'"; fi
got="$(run_sandbox_pods /dev/null < "$work/pods.json")"
if [ "$got" = "$(printf '01AAA sb-old\n01BBB sb-new')" ]; then pass "sandbox: empty baseline lists every sandbox"
else bad "sandbox: empty baseline got '$got'"; fi
# --- 4. workflow-runner image pin (campaign 2 RD2-01) -------------------------------
# The fake glab serves one registry repo (id 7, the runner). Tag FAKE_TAG has digest
# sha256:2222, `main` has sha256:1111 (no main at all when FAKE_NO_MAIN=1).
mkdir -p "$work/bin"
cat > "$work/bin/glab" <<'FAKE'
#!/usr/bin/env bash
case "$*" in
  *"repositories?per_page=100"*) echo '[{"id": 7, "name": "daimyo-harness-workflow-runner"}]' ;;
  *"repositories/7/tags/main"*)
    if [ "${FAKE_NO_MAIN:-0}" = 1 ]; then echo '{}'; else echo '{"digest": "sha256:1111"}'; fi ;;
  *"repositories/7/tags/${FAKE_TAG}"*) echo '{"digest": "sha256:2222"}' ;;
  *) echo '{}' ;;
esac
FAKE
chmod +x "$work/bin/glab"
export PATH="$work/bin:$PATH"
runner_at_tag="config.harness.images.workflow-runner=${REGISTRY}/daimyo-harness-workflow-runner@sha256:2222"
runner_at_main="config.harness.images.workflow-runner=${REGISTRY}/daimyo-harness-workflow-runner@sha256:1111"
got="$( export FAKE_TAG="$full"; runner_image_pin "$full" 2>"$work/pin.err")" || got=""
if [ "$got" = "$runner_at_tag" ]; then pass "runner: pinned to the digest of its image at --tag"
else bad "runner: want '$runner_at_tag', got '$got'"; fi
got="$( export FAKE_TAG=none; runner_image_pin deadbeef 2>"$work/pin.err")" || got=""
if [ "$got" = "$runner_at_main" ] && grep -q 'has no tag deadbeef; using its main tag' "$work/pin.err"; then
  pass "runner: a tag without the runner image falls back to main, with a warning"
else bad "runner: main fallback got '$got': $(cat "$work/pin.err")"; fi
if ( export FAKE_TAG=none FAKE_NO_MAIN=1; runner_image_pin deadbeef ) >/dev/null 2>&1; then
  bad "runner: a pin with no digest anywhere succeeded"
else pass "runner: no digest anywhere fails the pin"; fi
# --- 5. M8 fired slots from the database (campaign 2 RD2-02) ------------------------
# Three slots fired on time across a server kill. The server's counter restarts at
# zero with it, so no metrics are an input: the check reads only the fire rows and
# the schedule row.
m8="$work/m8"
mkdir -p "$m8"
prin="schedule:e2etest/agent/ticker/every-minute"
cat > "$m8/fires.log" <<FIRES
schedule/agent/ticker/every-minute/20261011T025000Z|t-1|succeeded|20261011025002|$prin|schedule|{"at": "2026-10-11T02:50:00+00:00"}
schedule/agent/ticker/every-minute/20261011T025100Z|t-2|succeeded|20261011025102|$prin|schedule|{"at": "2026-10-11T02:51:00+00:00"}
schedule/agent/ticker/every-minute/20261011T025200Z|t-3|succeeded|20261011025202|$prin|schedule|{"at": "2026-10-11T02:52:00+00:00"}
FIRES
echo "20261011T025200Z|2026-10-11 02:53:00|f|01RUN" > "$m8/row.log"
if m8_check_slots "$m8/fires.log" "$m8/row.log" 20261011T025030 "$prin" > "$m8/out" 2>&1; then
  pass "m8: three slots across a kill pass on the database rows alone"
else bad "m8: three healthy slots across a kill failed: $(cat "$m8/out")"; fi
head -n 2 "$m8/fires.log" > "$m8/two.log"
echo "20261011T025100Z|2026-10-11 02:53:00|f|01RUN" > "$m8/row2.log"
if m8_check_slots "$m8/two.log" "$m8/row2.log" 20261011T025030 "$prin" > "$m8/out" 2>&1; then
  bad "m8: two fired slots passed the three-slot check"
else pass "m8: fewer than three fired slots fail the check"; fi

# --- 6. Standalone schedule list pagination --------------------------------------
# Fake the transport, not the helper: reject an empty cursor as the API does.
WORK="$work/standalone"
mkdir -p "$WORK"
NAME=standalone-probe
list_path="/v1/orgs/${ORG}/schedules?limit=100"
next_cursor=azE6YWdlbnQfZWNobx9vdGhlcg
api_get() {
  printf '%s\n' "$1" >> "$WORK/requests"
  case "$1" in
    "$list_path")
      [ "$list_case" != error ] || return 1
      if [ "$list_case" = first ]; then
        printf '%s\n' '{"items":[{"name":"standalone-probe","source":"resource","project":"marrow","target":{"agent":"echo"}}]}'
      else
        printf '{"items":[{"name":"standalone-probe","source":"nested","project":"marrow","target":{"agent":"echo"}}],"nextCursor":"%s"}\n' "$next_cursor"
      fi ;;
    "$list_path&cursor=$next_cursor")
      if [ "$list_case" = later ]; then
        printf '%s\n' '{"items":[{"name":"standalone-probe","source":"resource","project":"marrow","target":{"agent":"echo"}}],"nextCursor":null}'
      else
        printf '%s\n' '{"items":[],"nextCursor":null}'
      fi ;;
    *) return 1 ;;
  esac
}
for list_case in first later absent error; do
  : > "$WORK/requests"
  listed=0
  if resource_listed; then listed=1; fi
  expected_listed=0
  expected_requests="$list_path"
  case "$list_case" in
    first) expected_listed=1 ;;
    later|absent)
      [ "$list_case" != later ] || expected_listed=1
      expected_requests="$(printf '%s\n%s' "$list_path" "$list_path&cursor=$next_cursor")" ;;
  esac
  if [ "$listed" = "$expected_listed" ] && [ "$(cat "$WORK/requests")" = "$expected_requests" ]; then
    pass "standalone list: $list_case result and page requests"
  else
    bad "standalone list: $list_case returned $listed; requests: $(cat "$WORK/requests")"
  fi
done


if [ "$failures" -ne 0 ]; then
  printf '%s e2e-aether helper test(s) failed\n' "$failures" >&2
  exit 1
fi
echo "e2e-aether-test: ok"
