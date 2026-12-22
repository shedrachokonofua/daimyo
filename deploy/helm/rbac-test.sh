#!/bin/sh
# Renders the chart's RBAC and asserts the per-org Roles of spec §18.2:
# every org gets a Role + RoleBinding in its config namespace granting only
# get/list/watch on configmaps (prompt and `configmap://` schema refs, D-11)
# and create/patch/update/delete on agents/projects/schedules/workflows/configbundles for API-managed writes,
# and a Role + RoleBinding in its tasks namespace (pods, exec, logs, grant
# Secrets and config ConfigMaps) whose secrets/configmaps rules include
# `list` for the orphan task-object reaper (30fa883).
#
#   sh deploy/helm/rbac-test.sh
#
# POSIX sh + awk + helm, so it runs in the `alpine/helm` CI image.
set -eu

chart="$(cd "$(dirname "$0")" && pwd)/daimyo"

# One line per rendered document: kind|namespace|name|flattened rules.
render() {
  helm template rel "$chart" --namespace daimyo-system --show-only templates/rbac.yaml "$@" |
    awk '
      function flush() {
        if (kind != "") print kind "|" ns "|" name "|" rules
        kind = ""; ns = ""; name = ""; rules = ""; inmeta = 0; inrules = 0
      }
      /^---/ { flush(); next }
      /^[^ #-]/ { inmeta = 0; inrules = 0 }
      /^kind: / { kind = $2 }
      /^metadata:/ { inmeta = 1; next }
      /^rules:/ { inrules = 1; next }
      inmeta && /^  name: / { name = $2 }
      inmeta && /^  namespace: / { ns = $2 }
      inrules && /^ / { sub(/^ +/, ""); rules = rules $0 " " }
      END { flush() }
    '
}

failures=0
expect() {
  rendered="$1"
  line="$2"
  if ! printf '%s\n' "$rendered" | grep -Fqx -- "$line"; then
    printf 'missing: %s\n' "$line" >&2
    failures=$((failures + 1))
  fi
}

config_rules='- apiGroups: [""] resources: ["configmaps"] verbs: ["get", "list", "watch"] - apiGroups: ["daimyo.shdr.ch"] resources: ["agents", "projects", "schedules", "workflows", "configbundles"] verbs: ["create", "patch", "update", "delete"] '
# The tasks Role's flat rules (comments share the `^ ` prefix, so they land
# in the line too): pods, exec, log, then secrets and configmaps with `list`
# for the orphan reaper, and secrets `patch` for the grants refresh (§9.4).
tasks_secrets='- apiGroups: [""] resources: ["secrets"] verbs: ["create", "get", "list", "patch", "delete"] '
tasks_configmaps='- apiGroups: [""] resources: ["configmaps"] verbs: ["create", "get", "list", "delete"] '

# The default orgs, each with an `org-<org>` config namespace and an
# `<org>-tasks` tasks namespace.
rendered="$(render)"
for org in seven30 attaining personal; do
  expect "$rendered" "Role|org-$org|rel-daimyo-config|$config_rules"
  expect "$rendered" "RoleBinding|org-$org|rel-daimyo-config|"
  tasks="$(printf '%s\n' "$rendered" | grep -F -- "Role|$org-tasks|rel-daimyo-tasks|" || true)"
  if [ -z "$tasks" ]; then
    printf 'missing tasks Role for %s\n' "$org" >&2
    failures=$((failures + 1))
  else
    case "$tasks" in
      *"$tasks_secrets"*) ;;
      *) printf 'tasks Role for %s lacks secrets list: %s\n' "$org" "$tasks" >&2; failures=$((failures + 1)) ;;
    esac
    case "$tasks" in
      *"$tasks_configmaps"*) ;;
      *) printf 'tasks Role for %s lacks configmaps list: %s\n' "$org" "$tasks" >&2; failures=$((failures + 1)) ;;
    esac
  fi
  expect "$rendered" "RoleBinding|$org-tasks|rel-daimyo-server|"
done

# `configNamespace` overrides the default; `tasksNamespace` is unaffected.
rendered="$(render --set 'orgs[0].name=qa' --set 'orgs[0].configNamespace=cfg-qa')"
expect "$rendered" "Role|cfg-qa|rel-daimyo-config|$config_rules"
expect "$rendered" "RoleBinding|cfg-qa|rel-daimyo-config|"
if printf '%s\n' "$rendered" | grep -q '^Role|org-qa|'; then
  echo "unexpected Role in org-qa despite configNamespace" >&2
  failures=$((failures + 1))
fi

# Cluster-wide Schedule access is read/watch/status only; writes stay per-org.
rendered="$(render)"
server="$(printf '%s\n' "$rendered" | grep -F -- 'ClusterRole||rel-daimyo-server|' || true)"
case "$server" in
  *'resources: ["orgs", "projects", "agents", "configbundles", "sandboxclasses", "workflows", "policies", "schedules"] verbs: ["get", "list", "watch"]'*) ;;
  *) printf 'server ClusterRole lacks read-only schedule watch: %s\n' "$server" >&2; failures=$((failures + 1)) ;;
esac
case "$server" in
  *'resources: ["orgs/status", "projects/status", "agents/status", "configbundles/status", "sandboxclasses/status", "workflows/status", "policies/status", "schedules/status"] verbs: ["get", "patch", "update"]'*) ;;
  *) printf 'server ClusterRole lacks schedule status: %s\n' "$server" >&2; failures=$((failures + 1)) ;;
esac
case "$server" in
  *'resources: ["namespaces"] verbs: ["get"]'*) ;;
  *) printf 'server ClusterRole lacks namespaces get: %s\n' "$server" >&2; failures=$((failures + 1)) ;;
esac

# Grant-derived egress is opt-in. No cluster-wide Cilium access.
if printf '%s\n' "$rendered" | grep -q 'ciliumnetworkpolicies'; then
  echo 'unexpected Cilium permission by default' >&2
  exit 1
fi
enabled="$(render --set config.controller.grantEgress=true)"
for org in seven30 attaining personal; do
  printf '%s\n' "$enabled" | grep -F "Role|$org-tasks|" | grep -Fq 'apiGroups: ["cilium.io"] resources: ["ciliumnetworkpolicies"] verbs: ["get", "create", "update", "delete"]'
done
[ "$(printf '%s\n' "$enabled" | grep -c ciliumnetworkpolicies)" = 3 ]
defaults="$(helm template rel "$chart" --namespace daimyo-system --set config.controller.grantEgress=true --show-only templates/grant-egress.yaml)"
[ "$(printf '%s\n' "$defaults" | grep -Fc 'egress: []')" = 6 ]

if [ "$failures" -ne 0 ]; then
  printf '%s assertion(s) failed; rendered:\n%s\n' "$failures" "$rendered" >&2
  exit 1
fi
echo "rbac-test: ok"
