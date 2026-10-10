#!/bin/sh
# Renders the chart's RBAC and asserts the per-org Roles of spec §18.2:
# every org gets a Role + RoleBinding in its config namespace granting only
# get/list/watch on configmaps (prompt and `configmap://` schema refs, D-11).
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

config_rules='- apiGroups: [""] resources: ["configmaps"] verbs: ["get", "list", "watch"] '

# The default orgs, each with an `org-<org>` config namespace.
rendered="$(render)"
for org in seven30 attaining personal; do
  expect "$rendered" "Role|org-$org|rel-daimyo-config|$config_rules"
  expect "$rendered" "RoleBinding|org-$org|rel-daimyo-config|"
done

# `configNamespace` overrides the default; `tasksNamespace` is unaffected.
rendered="$(render --set 'orgs[0].name=qa' --set 'orgs[0].configNamespace=cfg-qa')"
expect "$rendered" "Role|cfg-qa|rel-daimyo-config|$config_rules"
expect "$rendered" "RoleBinding|cfg-qa|rel-daimyo-config|"
if printf '%s\n' "$rendered" | grep -q '^Role|org-qa|'; then
  echo "unexpected Role in org-qa despite configNamespace" >&2
  failures=$((failures + 1))
fi

if [ "$failures" -ne 0 ]; then
  printf '%s assertion(s) failed; rendered:\n%s\n' "$failures" "$rendered" >&2
  exit 1
fi
echo "rbac-test: ok"
