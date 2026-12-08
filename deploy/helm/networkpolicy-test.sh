#!/bin/sh
# Renders the chart's tasks NetworkPolicies and asserts the conformance kit's
# ingress (§13.7, campaign 2 I-D2): every `<org>-tasks` namespace admits 8080 to
# the conformance agent pods (`daimyo.shdr.ch/conformance-agent`) from pods
# labelled `daimyo.shdr.ch/conformance-kit` in the same namespace, and from no
# namespace selector, and the engine's own policy is still rendered.
#
#   sh deploy/helm/networkpolicy-test.sh
#
# POSIX sh + awk + helm, so it runs in the `alpine/helm` CI image.
set -eu
chart="$(cd "$(dirname "$0")" && pwd)/daimyo"
failures=0
fail() {
  printf '%s\n' "$*" >&2
  failures=$((failures + 1))
}
# One line per rendered NetworkPolicy: name|namespace|flattened spec.
render() {
  helm template rel "$chart" --namespace daimyo-system --show-only templates/networkpolicy.yaml "$@" |
    awk '
      function flush() {
        if (name != "") print name "|" ns "|" spec
        name = ""; ns = ""; spec = ""; inmeta = 0; inspec = 0
      }
      /^---/ { flush(); next }
      /^metadata:/ { inmeta = 1; inspec = 0; next }
      /^spec:/ { inspec = 1; inmeta = 0; next }
      /^[^ #-]/ { inmeta = 0; inspec = 0 }
      inmeta && /^  name: / { name = $2 }
      inmeta && /^  namespace: / { ns = $2 }
      inspec && /^ / { sub(/^ +/, ""); spec = spec $0 " " }
      END { flush() }
    '
}
rendered="$(render)"
agent_selector='matchLabels: daimyo.shdr.ch/conformance-agent: "true"'
kit_selector='podSelector: matchLabels: daimyo.shdr.ch/conformance-kit: "true"'
for org in seven30 attaining personal; do
  namespace="$org-tasks"
  row="$(printf '%s\n' "$rendered" | grep -F -- "allow-conformance-kit|$namespace|" || true)"
  if [ -z "$row" ]; then
    fail "missing allow-conformance-kit NetworkPolicy in $namespace"
    continue
  fi
  case "$row" in
    *"$agent_selector"*) ;;
    *) fail "allow-conformance-kit in $namespace does not select the agent pods: $row" ;;
  esac
  case "$row" in
    *"$kit_selector"*) ;;
    *) fail "allow-conformance-kit in $namespace does not admit the kit pods: $row" ;;
  esac
  case "$row" in
    *namespaceSelector*) fail "allow-conformance-kit in $namespace admits other namespaces: $row" ;;
  esac
  case "$row" in
    *"port: 8080 protocol: TCP"*) ;;
    *) fail "allow-conformance-kit in $namespace does not open 8080: $row" ;;
  esac
  engine="$(printf '%s\n' "$rendered" | grep -F -- "allow-daimyo-engine|$namespace|" || true)"
  case "$engine" in
    *'name: daimyo-system'*) ;;
    *) fail "allow-daimyo-engine in $namespace lost its daimyo-system rule: $engine" ;;
  esac
  case "$engine" in
    *'podSelector: matchLabels:'*'app.kubernetes.io/component: server'*) ;;
    *) fail "allow-daimyo-engine in $namespace does not restrict ingress to app.kubernetes.io/component: server: $engine" ;;
  esac
done
if [ "$failures" -ne 0 ]; then
  printf '%s assertion(s) failed; rendered:\n%s\n' "$failures" "$rendered" >&2
  exit 1
fi
echo "networkpolicy-test: ok"
