#!/bin/sh
# Renders the chart and asserts the image pre-pull DaemonSet
# (docs/ops/upgrades.md, "Image pre-pull"):
#
#   - with the default values it lists the sidecar image, every configured
#     harness image and every prepull.images entry, using the launcher's
#     imagePullSecrets;
#   - a digest change is visible in the pod template, so the DaemonSet rolls;
#   - prepull.enabled=false renders nothing;
#   - it carries no ServiceAccount token and does not follow the server pod's
#     node placement.
#
#   sh deploy/helm/prepull-test.sh
#
# POSIX sh + awk + helm, so it runs in the `alpine/helm` CI image.
set -eu
chart="$(cd "$(dirname "$0")" && pwd)/daimyo"
failures=0
fail() {
  failures=$((failures + 1))
  printf 'FAIL: %s\n' "$1" >&2
}
render() {
  helm template rel "$chart" --namespace daimyo-system "$@"
}
docs_of_kind() {
  awk -v kind="$1" '
    /^---/ { if (hit) print doc; doc = ""; hit = 0; next }
    { doc = doc $0 "\n" }
    $1 == "kind:" && $2 == kind { hit = 1 }
    END { if (hit) print doc }
  '
}
# The pre-pull DaemonSet, or empty.
prepull() { # <helm args...>
  render "$@" | docs_of_kind DaemonSet
}

sidecar="registry.gitlab.home.shdr.ch/so/daimyo/daimyo-sidecar:0.1.0"
claude="registry.example/daimyo-harness-claude-code@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
omp="registry.example/daimyo-harness-omp@sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
runner="registry.example/daimyo-harness-workflow-runner@sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"

ds="$(prepull \
  --set-json "config.harness.images={\"claude-code\":\"$claude\",\"omp\":\"$omp\",\"workflow-runner\":\"$runner\"}" \
  --set-json 'config.launcher.imagePullSecrets=["regcred"]')"
[ -n "$ds" ] || fail "default values render no pre-pull DaemonSet"
printf '%s\n' "$ds" | grep -Fqx '  name: rel-daimyo-prepull' \
  || fail "pre-pull DaemonSet is not named <release>-daimyo-prepull"
printf '%s\n' "$ds" | grep -Fqx "          image: $sidecar" \
  || fail "pre-pull DaemonSet does not list the sidecar image"
printf '%s\n' "$ds" | grep -Fqx "          image: $claude" \
  || fail "pre-pull DaemonSet does not list the claude-code harness image"
printf '%s\n' "$ds" | grep -Fqx "          image: $omp" \
  || fail "pre-pull DaemonSet does not list the omp harness image"
printf '%s\n' "$ds" | grep -Fqx "          image: $runner" \
  || fail "pre-pull DaemonSet does not list the workflow-runner image"
printf '%s\n' "$ds" | grep -Fqx '        - name: regcred' \
  || fail "pre-pull DaemonSet does not use the launcher imagePullSecrets"
# The server pull secret must not leak onto the DaemonSet.
if printf '%s\n' "$ds" | grep -Fq 'server-pull'; then
  fail "pre-pull DaemonSet uses the server imagePullSecrets"
fi
serverish="$(prepull \
  --set-json 'imagePullSecrets=[{"name":"server-pull"}]' \
  --set-json 'config.launcher.imagePullSecrets=[]')"
if printf '%s\n' "$serverish" | grep -Fq 'server-pull'; then
  fail "pre-pull DaemonSet follows the server imagePullSecrets"
fi
# No token, and the pause binary is what each image runs.
printf '%s\n' "$ds" | grep -Fqx '      automountServiceAccountToken: false' \
  || fail "pre-pull DaemonSet automounts a ServiceAccount token"
if printf '%s\n' "$ds" | grep -Eq '^ *serviceAccountName:'; then
  fail "pre-pull DaemonSet names a ServiceAccount"
fi
printf '%s\n' "$ds" | grep -Fqx '          command: ["/pause/sleep", "0"]' \
  || fail "pre-pull initContainers do not run the copied sleep"
# The default render has no harness images, so only the sidecar is pulled.
bare="$(prepull)"
printf '%s\n' "$bare" | grep -Fqx "          image: $sidecar" \
  || fail "bare render does not pull the sidecar"
if printf '%s\n' "$bare" | grep -Fq 'harness-'; then
  fail "bare render pulls a harness image although none is configured"
fi

# The pause image's sleep is copied into the distroless sidecar, so it must be
# a static build. The glibc tag (busybox:1.37) fails there with GLIBC_2.38 not
# found; -musl and -uclibc are static.
printf '%s\n' "$bare" | grep -Eq 'image: busybox:1\.37-(musl|uclibc)$' \
  || fail "default pause image is not a static busybox (want tag -musl or -uclibc)"

# A digest change shows up in the pod template, which is what rolls the DaemonSet.
other="registry.example/daimyo-harness-omp@sha256:dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd"
bumped="$(prepull --set-json "config.harness.images={\"omp\":\"$other\"}")"
printf '%s\n' "$bumped" | grep -Fqx "          image: $other" \
  || fail "a changed harness digest does not reach the pod template"
# An explicit launcher sidecar image wins over sidecarImage.*.
override="registry.example/daimyo-sidecar@sha256:eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee"
overridden="$(prepull --set config.launcher.sidecarImage="$override")"
printf '%s\n' "$overridden" | grep -Fqx "          image: $override" \
  || fail "pre-pull ignores config.launcher.sidecarImage"
if printf '%s\n' "$overridden" | grep -Fq "$sidecar"; then
  fail "pre-pull still lists sidecarImage.* when the launcher overrides it"
fi
# A per-agent harness.image override is pulled when listed in prepull.images.
dev="registry.example/daimyo-harness-omp-dev@sha256:ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"
extra="$(prepull --set-json "prepull.images={\"omp-dev\":\"$dev\"}")"
printf '%s\n' "$extra" | grep -Fqx '        - name: image-omp-dev' \
  || fail "a prepull.images entry is not an image-<name> initContainer"
printf '%s\n' "$extra" | grep -Fqx "          image: $dev" \
  || fail "a prepull.images entry is not pulled"
# Placement is the DaemonSet's own, not the server pod's.
placed="$(prepull \
  --set-json 'nodeSelector={"pool":"server"}' \
  --set-json 'tolerations=[{"key":"server","operator":"Exists"}]' \
  --set-json 'prepull.nodeSelector={"pool":"sandbox"}' \
  --set-json 'prepull.tolerations=[{"key":"sandbox","operator":"Exists"}]')"
printf '%s\n' "$placed" | grep -Fqx '        pool: sandbox' \
  || fail "pre-pull nodeSelector does not come from prepull.nodeSelector"
if printf '%s\n' "$placed" | grep -Fq 'pool: server'; then
  fail "pre-pull follows the server nodeSelector"
fi
printf '%s\n' "$placed" | grep -Fqx '        - key: sandbox' \
  || fail "pre-pull tolerations do not come from prepull.tolerations"
if printf '%s\n' "$placed" | grep -Fq 'key: server'; then
  fail "pre-pull follows the server tolerations"
fi
# Off renders no DaemonSet at all.
[ -z "$(prepull --set prepull.enabled=false)" ] \
  || fail "prepull.enabled=false still renders the DaemonSet"

if [ "$failures" -ne 0 ]; then
  printf 'prepull-test: %s failure(s)\n' "$failures" >&2
  exit 1
fi
echo "prepull-test: ok"
