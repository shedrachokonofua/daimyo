#!/bin/sh
# Renders the chart and asserts the molecule runner pool
# (docs/ops/molecule-runners.md):
#
#   - default values render none of the pool's resources and no `[molecule]`
#     or `molecule` harness key in daimyo.toml (customers see nothing);
#   - molecule.enabled=true renders the StatefulSet, the headless Service
#     (clusterIP None, port 8090), the runner ConfigMap, the token Secret and
#     the NetworkPolicy, and the server config gains `[molecule]` plus the
#     `molecule` key in `[harness.images]`;
#   - server pods mount the same token Secret at /var/run/daimyo/molecule;
#   - the pre-pull DaemonSet skips the `molecule` harness entry (a wasm
#     component digest, not an OCI image);
#   - molecule.maxRuns / runs.volumeSize land in the runner config and the
#     StatefulSet.
#
# The token Secret's preservation across upgrades (`lookup`) cannot be
# rendered without a cluster; like nats-auth it always generates fresh here.
#
#   sh deploy/helm/molecule-test.sh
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
# The one document of a kind whose metadata name matches, from a raw render
# on stdin (doc boundaries are the `---` lines, so do not pre-filter).
doc_of() {
  awk -v kind="$1" -v name="$2" '
    function flush() {
      if (index(doc, "\nkind: " kind "\n") && index(doc, "\n  name: " name "\n"))
        printf "%s", substr(doc, 2)
      doc = "\n"
    }
    /^---/ { flush(); next }
    { doc = doc $0 "\n" }
    END { flush() }
  '
}
# The de-indented contents of a `<key>: |` block scalar in one document.
toml_of() {
  awk -v key="$1" '
    $0 ~ "^  " key ": \\|" { hit = 1; next }
    hit { sub(/^    /, ""); print }
  '
}

digest="molecule-agent@sha256:0000000000000000000000000000000000000000000000000000000000000000"
claude="registry.example/daimyo-harness-claude-code@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"

# --- default values: nothing molecule renders ---------------------------------
def="$(render)"
printf '%s\n' "$def" | grep -Fq 'rel-daimyo-molecule' \
  && fail "default values render molecule resources"
cfg_def="$(printf '%s\n' "$def" | docs_of_kind ConfigMap)"
printf '%s\n' "$cfg_def" | grep -Fq '[molecule]' \
  && fail "default values render a [molecule] section"
printf '%s\n' "$cfg_def" | grep -Fq 'harness.images' \
  && fail "default values render [harness.images] without images configured"

# --- molecule.enabled=true ----------------------------------------------------
on="$(render --set molecule.enabled=true --set "molecule.agentComponent=$digest")"
printf '%s\n' "$on" | grep -Fq 'rel-daimyo-molecule' \
  || fail "molecule.enabled=true renders no molecule resources"

sts="$(printf '%s\n' "$on" | doc_of StatefulSet rel-daimyo-molecule)"
[ -n "$sts" ] || fail "no StatefulSet named rel-daimyo-molecule"
printf '%s\n' "$sts" | grep -Fqx '  serviceName: rel-daimyo-molecule' \
  || fail "molecule StatefulSet does not use the headless Service"
printf '%s\n' "$sts" | grep -Fqx '  replicas: 2' \
  || fail "molecule StatefulSet does not default to 2 replicas"
printf '%s\n' "$sts" | grep -Fqx '          image: registry.gitlab.home.shdr.ch/so/daimyo/daimyo-molecule:0.1.0' \
  || fail "molecule StatefulSet does not default to the chart appVersion image"
printf '%s\n' "$sts" | grep -Fqx '            - /etc/daimyo-molecule/config.toml' \
  || fail "molecule container does not take --config /etc/daimyo-molecule/config.toml"
[ "$(printf '%s\n' "$sts" | grep -c 'path: /healthz')" = "2" ] \
  || fail "molecule container lacks /healthz startup or liveness probe"
[ "$(printf '%s\n' "$sts" | grep -c 'path: /readyz')" = "1" ] \
  || fail "molecule container lacks /readyz readiness probe"
printf '%s\n' "$sts" | grep -Fqx '          startupProbe:' \
  || fail "molecule container lacks startupProbe for cold Wasmtime precompilation"
printf '%s\n' "$sts" | grep -Fqx '            failureThreshold: 48' \
  || fail "molecule startupProbe failureThreshold is not 48 (240s budget)"
printf '%s\n' "$sts" | grep -Fqx '      terminationGracePeriodSeconds: 180' \
  || fail "molecule StatefulSet lacks terminationGracePeriodSeconds: 180"
printf '%s\n' "$sts" | grep -Fqx '                seconds: 5' \
  || fail "molecule container lacks native preStop 5s sleep"
printf '%s\n' "$sts" | grep -Fqx '        podAntiAffinity:' \
  || fail "molecule StatefulSet lacks podAntiAffinity"
printf '%s\n' "$sts" | grep -Fqx '            - name: metrics' \
  || fail "molecule container lacks metrics port"
printf '%s\n' "$sts" | grep -Fqx '              containerPort: 9090' \
  || fail "molecule container metrics port does not default to 9090"
printf '%s\n' "$sts" | grep -Fqx '            sizeLimit: 20Gi' \
  || fail "runs emptyDir does not default to sizeLimit 20Gi"
printf '%s\n' "$sts" | grep -Fqx '              mountPath: /var/lib/daimyo-molecule/runs' \
  || fail "runs emptyDir is not mounted at /var/lib/daimyo-molecule/runs"
printf '%s\n' "$sts" | grep -Fqx '              mountPath: /tmp' \
  || fail "molecule container has no writable /tmp (readOnlyRootFilesystem)"
printf '%s\n' "$sts" | grep -Fqx '            sizeLimit: 1Gi' \
  || fail "tmp emptyDir does not default to sizeLimit 1Gi"
printf '%s\n' "$sts" | grep -Fqx '              mountPath: /var/run/daimyo/molecule' \
  || fail "token Secret is not mounted at /var/run/daimyo/molecule"
printf '%s\n' "$sts" | grep -Fqx '            secretName: rel-daimyo-molecule-token' \
  || fail "runner pod does not mount the molecule-token Secret"
# PodSecurity restricted, container level (operations-test.sh's profile).
for line in '            allowPrivilegeEscalation: false' \
            '            readOnlyRootFilesystem: true' \
            '            runAsNonRoot: true' \
            '            runAsUser: 65532'; do
  printf '%s\n' "$sts" | grep -Fqx "$line" \
    || fail "molecule container securityContext lacks: $line"
done

svc="$(printf '%s\n' "$on" | doc_of Service rel-daimyo-molecule)"
[ -n "$svc" ] || fail "no Service named rel-daimyo-molecule"
printf '%s\n' "$svc" | grep -Fqx '  clusterIP: None' \
  || fail "molecule Service is not headless (clusterIP None)"
printf '%s\n' "$svc" | grep -Fqx '  publishNotReadyAddresses: false' \
  || fail "molecule Service does not set publishNotReadyAddresses: false"
printf '%s\n' "$svc" | grep -Fqx '      port: 8090' \
  || fail "molecule Service does not serve port 8090"

secret="$(printf '%s\n' "$on" | doc_of Secret rel-daimyo-molecule-token)"
[ -n "$secret" ] || fail "no Secret named rel-daimyo-molecule-token"
# randAlphaNum 48 base64-encodes to 64 chars.
printf '%s\n' "$secret" | grep -Eqx '  token: [A-Za-z0-9+/=]{64}' \
  || fail "token Secret has no 48-char token key"

run_toml="$(printf '%s\n' "$on" | doc_of ConfigMap rel-daimyo-molecule-config | toml_of config.toml)"
printf '%s\n' "$run_toml" | grep -Fqx 'listen = "0.0.0.0:8090"' \
  || fail "runner config does not listen on 0.0.0.0:8090"
printf '%s\n' "$run_toml" | grep -Fqx 'metricsAddr = "0.0.0.0:9090"' \
  || fail "runner config does not default metricsAddr to 0.0.0.0:9090"
printf '%s\n' "$run_toml" | grep -Fqx 'drainTimeoutSecs = 150' \
  || fail "runner config does not default drainTimeoutSecs to 150"
printf '%s\n' "$run_toml" | grep -Fqx 'tokenFile = "/var/run/daimyo/molecule/token"' \
  || fail "runner config lacks the tokenFile path"
printf '%s\n' "$run_toml" | grep -Fqx 'components = "/opt/molecule/components"' \
  || fail "runner config lacks the components dir"
printf '%s\n' "$run_toml" | grep -Fqx 'runs = "/var/lib/daimyo-molecule/runs"' \
  || fail "runner config lacks the runs dir"
printf '%s\n' "$run_toml" | grep -Fqx 'maxRuns = 32' \
  || fail "runner config does not default maxRuns to 32"

# --- server config --------------------------------------------------------------
srv_toml="$(printf '%s\n' "$on" | doc_of ConfigMap rel-daimyo-config | toml_of daimyo.toml)"
printf '%s\n' "$srv_toml" | grep -Fqx '[molecule]' \
  || fail "daimyo.toml lacks [molecule] when enabled"
printf '%s\n' "$srv_toml" | grep -Fqx 'runners = "rel-daimyo-molecule.daimyo-system.svc.cluster.local"' \
  || fail "[molecule] runners is not the headless Service FQDN"
printf '%s\n' "$srv_toml" | grep -Fqx 'port = 8090' \
  || fail "[molecule] lacks port = 8090"
printf '%s\n' "$srv_toml" | grep -Fqx 'tokenFile = "/var/run/daimyo/molecule/token"' \
  || fail "[molecule] lacks the tokenFile path"
printf '%s\n' "$srv_toml" | grep -Fqx "\"molecule\" = \"$digest\"" \
  || fail "[harness.images] lacks the molecule agentComponent pin"
# One [harness.images] table even alongside other images, no duplicate molecule key.
both="$(render --set molecule.enabled=true --set "molecule.agentComponent=$digest" \
  --set-json "config.harness.images={\"claude-code\":\"$claude\"}" \
  | doc_of ConfigMap rel-daimyo-config | toml_of daimyo.toml)"
[ "$(printf '%s\n' "$both" | grep -c '^\[harness.images\]$')" = "1" ] \
  || fail "daimyo.toml does not render exactly one [harness.images] table"
printf '%s\n' "$both" | grep -Fqx "\"claude-code\" = \"$claude\"" \
  || fail "[harness.images] lost the claude-code entry"
[ "$(printf '%s\n' "$both" | grep -c '"molecule" = ')" = "1" ] \
  || fail "[harness.images] does not hold exactly one molecule entry"

# --- server pods mount the token ------------------------------------------------
dep="$(printf '%s\n' "$on" | doc_of Deployment rel-daimyo-server)"
printf '%s\n' "$dep" | grep -Fqx '              mountPath: /var/run/daimyo/molecule' \
  || fail "server pods do not mount the molecule token"
printf '%s\n' "$dep" | grep -Fqx '            secretName: rel-daimyo-molecule-token' \
  || fail "server pods do not mount the molecule-token Secret"

# --- NetworkPolicy ---------------------------------------------------------------
np="$(printf '%s\n' "$on" | doc_of NetworkPolicy rel-daimyo-molecule)"
[ -n "$np" ] || fail "no NetworkPolicy named rel-daimyo-molecule"
printf '%s\n' "$np" | grep -Fq 'app.kubernetes.io/component: molecule' \
  || fail "molecule NetworkPolicy does not select the runner pods"
printf '%s\n' "$np" | grep -Fq 'app.kubernetes.io/component: server' \
  || fail "molecule NetworkPolicy does not admit the server pods"
printf '%s\n' "$np" | grep -Fqx '        - port: 8090' \
  || fail "molecule NetworkPolicy does not admit port 8090"
printf '%s\n' "$np" | grep -Fq 'Egress' \
  && fail "molecule NetworkPolicy restricts egress (runners call LiteLLM, GitLab, MCP, API, S3)"

# --- pre-pull skips the molecule entry -------------------------------------------
ds="$(render --set-json "config.harness.images={\"molecule\":\"$digest\",\"claude-code\":\"$claude\"}" \
  | docs_of_kind DaemonSet)"
printf '%s\n' "$ds" | grep -Fq "$digest" \
  && fail "pre-pull DaemonSet tries to pull the molecule component digest"
printf '%s\n' "$ds" | grep -Fqx "          image: $claude" \
  || fail "pre-pull DaemonSet lost the claude-code harness image"

# --- sizing values land -----------------------------------------------------------
sized="$(render --set molecule.enabled=true --set molecule.replicas=4 \
  --set molecule.maxRuns=64 --set molecule.runs.volumeSize=50Gi \
  --set-string 'molecule.nodeSelector.kubernetes\.io/arch=amd64' \
  --set molecule.runtimeClassName=kata \
  --set-json 'molecule.mounts=[{"org":"personal","claim":"shared-ro","path":"/mnt/pvc/personal/shared-ro","readOnly":true}]' \
  --set-json 'molecule.extraVolumes=[{"name":"shared-ro","persistentVolumeClaim":{"claimName":"shared-ro","readOnly":true}}]' \
  --set-json 'molecule.extraVolumeMounts=[{"name":"shared-ro","mountPath":"/mnt/pvc/personal/shared-ro","readOnly":true}]')"
printf '%s\n' "$sized" | doc_of StatefulSet rel-daimyo-molecule | grep -Fqx '  replicas: 4' \
  || fail "molecule.replicas is ignored"
printf '%s\n' "$sized" | doc_of ConfigMap rel-daimyo-molecule-config | grep -Fqx '    maxRuns = 64' \
  || fail "molecule.maxRuns does not reach the runner config"
printf '%s\n' "$sized" | doc_of ConfigMap rel-daimyo-molecule-config | grep -Fqx '    [[mounts]]' \
  || fail "molecule.mounts does not render [[mounts]] in runner config"
printf '%s\n' "$sized" | doc_of ConfigMap rel-daimyo-molecule-config | grep -Fqx '    claim = "shared-ro"' \
  || fail "molecule.mounts claim does not reach runner config"
printf '%s\n' "$sized" | doc_of StatefulSet rel-daimyo-molecule | grep -Fqx '            - mountPath: /mnt/pvc/personal/shared-ro' \
  || fail "molecule.extraVolumeMounts does not reach the runner container"
printf '%s\n' "$sized" | doc_of StatefulSet rel-daimyo-molecule | grep -Fqx '            claimName: shared-ro' \
  || fail "molecule.extraVolumes does not reach the runner pod"
printf '%s\n' "$sized" | doc_of StatefulSet rel-daimyo-molecule | grep -Fqx '            sizeLimit: 50Gi' \
  || fail "molecule.runs.volumeSize does not reach the runs emptyDir"
printf '%s\n' "$sized" | doc_of StatefulSet rel-daimyo-molecule | grep -Fqx '        kubernetes.io/arch: amd64' \
  || fail "molecule.nodeSelector does not reach the runner pods"
render --set molecule.enabled=true | doc_of StatefulSet rel-daimyo-molecule | grep -Fq 'nodeSelector:' \
  && fail "an empty molecule.nodeSelector still renders a nodeSelector"
printf '%s\n' "$sized" | doc_of StatefulSet rel-daimyo-molecule | grep -Fqx '      runtimeClassName: kata' \
  || fail "molecule.runtimeClassName does not reach the runner pods"
render --set molecule.enabled=true | doc_of StatefulSet rel-daimyo-molecule | grep -Fq 'runtimeClassName:' \
  && fail "an empty molecule.runtimeClassName still renders a runtimeClassName"

# --- persistent runs PVC and [cache] config --------------------------------------
printf '%s\n' "$sts" | grep -Fq 'volumeClaimTemplates:' \
  && fail "default molecule.runs.persistence.enabled=false still renders volumeClaimTemplates"
printf '%s\n' "$sts" | grep -Fq 'fsGroup:' \
  && fail "default molecule.runs.persistence.enabled=false still renders fsGroup"
printf '%s\n' "$sts" | grep -Fq 'fsGroupChangePolicy:' \
  && fail "default molecule.runs.persistence.enabled=false still renders fsGroupChangePolicy"
printf '%s\n' "$run_toml" | grep -Fq '[cache]' \
  && fail "empty molecule.cache still renders [cache]"

persisted="$(render --set molecule.enabled=true \
  --set molecule.runs.persistence.enabled=true \
  --set molecule.runs.persistence.storageClass=ceph-rbd \
  --set molecule.runs.persistence.size=25Gi \
  --set molecule.cache.enabled=true \
  --set molecule.cache.maxBytes=4294967296 \
  --set molecule.cache.memoryMaxBytes=536870912)"
p_sts="$(printf '%s\n' "$persisted" | doc_of StatefulSet rel-daimyo-molecule)"
# Only the runs volume moves to the claim; the /tmp emptyDir stays.
printf '%s\n' "$p_sts" | grep -Fqx '        - name: runs' \
  && fail "molecule.runs.persistence.enabled=true still renders emptyDir"
printf '%s\n' "$p_sts" | grep -Fqx '        - name: tmp' \
  || fail "molecule.runs.persistence.enabled=true drops the /tmp emptyDir"
printf '%s\n' "$p_sts" | grep -Fqx '        fsGroup: 65532' \
  || fail "molecule.runs.persistence.enabled=true lacks pod securityContext.fsGroup: 65532"
printf '%s\n' "$p_sts" | grep -Fqx '        fsGroupChangePolicy: OnRootMismatch' \
  || fail "molecule.runs.persistence.enabled=true lacks pod securityContext.fsGroupChangePolicy: OnRootMismatch"
printf '%s\n' "$p_sts" | grep -Fqx '  volumeClaimTemplates:' \
  || fail "molecule.runs.persistence.enabled=true lacks volumeClaimTemplates"
printf '%s\n' "$p_sts" | grep -Fqx '        name: runs' \
  || fail "volumeClaimTemplates lacks metadata.name: runs"
printf '%s\n' "$p_sts" | grep -Fqx '        storageClassName: "ceph-rbd"' \
  || fail "volumeClaimTemplates lacks storageClassName"
printf '%s\n' "$p_sts" | grep -Fqx '            storage: 25Gi' \
  || fail "volumeClaimTemplates lacks requested storage size"
printf '%s\n' "$p_sts" | grep -Fqx '              mountPath: /var/lib/daimyo-molecule/runs' \
  || fail "persisted runs volumeClaimTemplate is not mounted at /var/lib/daimyo-molecule/runs"

p_toml="$(printf '%s\n' "$persisted" | doc_of ConfigMap rel-daimyo-molecule-config | toml_of config.toml)"
printf '%s\n' "$p_toml" | grep -Fqx '[cache]' \
  || fail "molecule.cache does not render [cache] in config.toml"
printf '%s\n' "$p_toml" | grep -Fqx 'enabled = true' \
  || fail "molecule.cache.enabled does not reach config.toml"
printf '%s\n' "$p_toml" | grep -Fqx 'maxBytes = 4294967296' \
  || fail "molecule.cache.maxBytes did not render as exact integer 4294967296"
printf '%s\n' "$p_toml" | grep -Fqx 'memoryMaxBytes = 536870912' \
  || fail "molecule.cache.memoryMaxBytes did not render as exact integer 536870912"

cache_off="$(render --set molecule.enabled=true --set molecule.cache.enabled=false \
  | doc_of ConfigMap rel-daimyo-molecule-config | toml_of config.toml)"
printf '%s\n' "$cache_off" | grep -Fqx '[cache]' \
  || fail "molecule.cache.enabled=false omits [cache]"
printf '%s\n' "$cache_off" | grep -Fqx 'enabled = false' \
  || fail "molecule.cache.enabled=false does not render enabled = false"

# --- PDB, OTel endpoint injection, and single-replica PDB omission ---------------
pdb="$(printf '%s\n' "$on" | doc_of PodDisruptionBudget rel-daimyo-molecule)"
[ -n "$pdb" ] || fail "molecule.enabled=true with replicas=2 lacks PodDisruptionBudget"
printf '%s\n' "$pdb" | grep -Fqx '  minAvailable: 1' \
  || fail "molecule PodDisruptionBudget does not default minAvailable to 1"
single_pdb="$(render --set molecule.enabled=true --set molecule.replicas=1 \
  | doc_of PodDisruptionBudget rel-daimyo-molecule)"
[ -z "$single_pdb" ] \
  || fail "molecule.replicas=1 should not render a PodDisruptionBudget"

otel_sts="$(render --set molecule.enabled=true \
  --set config.otel.endpoint=http://otel-collector.observability.svc:4318/v1/traces \
  | doc_of StatefulSet rel-daimyo-molecule)"
printf '%s\n' "$otel_sts" | grep -Fqx '            - name: OTEL_EXPORTER_OTLP_TRACES_ENDPOINT' \
  || fail "molecule StatefulSet lacks OTEL_EXPORTER_OTLP_TRACES_ENDPOINT when config.otel.endpoint is set"
printf '%s\n' "$otel_sts" | grep -Fqx '              value: "http://otel-collector.observability.svc:4318/v1/traces"' \
  || fail "molecule StatefulSet OTEL_EXPORTER_OTLP_TRACES_ENDPOINT value mismatch"
printf '%s\n' "$sts" | grep -Fq 'OTEL_EXPORTER_OTLP_TRACES_ENDPOINT' \
  && fail "molecule StatefulSet renders OTEL_EXPORTER_OTLP_TRACES_ENDPOINT when config.otel.endpoint is null"

# --- enabled without a pin: pool runs, revisions report HarnessImageMissing -------
nopin="$(render --set molecule.enabled=true | doc_of ConfigMap rel-daimyo-config | toml_of daimyo.toml)"
printf '%s\n' "$nopin" | grep -Fq '"molecule" = ' \
  && fail "no agentComponent still renders a molecule harness key"
printf '%s\n' "$nopin" | grep -Fqx '[molecule]' \
  || fail "no agentComponent drops the [molecule] section"

if [ "$failures" -ne 0 ]; then
  printf 'molecule-test: %d failure(s)\n' "$failures" >&2
  exit 1
fi
echo "molecule-test: ok"
