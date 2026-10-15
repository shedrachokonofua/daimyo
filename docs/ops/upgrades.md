# Upgrades

How a Daimyo release moves forward on a cluster. The chart is
`deploy/helm/daimyo`; migrations live in `crates/daimyo-store/migrations` and
are applied by `daimyo-server serve --migrate`. Commands below are for Helm 4
(`helm` 4.x); Helm 3 spells `--rollback-on-failure` as `--atomic`.

## Images

CI pushes every deployable image tagged with the full commit SHA
(`<registry>/<name>:<sha>`), and tags images a pipeline did not rebuild with
that same SHA (`tag-unchanged` in `.gitlab-ci.yml`), so one SHA names a
consistent set. Deploy by digest, not by tag. Resolve each digest from the
GitLab registry API, the way `scripts/e2e-aether.sh` does:

```sh
repo_id=$(GITLAB_HOST=gitlab.home.shdr.ch glab api \
  "projects/so%2Fdaimyo/registry/repositories?per_page=100" \
  | python3 -c 'import json,sys; print(next(r["id"] for r in json.load(sys.stdin) if r["name"] == "daimyo-server"))')
GITLAB_HOST=gitlab.home.shdr.ch glab api \
  "projects/so%2Fdaimyo/registry/repositories/${repo_id}/tags/<sha>" \
  | python3 -c 'import json,sys; print(json.load(sys.stdin)["digest"])'
```

`skopeo inspect --format '{{.Digest}}' docker://<registry>/<name>:<sha>` gives the
same answer where skopeo is installed. Set the chart values to
`repository@sha256:…` (`image.tag`, `sidecarImage.tag`, and
`config.harness.images.*`, which the chart already renders as digests). A tag
can move; a digest cannot. Not every SHA has every image tagged: deploy a SHA
that CI tagged for all the images you need.

## Agent pod priority

Task, session and script-runner pods take `priorityClassName` from
`config.launcher.priorityClass` (empty by default, which omits the field).
Without it they get the cluster default and higher-priority batch work can
preempt them. On aether set `config.launcher.priorityClass` to `aether-app`.
The class must already exist; creating a pod with the name needs no extra
RBAC.

## Image pre-pull

The first agent pod on a node otherwise pays the whole image pull during a
user-facing cold start (the 444 MB omp harness took 29.6 s). With
`prepull.enabled` (the default) the chart runs a DaemonSet,
`<release>-daimyo-prepull`, that pulls the sidecar image and every image in
`config.harness.images` onto each node, then idles. One initContainer per
image runs a static `sleep` copied out of `prepull.pause` (`busybox:1.37-musl`)
into an emptyDir, because the sidecar image is distroless — no shell, and its
entrypoint serves the proxy — and a harness image has no binary the chart can
rely on. The binary must be static: the glibc `busybox:1.37` is dynamically
linked and fails in the sidecar (`GLIBC_2.38 not found`); a `-musl` or
`-uclibc` tag is. A pause container holds the pod so the layers stay cached.

It pulls exactly the references the task pods use: `config.launcher.sidecarImage`
when set, otherwise `sidecarImage.*`, plus each `config.harness.images` entry.
Pull credentials come from `config.launcher.imagePullSecrets` (the task pods'
secrets, a list of Secret names), not from the server's `imagePullSecrets`.
Those Secrets must exist in the release namespace and be readable by the
kubelet on the nodes the DaemonSet lands on; the chart does not create them.
Task pods set no node selector and no tolerations, so the DaemonSet does
neither unless `prepull.nodeSelector` / `prepull.tolerations` narrow it to the
nodes agents actually run on.

A deploy that pins a new digest changes the pod template, and the DaemonSet
rolls and pulls the new images. `prepull.enabled: false` renders nothing.

## CRDs

The CRDs in `deploy/helm/daimyo/crds/` are installed by Helm on the first
`helm install` unless that is run with `--skip-crds`. Clusters that manage the
daimyo CRDs separately (aether, prod) must pass `--skip-crds`: otherwise the
install fails with a field-ownership conflict against the existing CRDs
(`conflict with "kubectl-client-side-apply"`).

Helm never upgrades `crds/`. When a release changes a CRD, apply it before the
upgrade, server-side, so field ownership stays with the apiserver:

```sh
kubectl apply --server-side --force-conflicts=false \
  -f deploy/helm/daimyo/crds/
```

CRDs only grow in `v1alpha1` (spec §18.4); a release never renames or removes a
field the previous version still serves.

## Fresh install

```sh
helm install daimyo deploy/helm/daimyo -n daimyo-system -f <env values> \
  --skip-crds --timeout 15m
```

Before it, the Secrets the chart reads must exist (see `values.yaml`,
`secrets.*` and `secretFiles.*`): the owner password (`secrets.postgres`
without CNPG), the S3 credentials (`AWS_ACCESS_KEY_ID`,
`AWS_SECRET_ACCESS_KEY`), the LiteLLM admin key, and the OpenBao token when
`openbao.auth` is `token`.

With `cnpg.enabled`, the chart creates the `daimyo_api` and `daimyo_engine`
role Secrets (`secrets.postgresApi` / `postgresEngine`, basic-auth, generated
password). It does not create the superuser Secret (`secrets.postgres`), and a
fresh cluster came up healthy without it. A cluster that enforces a storage
class (aether's Kyverno policy does) must set `cnpg.storageClass`; the default
`null` is rejected there.

On install there is no pre-upgrade hook, because there is no database for it
to run against yet. The **server Deployment** migrates instead: with
`migrate.enabled` its pods run `serve --migrate` after an init container that
waits up to 5 minutes for the database to accept connections. On a fresh CNPG
install the `<cluster>-rw` Service exists only once the Cluster has bootstrapped
(a minute or two), so the wait covers that gap. sqlx takes a Postgres advisory
lock for the migration run, so replicas that start together apply the
migrations one at a time. A failed migration crash-loops the server pods;
`kubectl logs deploy/<release>-daimyo-server` shows the error.

## The upgrade

```sh
helm upgrade daimyo deploy/helm/daimyo -n daimyo-system -f <env values> \
  --rollback-on-failure --timeout 10m
```

`--rollback-on-failure` rolls the release back if anything in it fails. On
upgrades the chart's migrate hook runs first:

- it is a `pre-upgrade` Job (`<fullname>-migrate`; `daimyo-migrate` in prod)
  using the new server image, the rendered `daimyo.toml` and the database
  Secrets, invoked as `serve --roles none --migrate`;
- with every role off the process applies pending migrations and exits, so the
  Job mounts no NATS credentials, no OpenBao token and no ServiceAccount
  token;
- `wait-for-db` probes the database for up to 5 minutes first;
- it makes one attempt (`backoffLimit: 0`): a failed migration is not retried
  blindly, because a retry repeats the same failure and hides the first error;
- on success it is deleted (`hook-succeeded`). On failure the upgrade fails
  before any server pod is touched, and `--rollback-on-failure` restores the
  previous release onto the old pods.

When the hook fails, read its log. Helm's message ends with
`Job Failed` and does not carry the SQL error:

```sh
kubectl -n daimyo-system logs job/daimyo-migrate --all-containers
```

The failed Job and its pod stay until `migrate.ttlSecondsAfterFinished` (one
day by default) or the next upgrade, so there is time to read them. Fix the
cause and upgrade again; the hook applies only the migrations not yet recorded.

Once the hook succeeds the server pods roll. Then smoke-check the release:

1. **Ready.** `kubectl rollout status deploy/<release>-daimyo-server` and
   `GET /readyz` on the API Service return success (`/readyz` checks only
   Postgres).
2. **JWKS per org.** `GET /orgs/<org>/jwks.json` returns a key set for every
   org the release serves.
3. **An echo task.** `POST /v1/orgs/<org>/projects/<project>/agents/echo/operations/say/tasks`
   with a small input completes and its result comes back.
4. **MCP.** `POST /mcp` with `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{…}}`
   answers the initialize handshake.

## NATS changes that cannot roll

Account configuration and JetStream settings must be identical on every node
of the cluster at once. The 2026-10-10 rollout showed why: switching the nodes
one at a time put old and new config in the same cluster, the cluster split,
and the streams created under the old `$G` account could not be loaded once
accounts existed. The recovery was to restart all three nodes together after
wiping the old JetStream state.

For such a change the StatefulSet must be parked **before** the pod template
changes, or the new config rolls pod by pod. In this order:

```sh
# 1. Park: OnDelete, so the upgrade does not roll the pods.
kubectl --context <context> -n daimyo-system patch statefulset daimyo-nats \
  --type merge \
  -p '{"spec":{"updateStrategy":{"type":"OnDelete","rollingUpdate":null}}}'

# 2. Upgrade without --wait. Observed (campaign 2 S3-05): with the StatefulSet
#    parked, `helm upgrade --wait` returned `deployed` about 7 s after it started,
#    and no NATS pod was replaced. Helm's wait does not hold the parked rollout.
#    Check `helm status daimyo -n daimyo-system` reports `deployed` before step 3.
helm upgrade daimyo deploy/helm/daimyo -n daimyo-system -f <env values>

# 3. Restart as a unit. --wait-helm blocks until helm reports the release
#    deployed, then deletes every NATS pod at once.
scripts/nats-coordinated-restart.sh --wait-helm <context> daimyo-system daimyo
```

Step 3 deletes every NATS pod together, waits until each pod has been replaced by
a Ready pod and its monitoring `/healthz` reports ok, and restores `RollingUpdate`
(partition 0). The script
also sets OnDelete itself, so running it without step 1 still parks the
StatefulSet, but only after an unparked rollout may already have replaced some
pods.

Helm's `deployed` after step 2 means the chart is applied, not that NATS runs the
new config: the pods keep the old config until step 3 deletes them. The script's
gate checks each replacement pod (new UID, Ready, then `/healthz`), so a successful
step 3 is the signal to look for.

When the new account model cannot load the JetStream state written by the old
one — the `$G` case — wipe that state as part of the restart:

```sh
scripts/nats-coordinated-restart.sh --wipe-jetstream <context> daimyo-system daimyo
```

This deletes `/data/jetstream` on every pod before the restart, which destroys
every stream and consumer. The server recreates its streams on startup; events
that were still in the streams are gone. The script asks for the release name
as confirmation unless `--yes` is passed. Do not use it for an ordinary
upgrade: JetStream state survives a plain coordinated restart.

## Rollback

Migrations are forward-only (`sqlx migrate` has no down migrations), and an old
server cannot serve a schema it does not know. `0013_idempotency_scope` is the
example: it adds `principal` and `request_hash` to `idempotency_keys` and
rebuilds the primary key, so a server from before 0013 fails as soon as it
reads that table. Rolling the deployment back to an older image after a
migration has run is therefore not a rollback — the pods crash.

What does work:

- **before the migrate hook succeeds**, `--rollback-on-failure` restores the
  previous release and the old pods were never stopped;
- **after it succeeds**, roll forward. Fix the new version and upgrade again;
  the hook only applies migrations that are not yet recorded, so re-running it
  is safe.

Keep the previous version's schema tolerance in mind when writing migrations
(spec §18.4: expand, then contract in a later release), so a release can run
briefly with both versions up during the rolling restart.
