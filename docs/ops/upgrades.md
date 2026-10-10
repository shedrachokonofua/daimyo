# Upgrades

How a Daimyo release moves forward on a cluster. The chart is
`deploy/helm/daimyo`; migrations live in `crates/daimyo-store/migrations` and
are applied by `daimyo-server serve --migrate`.

## Images

CI pushes every deployable image tagged with the full commit SHA
(`<registry>/<name>:<sha>`), and tags images a pipeline did not rebuild with
that same SHA (`tag-unchanged` in `.gitlab-ci.yml`), so one SHA names a
consistent set. Deploy by digest, not by tag: resolve each image with
`crane digest <image>:<sha>` and set the chart values to `repository@sha256:…`
(`image.tag`, `sidecarImage.tag`, and `config.harness.images.*`, which the
chart already renders as digests). A tag can move; a digest cannot.

## CRDs

The CRDs in `deploy/helm/daimyo/crds/` are not installed by the chart. When a
release changes them, apply them before the upgrade, server-side, so field
ownership stays with the apiserver and existing clusters keep working:

```sh
kubectl apply --server-side --force-conflicts=false \
  -f deploy/helm/daimyo/crds/
```

CRDs only grow in `v1alpha1` (spec §18.4); a release never renames or removes a
field the previous version still serves.

## The upgrade

```sh
helm upgrade daimyo deploy/helm/daimyo -n daimyo-system -f <env values> \
  --atomic --timeout 10m
```

`--atomic` rolls the release back if anything in it fails. The chart's migrate
hook (`migrate.enabled`, on by default) runs first:

- it is a `pre-install,pre-upgrade` Job (`<release>-daimyo-migrate`) using the
  new server image, the rendered `daimyo.toml` and the database Secrets,
  invoked as `serve --roles none --migrate`;
- with every role off the process applies pending migrations and exits, so the
  Job mounts no NATS credentials, no OpenBao token and no ServiceAccount
  token;
- `wait-for-db` probes the database for up to 5 minutes first, so a fresh
  install whose CNPG Cluster is still creating its `-rw` Service succeeds
  instead of failing immediately;
- the Job is deleted on success (`before-hook-creation,hook-succeeded`); if it
  fails, the upgrade fails before any server pod is touched, and `--atomic`
  rolls the release back onto the old pods.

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

For such a change, upgrade with the NATS StatefulSet held still and restart it
as a unit:

```sh
scripts/nats-coordinated-restart.sh --wait-helm <context> daimyo-system daimyo
```

The script sets the StatefulSet's update strategy to `OnDelete` (so the
upgrade's pod-template change does not roll pods one by one), waits for Helm
to finish, deletes every NATS pod at once, waits until each pod's monitoring
`/healthz` reports ok, and restores `RollingUpdate`.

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

- **before the migrate hook succeeds**, `--atomic` restores the previous
  release and the old pods were never stopped;
- **after it succeeds**, roll forward. Fix the new version and upgrade again;
  the hook only applies migrations that are not yet recorded, so re-running it
  is safe.

Keep the previous version's schema tolerance in mind when writing migrations
(spec §18.4: expand, then contract in a later release), so a release can run
briefly with both versions up during the rolling restart.
