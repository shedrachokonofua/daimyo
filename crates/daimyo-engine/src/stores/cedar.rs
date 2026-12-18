//! Database-side authorization with `pg_cedar` (#21), used only when the
//! extension is installed (the PG-19 aether image). PG17 and plain
//! PostgreSQL keep the application-level Cedar decision alone; with the
//! extension the database decides the same call again, so a bug in the
//! engine cannot widen access.
//!
//! The broker flow (pg_cedar C1) for one protected transaction:
//!
//! 1. `SELECT cedar.challenge()` in the store transaction (READ COMMITTED,
//!    top level: never in a savepoint);
//! 2. mint a compact ES256 JWS (`typ: aether-pg+jwt`, pinned `kid`, one
//!    database audience, at most 60 s, RFC 8725) that binds the challenge,
//!    the subject and the attachment's grant;
//! 3. `SELECT cedar.bind($1)` as its own parameterized statement;
//! 4. `SELECT cedar.require(action, org, store)`, which raises 42501.
//!
//! Policies: the baseline plus the org's policies form one bundle, signed
//! by the publisher key, staged with `cedar.stage` and activated with
//! `cedar.activate` at the next epoch whenever its digest changes.

#![allow(clippy::result_large_err)]

use std::collections::HashMap;
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

use base64::Engine;
use chrono::Utc;
use daimyo_types::principal::Principal;
use daimyo_types::problem::{Problem, ProblemKind};
use jsonwebtoken::{Algorithm, EncodingKey, Header};
use p256::ecdsa::signature::Signer;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::PgConnection;

/// The assertion type pg_cedar accepts.
pub const ASSERTION_TYPE: &str = "aether-pg+jwt";
/// Assertion lifetime (pg_cedar caps it at 60 s).
pub const ASSERTION_TTL_SECS: i64 = 30;

/// Which aether extensions the database has.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Extensions {
    /// pg_cedar: database-side authorization.
    pub cedar: bool,
    /// pg_lattice: typed projection views.
    pub lattice: bool,
    /// pg_loro: CRDT documents.
    pub loro: bool,
}

static DETECTED: Mutex<Option<(Instant, Extensions)>> = Mutex::new(None);
const DETECT_TTL: Duration = Duration::from_secs(60);

/// Detects the installed extensions (cached for a minute: an extension
/// created later is picked up without a restart).
pub async fn detect(conn: &mut PgConnection) -> Extensions {
    if let Some((at, ext)) = *DETECTED.lock().expect("detect lock")
        && at.elapsed() < DETECT_TTL
    {
        return ext;
    }
    let names: Vec<String> = sqlx::query_scalar(
        "SELECT extname::text FROM pg_extension WHERE extname IN ('pg_cedar', 'pg_lattice', 'pg_loro')",
    )
    .fetch_all(&mut *conn)
    .await
    .unwrap_or_default();
    let ext = Extensions {
        cedar: names.iter().any(|n| n == "pg_cedar"),
        lattice: names.iter().any(|n| n == "pg_lattice"),
        loro: names.iter().any(|n| n == "pg_loro"),
    };
    *DETECTED.lock().expect("detect lock") = Some((Instant::now(), ext));
    ext
}

/// The pinned issuer profile: who signs assertions and policy bundles.
pub struct Issuer {
    key: EncodingKey,
    signer: p256::ecdsa::SigningKey,
    /// Pinned key id.
    pub kid: String,
    /// `iss`.
    pub iss: String,
    /// The one database audience.
    pub audience: String,
    /// The broker role name (`broker` claim).
    pub broker: String,
}

impl Issuer {
    /// An issuer from a PKCS#8 P-256 PEM key.
    pub fn from_pem(
        pem: &str,
        kid: &str,
        iss: &str,
        audience: &str,
        broker: &str,
    ) -> Result<Self, String> {
        use p256::pkcs8::DecodePrivateKey;
        let signer = p256::ecdsa::SigningKey::from_pkcs8_pem(pem).map_err(|e| e.to_string())?;
        let key = EncodingKey::from_ec_pem(pem.as_bytes()).map_err(|e| e.to_string())?;
        Ok(Self {
            key,
            signer,
            kid: kid.to_owned(),
            iss: iss.to_owned(),
            audience: audience.to_owned(),
            broker: broker.to_owned(),
        })
    }

    /// The deployment's issuer, from `DAIMYO_PG_CEDAR_KEY_FILE`,
    /// `DAIMYO_PG_CEDAR_KID`, `DAIMYO_PG_CEDAR_ISSUER`,
    /// `DAIMYO_PG_CEDAR_AUDIENCE` and `DAIMYO_PG_CEDAR_BROKER`. `None` when
    /// unconfigured: then the database cannot verify our assertions and the
    /// extension path stays off.
    pub fn from_env() -> Option<&'static Issuer> {
        static ISSUER: OnceLock<Option<Issuer>> = OnceLock::new();
        ISSUER
            .get_or_init(|| {
                let path = std::env::var("DAIMYO_PG_CEDAR_KEY_FILE").ok()?;
                let pem = std::fs::read_to_string(path).ok()?;
                let var = |k: &str, d: &str| std::env::var(k).unwrap_or_else(|_| d.to_owned());
                Issuer::from_pem(
                    &pem,
                    &var("DAIMYO_PG_CEDAR_KID", "daimyo-1"),
                    &var("DAIMYO_PG_CEDAR_ISSUER", "daimyo"),
                    &var("DAIMYO_PG_CEDAR_AUDIENCE", "daimyo-db"),
                    &var("DAIMYO_PG_CEDAR_BROKER", "daimyo_engine"),
                )
                .map_err(|err| tracing::warn!(error = %err, "pg_cedar issuer key unusable"))
                .ok()
            })
            .as_ref()
    }

    /// Mints one assertion.
    pub fn mint(&self, claims: &Claims) -> Result<String, String> {
        let mut header = Header::new(Algorithm::ES256);
        header.typ = Some(ASSERTION_TYPE.to_owned());
        header.kid = Some(self.kid.clone());
        let token = jsonwebtoken::encode(&header, claims, &self.key).map_err(|e| e.to_string())?;
        if token.len() > 16 * 1024 {
            return Err("assertion over 16 KiB".to_owned());
        }
        Ok(token)
    }

    /// A detached ES256 signature (DER) over a policy bundle.
    pub fn sign(&self, bytes: &[u8]) -> Vec<u8> {
        let sig: p256::ecdsa::Signature = self.signer.sign(bytes);
        sig.to_der().as_bytes().to_vec()
    }
}

/// The assertion claims (pg_cedar C1). Task assertions carry the task
/// fields; others omit them.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Claims {
    /// Issuer.
    pub iss: String,
    /// Opaque principal UID.
    pub sub: String,
    /// The one database audience.
    pub aud: String,
    /// Issued at.
    pub iat: i64,
    /// Not before.
    pub nbf: i64,
    /// Expiry (≤ 60 s after `iat`).
    pub exp: i64,
    /// Unique id.
    pub jti: String,
    /// Org.
    pub org: String,
    /// `user`, `service` or `task`.
    pub actor_kind: String,
    /// The broker role.
    pub broker: String,
    /// The transaction challenge, base64url.
    pub challenge: String,
    /// The grant backing the call.
    pub grant_id: String,
    /// Its revision.
    pub grant_revision: i64,
    /// The store's authority epoch.
    pub subject_epoch: i64,
    /// Task id (tasks).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub task_id: Option<String>,
    /// Agent revision (tasks).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub agent_revision: Option<String>,
    /// `task` or `session` (tasks).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub workload_kind: Option<String>,
}

/// A stable opaque UUID for a subject or grant key (pg_cedar never sees a
/// raw principal string).
pub fn opaque_uuid(input: &str) -> String {
    let mut h: [u8; 16] = Sha256::digest(input.as_bytes())[..16]
        .try_into()
        .expect("16 bytes");
    h[6] = (h[6] & 0x0f) | 0x50;
    h[8] = (h[8] & 0x3f) | 0x80;
    let hex = hex::encode(h);
    format!(
        "{}-{}-{}-{}-{}",
        &hex[..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..]
    )
}

/// The grant one call runs under.
#[derive(Clone, Debug, PartialEq)]
pub struct Grant {
    /// Grant id.
    pub id: String,
    /// Revision.
    pub revision: i64,
    /// The store's authority epoch.
    pub epoch: i64,
}

/// The claims for `principal` under `grant`, bound to `challenge`.
pub fn claims_for(
    issuer: &Issuer,
    principal: &Principal,
    challenge: &[u8],
    grant: &Grant,
) -> Claims {
    let now = Utc::now().timestamp();
    let (actor_kind, task_id, agent_revision, workload_kind) = match principal {
        Principal::Workload {
            revision, workload, ..
        } => {
            let (kind, id) = crate::memory::workload_key(workload);
            (
                "task",
                principal
                    .task_id()
                    .map(|t| t.to_string())
                    .or_else(|| Some(id.to_owned())),
                Some(revision.to_string()),
                Some(kind.to_owned()),
            )
        }
        Principal::User { .. } => ("user", None, None, None),
        _ => ("service", None, None, None),
    };
    Claims {
        iss: issuer.iss.clone(),
        sub: opaque_uuid(&format!("{}:{}", principal.org(), principal.sub())),
        aud: issuer.audience.clone(),
        iat: now,
        nbf: now,
        exp: now + ASSERTION_TTL_SECS,
        jti: ulid::Ulid::generate().to_string(),
        org: principal.org().to_string(),
        actor_kind: actor_kind.to_owned(),
        broker: issuer.broker.clone(),
        challenge: base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(challenge),
        grant_id: grant.id.clone(),
        grant_revision: grant.revision,
        subject_epoch: grant.epoch,
        task_id,
        agent_revision,
        workload_kind,
    }
}

/// Logs a refused database authorization step, then answers as an
/// invisible store does (no detail reaches the caller).
fn logged(step: &str, err: sqlx::Error) -> Problem {
    tracing::warn!(step, error = %err, "pg_cedar refused");
    denied()
}

fn denied() -> Problem {
    Problem::new(ProblemKind::NotFound).with_detail("the data store is unavailable")
}

/// Binds `principal` to the transaction and asks the database to decide
/// `action` on `store` again. Call at the top of a store transaction, at
/// most once, never inside a savepoint.
pub async fn bind_and_require(
    conn: &mut PgConnection,
    issuer: &Issuer,
    principal: &Principal,
    grant: &Grant,
    action: &str,
    org: &str,
    store: &str,
) -> Result<(), Problem> {
    let challenge: Vec<u8> = sqlx::query_scalar("SELECT cedar.challenge()")
        .fetch_one(&mut *conn)
        .await
        .map_err(|err| logged("challenge", err))?;
    let token = issuer
        .mint(&claims_for(issuer, principal, &challenge, grant))
        .map_err(|err| {
            tracing::warn!(error = %err, "pg_cedar assertion");
            denied()
        })?;
    // A separate parameterized statement: the token is never interpolated.
    sqlx::query("SELECT cedar.bind($1)")
        .bind(&token)
        .execute(&mut *conn)
        .await
        .map_err(|err| logged("bind", err))?;
    sqlx::query("SELECT cedar.require($1, $2, $3)")
        .bind(action)
        .bind(org)
        .bind(store)
        .execute(&mut *conn)
        .await
        .map_err(|err| match err.as_database_error().and_then(|d| d.code()) {
            Some(code) if code == "42501" => {
                tracing::info!(action, store, "pg_cedar denied");
                Problem::new(ProblemKind::PolicyDenied)
                    .with_detail(format!("{action} is not permitted"))
            }
            _ => logged("require", err),
        })?;
    Ok(())
}

/// Issues the pg_cedar grant behind one attachment and returns
/// `(grant id, revision)`.
pub async fn issue_grant(
    conn: &mut PgConnection,
    org: &str,
    recipient: &str,
    store: &str,
    actions: &[&str],
    can_delegate: bool,
    epoch: i64,
) -> Result<(String, i64), Problem> {
    let scope = serde_json::json!({
        "org": org, "stores": [store], "actions": actions, "purpose": "daimyo-attachment",
        "recipient_kinds": ["task", "user", "service"], "can_delegate": can_delegate,
    });
    let id: String = sqlx::query_scalar(
        "SELECT cedar.issue(NULL, $1::uuid, $2, now() + make_interval(days => $4::int), NULL, $3)::text",
    )
    .bind(opaque_uuid(recipient))
    .bind(&scope)
    .bind(epoch)
    .bind(GRANT_TTL_DAYS as i32)
    .fetch_one(conn)
    .await
    .map_err(|err| {
        tracing::warn!(error = %err, "pg_cedar issue");
        Problem::new(ProblemKind::Unavailable).with_detail("the database refused the grant")
    })?;
    Ok((id, 1))
}

/// How long an issued grant lives (`cedar.issue` expiry).
pub const GRANT_TTL_DAYS: i64 = 30;
/// A grant this close to expiry is reissued rather than reused.
pub const GRANT_REFRESH_DAYS: i64 = 1;

/// Whether a held grant may serve a call: the same access exactly (a write
/// grant never serves a read: authority only narrows by reissue, never by
/// reuse), issued at the store's current authority epoch, and not about to
/// lapse.
pub fn reusable(
    held_access: &str,
    held_epoch: i64,
    expires_at: chrono::DateTime<Utc>,
    access: &str,
    epoch: i64,
    now: chrono::DateTime<Utc>,
) -> bool {
    held_access == access
        && held_epoch == epoch
        && expires_at - chrono::TimeDelta::days(GRANT_REFRESH_DAYS) > now
}

/// The grant `recipient` holds on `store` for exactly `access`, issued on
/// first use and reissued when the access, the authority epoch or the
/// expiry no longer fit.
pub async fn ensure_grant(
    conn: &mut PgConnection,
    org: &str,
    store: &str,
    recipient: &str,
    access: &str,
    epoch: i64,
) -> Result<Grant, Problem> {
    let held: Option<(String, i64, String, i64, chrono::DateTime<Utc>)> = sqlx::query_as(
        "SELECT grant_id, revision, access, epoch, expires_at FROM cedar_grants \
         WHERE org_id = $1 AND store = $2 AND recipient = $3 FOR UPDATE",
    )
    .bind(org)
    .bind(store)
    .bind(recipient)
    .fetch_optional(&mut *conn)
    .await
    .map_err(|err| logged("read grant", err))?;
    if let Some((id, revision, held_access, held_epoch, expires_at)) = &held {
        if reusable(
            held_access,
            *held_epoch,
            *expires_at,
            access,
            epoch,
            Utc::now(),
        ) {
            return Ok(Grant {
                id: id.clone(),
                revision: *revision,
                epoch,
            });
        }
        revoke_grant(conn, id, *revision).await?;
    }
    let (id, revision) = issue_grant(
        conn,
        org,
        recipient,
        store,
        &actions_for(access),
        false,
        epoch,
    )
    .await?;
    sqlx::query(
        "INSERT INTO cedar_grants (org_id, store, recipient, access, grant_id, revision, epoch, expires_at) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, now() + make_interval(days => $8::int)) \
         ON CONFLICT (org_id, store, recipient) DO UPDATE SET access = EXCLUDED.access, \
         grant_id = EXCLUDED.grant_id, revision = EXCLUDED.revision, epoch = EXCLUDED.epoch, \
         expires_at = EXCLUDED.expires_at, issued_at = now()",
    )
    .bind(org)
    .bind(store)
    .bind(recipient)
    .bind(access)
    .bind(&id)
    .bind(revision)
    .bind(epoch)
    .bind(GRANT_TTL_DAYS as i32)
    .execute(&mut *conn)
    .await
    .map_err(|err| logged("record grant", err))?;
    Ok(Grant {
        id,
        revision,
        epoch,
    })
}

/// Revokes one grant.
pub async fn revoke_grant(conn: &mut PgConnection, id: &str, revision: i64) -> Result<(), Problem> {
    sqlx::query("SELECT cedar.revoke($1::uuid, $2)")
        .bind(id)
        .bind(revision)
        .execute(conn)
        .await
        .map_err(|err| {
            tracing::warn!(error = %err, "pg_cedar revoke");
            Problem::new(ProblemKind::Unavailable).with_detail("the database kept the grant")
        })?;
    Ok(())
}

/// Revokes the grants on `store`: all of them, or one recipient's.
pub async fn revoke_store(
    conn: &mut PgConnection,
    org: &str,
    store: &str,
    recipient: Option<&str>,
) -> Result<(), Problem> {
    let grants: Vec<(String, i64)> = sqlx::query_as(
        "DELETE FROM cedar_grants WHERE org_id = $1 AND store = $2 \
         AND ($3::text IS NULL OR recipient = $3) RETURNING grant_id, revision",
    )
    .bind(org)
    .bind(store)
    .bind(recipient)
    .fetch_all(&mut *conn)
    .await
    .map_err(|err| logged("revoke grants", err))?;
    for (id, revision) in grants {
        revoke_grant(conn, &id, revision).await?;
    }
    Ok(())
}

/// The pg_cedar action for a daimyo store action (pg_cedar's C1 action set
/// is `state::*`; DocStore calls map onto it).
pub fn db_action(action: daimyo_authz::Action) -> &'static str {
    use daimyo_authz::Action as A;
    match action {
        A::StateRead | A::DocRead => "state::read",
        A::StateList => "state::list",
        A::StateCreate | A::DocFork | A::StoreCreate => "state::create",
        A::StateDelete | A::StoreDelete => "state::delete",
        A::StateHistory => "state::history",
        A::StateRestore => "state::restore",
        A::StateDelegate | A::StoreAttach => "state::delegate",
        _ => "state::update",
    }
}

/// The fixed pg_cedar actions an attachment's access maps to.
pub fn actions_for(access: &str) -> Vec<&'static str> {
    let mut actions = vec!["state::read", "state::list", "state::history"];
    if access == "write" {
        actions.extend([
            "state::create",
            "state::update",
            "state::delete",
            "state::restore",
        ]);
    }
    actions
}

/// One canonical policy bundle: the baseline, then the org's policies by
/// name, then the schema, each length-prefixed so no two inputs collide.
pub fn bundle(org_policies: &[(String, String)]) -> (Vec<u8>, Vec<u8>, String) {
    let (baseline, schema) = daimyo_authz::sources();
    let mut sorted: Vec<&(String, String)> = org_policies.iter().collect();
    sorted.sort_by(|a, b| a.0.cmp(&b.0));
    let mut policies = Vec::new();
    let mut push = |label: &str, body: &str| {
        policies.extend_from_slice(format!("{}:{label}\n", body.len()).as_bytes());
        policies.extend_from_slice(body.as_bytes());
        policies.push(b'\n');
    };
    push("baseline", baseline);
    for (name, text) in sorted {
        push(name, text);
    }
    let digest = hex::encode(Sha256::digest(&policies));
    (policies, schema.as_bytes().to_vec(), digest)
}

static SYNCED: Mutex<Option<HashMap<String, String>>> = Mutex::new(None);

/// Activates the org's current bundle in pg_cedar when its digest changed
/// (each process remembers what it activated; the table remembers across
/// processes). A stale epoch (40001) means another process won: re-read.
pub async fn sync_policies(
    conn: &mut PgConnection,
    issuer: &Issuer,
    org: &str,
) -> Result<bool, Problem> {
    let unavailable = |err: sqlx::Error| {
        tracing::warn!(error = %err, org, "pg_cedar policy sync");
        Problem::new(ProblemKind::Unavailable).with_detail("the policy bundle did not activate")
    };
    let policies: Vec<(String, String)> = daimyo_store::policies::list_by_org(conn, org)
        .await
        .map_err(|e| {
            tracing::warn!(error = %e, "policies");
            Problem::new(ProblemKind::Unavailable)
        })?
        .into_iter()
        .map(|p| (p.name, p.text))
        .collect();
    let (artifact, schema, digest) = bundle(&policies);
    if SYNCED
        .lock()
        .expect("sync lock")
        .get_or_insert_with(HashMap::new)
        .get(org)
        == Some(&digest)
    {
        return Ok(false);
    }
    let current: Option<(i64, String)> =
        sqlx::query_as("SELECT epoch, digest FROM cedar_policy_sync WHERE org_id = $1 FOR UPDATE")
            .bind(org)
            .fetch_optional(&mut *conn)
            .await
            .map_err(unavailable)?;
    if current.as_ref().is_none_or(|(_, d)| *d != digest) {
        let mut signed = artifact.clone();
        signed.extend_from_slice(&schema);
        let signature = issuer.sign(&signed);
        let mut payload = artifact;
        payload.extend_from_slice(b"\x00schema\x00");
        payload.extend_from_slice(&schema);
        let staged: String = sqlx::query_scalar("SELECT cedar.stage($1, $2)")
            .bind(&payload)
            .bind(&signature)
            .fetch_one(&mut *conn)
            .await
            .map_err(unavailable)?;
        let expected = current.as_ref().map_or(0, |(e, _)| *e);
        let epoch: i64 = sqlx::query_scalar("SELECT cedar.activate($1, $2, $3, NULL)")
            .bind(org)
            .bind(expected)
            .bind(&staged)
            .fetch_one(&mut *conn)
            .await
            .map_err(unavailable)?;
        sqlx::query(
            "INSERT INTO cedar_policy_sync (org_id, epoch, digest) VALUES ($1, $2, $3) \
             ON CONFLICT (org_id) DO UPDATE SET epoch = EXCLUDED.epoch, digest = EXCLUDED.digest, \
             activated_at = now()",
        )
        .bind(org)
        .bind(epoch)
        .bind(&digest)
        .execute(&mut *conn)
        .await
        .map_err(unavailable)?;
    }
    SYNCED
        .lock()
        .expect("sync lock")
        .get_or_insert_with(HashMap::new)
        .insert(org.to_owned(), digest);
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use jsonwebtoken::{DecodingKey, Validation};

    const KEY: &str = "-----BEGIN PRIVATE KEY-----
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgpI5V5F/sA+yaVGQE
of026BSxAHucMKzD+5HIBzq+e1+hRANCAASe1e+6Ud0qrcU6Wz7HZXNHRCBV0ll1
sczfYardUpvoA+Fow+3pqJptPhjN1jrj3dCtrNDeC5Buw2YezPfJTOgL
-----END PRIVATE KEY-----";

    fn issuer() -> Issuer {
        Issuer::from_pem(KEY, "k1", "daimyo", "db-aud", "daimyo_engine").expect("key")
    }

    fn grant() -> Grant {
        Grant {
            id: opaque_uuid("g"),
            revision: 3,
            epoch: 7,
        }
    }

    #[test]
    fn an_assertion_is_a_pinned_short_lived_es256_jws_bound_to_the_challenge() {
        let issuer = issuer();
        let principal = Principal::Service {
            org: daimyo_types::ids::OrgName::new("acme").expect("org"),
            id: "ci:ops".to_owned(),
        };
        let claims = claims_for(&issuer, &principal, &[1, 2, 3], &grant());
        assert_eq!(claims.exp - claims.iat, ASSERTION_TTL_SECS);
        assert!(claims.exp - claims.iat <= 60);
        assert_eq!(claims.challenge, "AQID");
        assert_eq!(claims.aud, "db-aud");
        assert_eq!(claims.grant_revision, 3);
        assert_eq!(claims.subject_epoch, 7);
        assert!(
            claims.task_id.is_none(),
            "only task assertions carry task fields"
        );
        let token = issuer.mint(&claims).expect("mint");
        let header = jsonwebtoken::decode_header(&token).expect("header");
        assert_eq!(header.alg, Algorithm::ES256);
        assert_eq!(header.typ.as_deref(), Some(ASSERTION_TYPE));
        assert_eq!(header.kid.as_deref(), Some("k1"));
        assert!(
            header.jku.is_none() && header.jwk.is_none(),
            "no token-directed key lookup"
        );
        let public = {
            use p256::pkcs8::EncodePublicKey;
            issuer
                .signer
                .verifying_key()
                .to_public_key_pem(p256::pkcs8::LineEnding::LF)
                .expect("pem")
        };
        let key = DecodingKey::from_ec_pem(public.as_bytes()).expect("key");
        let mut validation = Validation::new(Algorithm::ES256);
        validation.set_audience(&["db-aud"]);
        validation.set_issuer(&["daimyo"]);
        let decoded = jsonwebtoken::decode::<Claims>(&token, &key, &validation).expect("verifies");
        assert_eq!(decoded.claims, claims);
        // A different audience is refused.
        let mut other = Validation::new(Algorithm::ES256);
        other.set_audience(&["another-db"]);
        assert!(jsonwebtoken::decode::<Claims>(&token, &key, &other).is_err());
    }

    #[test]
    fn opaque_ids_are_stable_v5_shaped_uuids() {
        let a = opaque_uuid("acme:user:ada");
        assert_eq!(a, opaque_uuid("acme:user:ada"));
        assert_ne!(a, opaque_uuid("acme:user:bob"));
        assert_eq!(a.len(), 36);
        assert_eq!(&a[14..15], "5");
    }

    #[test]
    fn a_bundle_digest_is_canonical_and_changes_with_any_policy() {
        let a = bundle(&[
            ("b".into(), "permit(principal, action, resource);".into()),
            ("a".into(), "x".into()),
        ]);
        let b = bundle(&[
            ("a".into(), "x".into()),
            ("b".into(), "permit(principal, action, resource);".into()),
        ]);
        assert_eq!(a.2, b.2, "order of input does not matter");
        let c = bundle(&[("a".into(), "y".into())]);
        assert_ne!(a.2, c.2);
        // Length prefixes keep a name/body split from colliding.
        assert_ne!(
            bundle(&[("ab".into(), "c".into())]).2,
            bundle(&[("a".into(), "bc".into())]).2
        );
        let sig = issuer().sign(&a.0);
        assert!(!sig.is_empty());
    }

    #[test]
    fn a_grant_is_reused_only_for_the_same_access_epoch_and_lifetime() {
        let now = Utc::now();
        let fresh = now + chrono::TimeDelta::days(20);
        assert!(reusable("read", 3, fresh, "read", 3, now));
        assert!(
            !reusable("write", 3, fresh, "read", 3, now),
            "write never serves read"
        );
        assert!(!reusable("read", 3, fresh, "write", 3, now));
        assert!(
            !reusable("read", 2, fresh, "read", 3, now),
            "an epoch bump reissues"
        );
        assert!(
            !reusable(
                "read",
                3,
                now + chrono::TimeDelta::hours(12),
                "read",
                3,
                now
            ),
            "a grant near expiry is refreshed"
        );
    }

    #[test]
    fn daimyo_actions_map_onto_the_fixed_pg_cedar_set() {
        use daimyo_authz::Action as A;
        assert_eq!(db_action(A::DocRead), "state::read");
        assert_eq!(db_action(A::DocWrite), "state::update");
        assert_eq!(db_action(A::DocMerge), "state::update");
        assert_eq!(db_action(A::StoreAttach), "state::delegate");
        assert_eq!(db_action(A::StateHistory), "state::history");
    }

    #[test]
    fn write_attachments_map_to_write_actions_only() {
        assert!(!actions_for("read").contains(&"state::update"));
        assert!(actions_for("write").contains(&"state::update"));
        assert!(!actions_for("write").contains(&"state::delegate"));
    }
}
