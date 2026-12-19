//! Database coverage for session workspace mount tables (roadmap #42):
//! admission, the single live copy, the fenced publish under real
//! concurrency (INV-VFS-2, 3), restores that drop live copies (INV-VFS-4),
//! the table constraints and org isolation.

use std::time::Duration;

use daimyo_kernel::vfs::{ClaimRefusal, MountRefusal, WriteRefusal};
use daimyo_store::vfs::{self, Decided, MountRow, NewVersion};
use daimyo_store::{Store, TestDatabase};
use daimyo_types::ids::OrgName;
use sqlx::Connection;
use sqlx::postgres::PgConnection;

fn base_url() -> String {
    std::env::var("DAIMYO_TEST_DATABASE_URL")
        .expect("DAIMYO_TEST_DATABASE_URL must point to the dev Postgres")
}

/// Rewrites a `postgres://user:pass@host:port/db` URL for another role and database.
fn url_for(base: &str, role: &str, database: &str) -> String {
    let (scheme, rest) = base.split_once("://").expect("url with scheme");
    let (creds, tail) = rest.split_once('@').expect("url with credentials");
    let password = creds.split_once(':').map(|(_, p)| p).unwrap_or("daimyo");
    let (hostport, _) = tail.split_once('/').unwrap_or((tail, ""));
    format!("{scheme}://{role}:{password}@{hostport}/{database}")
}

const V1: &str = "1111111111111111111111111111111111111111111111111111111111111111";
const V2: &str = "2222222222222222222222222222222222222222222222222222222222222222";
const V3: &str = "3333333333333333333333333333333333333333333333333333333333333333";

async fn setup() -> (TestDatabase, String) {
    let db = TestDatabase::create(&base_url())
        .await
        .expect("test database");
    let url = db.url.clone();
    let mut conn = PgConnection::connect(&url).await.unwrap();
    for (id, org) in [("s1", "org"), ("s2", "org"), ("x1", "other")] {
        sqlx::query(
            "INSERT INTO sessions (id, org_id, project, agent, revision, turn_operation, owner, \
             state, idle_ttl_s, max_lifetime_s, expires_at) VALUES ($1, $2, 'p', 'a', 'r1', \
             'turn', 'user:test', 'hot', 60, 600, now() + interval '1 hour')",
        )
        .bind(id)
        .bind(org)
        .execute(&mut conn)
        .await
        .unwrap();
    }
    for (id, parent) in [(V1, None), (V2, Some(V1)), (V3, Some(V2))] {
        vfs::record_version(
            &mut conn,
            &NewVersion {
                org_id: "org",
                id,
                parent,
                backend: "journal",
                file_count: 1,
                total_bytes: 10,
                created_by: "s1",
            },
        )
        .await
        .unwrap();
    }
    (db, url)
}

fn repo(session: &str, path: &str, version: Option<&str>) -> MountRow {
    MountRow {
        org_id: "org".into(),
        session_id: session.into(),
        path: path.into(),
        source_kind: "repo".into(),
        source_name: Some("app".into()),
        version: version.map(str::to_owned),
        mode: "rw".into(),
        exclusions: "workspace".into(),
        live_at: None,
        live_epoch: None,
    }
}

fn applied<R: std::fmt::Debug>(decided: Decided<R>) -> MountRow {
    match decided {
        Decided::Applied(row) => *row,
        other => panic!("expected applied, got {other:?}"),
    }
}

#[tokio::test]
async fn only_the_newest_live_copy_publishes_and_a_restore_drops_it() {
    let (_db, url) = setup().await;
    let mut conn = PgConnection::connect(&url).await.unwrap();

    vfs::insert_mount(&mut conn, &repo("s1", "/work/app", Some(V1)))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        vfs::insert_mount(&mut conn, &repo("s1", "/work/app", None))
            .await
            .unwrap(),
        Err(MountRefusal::Occupied)
    );
    assert_eq!(
        vfs::insert_mount(&mut conn, &repo("s1", "work", None))
            .await
            .unwrap(),
        Err(MountRefusal::InvalidPath)
    );
    let scratch = MountRow {
        source_kind: "scratch".into(),
        source_name: None,
        version: None,
        ..repo("s1", "/tmp", None)
    };
    vfs::insert_mount(&mut conn, &scratch)
        .await
        .unwrap()
        .unwrap();

    let a = applied(
        vfs::claim_live(&mut conn, "org", "s1", "/work/app", "vm-a")
            .await
            .unwrap(),
    );
    let b = applied(
        vfs::claim_live(&mut conn, "org", "s1", "/work/app", "vm-b")
            .await
            .unwrap(),
    );
    let (ea, eb) = (a.live_epoch.unwrap(), b.live_epoch.unwrap());
    assert!(eb > ea, "a newer claim takes a larger epoch");
    assert_eq!(b.live_at.as_deref(), Some("vm-b"));

    // The superseded copy cannot publish, even naming the new epoch.
    let commit = |loc: &'static str, epoch: i64, base: Option<&'static str>, v: &'static str| {
        let url = url.clone();
        async move {
            let mut conn = PgConnection::connect(&url).await.unwrap();
            vfs::commit_version(&mut conn, "org", "s1", "/work/app", loc, epoch, base, v)
                .await
                .unwrap()
        }
    };
    assert_eq!(
        commit("vm-a", ea, Some(V1), V2).await,
        Decided::Refused(WriteRefusal::StaleEpoch)
    );
    assert_eq!(
        commit("vm-a", eb, Some(V1), V2).await,
        Decided::Refused(WriteRefusal::StaleLocation)
    );
    let row = applied(commit("vm-b", eb, Some(V1), V2).await);
    assert_eq!(row.version.as_deref(), Some(V2));
    assert_eq!(
        commit("vm-b", eb, Some(V1), V3).await,
        Decided::Refused(WriteRefusal::StaleBase)
    );
    assert!(
        !vfs::release_live(&mut conn, "org", "s1", "/work/app", "vm-a", ea)
            .await
            .unwrap()
    );

    // Local-only mounts have no live copy.
    assert_eq!(
        vfs::claim_live(&mut conn, "org", "s1", "/tmp", "vm-b")
            .await
            .unwrap(),
        Decided::Refused(ClaimRefusal::ReadOnly)
    );
    assert_eq!(
        vfs::claim_live(&mut conn, "org", "s1", "/nope", "vm-b")
            .await
            .unwrap(),
        Decided::NoMount
    );

    // A checkpoint restore keeps mounts and versions, drops the live copy,
    // and the next claim still outranks every earlier epoch.
    let checkpoint = vfs::mounts(&mut conn, "org", "s1").await.unwrap();
    assert!(checkpoint.iter().any(|m| m.live_at.is_some()));
    let restored = vfs::replace_table(&mut conn, "org", "s2", &checkpoint)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(restored.len(), 2);
    assert!(
        restored
            .iter()
            .all(|m| m.live_at.is_none() && m.session_id == "s2")
    );
    assert_eq!(restored[1].version.as_deref(), Some(V2));
    // s1's own live copy is untouched by s2's restore.
    let row = applied(commit("vm-b", eb, Some(V2), V3).await);
    assert_eq!(row.version.as_deref(), Some(V3));
    let mut conn = PgConnection::connect(&url).await.unwrap();
    assert_eq!(
        vfs::commit_version(
            &mut conn,
            "org",
            "s2",
            "/work/app",
            "vm-b",
            eb,
            Some(V2),
            V3
        )
        .await
        .unwrap(),
        Decided::Refused(WriteRefusal::NotLive)
    );
    let again = applied(
        vfs::claim_live(&mut conn, "org", "s2", "/work/app", "vm-c")
            .await
            .unwrap(),
    );
    assert!(again.live_epoch.unwrap() > eb);

    assert!(
        vfs::release_live(&mut conn, "org", "s1", "/work/app", "vm-b", eb)
            .await
            .unwrap()
    );
    assert!(
        vfs::delete_mount(&mut conn, "org", "s1", "/tmp")
            .await
            .unwrap()
            .is_some()
    );
    assert_eq!(vfs::mounts(&mut conn, "org", "s1").await.unwrap().len(), 1);
}

#[tokio::test]
async fn racing_publishes_from_one_copy_commit_once() {
    let (_db, url) = setup().await;
    let mut conn = PgConnection::connect(&url).await.unwrap();
    vfs::insert_mount(&mut conn, &repo("s1", "/work/app", Some(V1)))
        .await
        .unwrap()
        .unwrap();
    let live = applied(
        vfs::claim_live(&mut conn, "org", "s1", "/work/app", "vm")
            .await
            .unwrap(),
    );
    let epoch = live.live_epoch.unwrap();

    // The first publish holds the table lock while the second waits on it,
    // then reads the version the first committed.
    let mut first = PgConnection::connect(&url).await.unwrap();
    let mut tx = first.begin().await.unwrap();
    let one = vfs::commit_version(&mut tx, "org", "s1", "/work/app", "vm", epoch, Some(V1), V2)
        .await
        .unwrap();
    assert!(matches!(one, Decided::Applied(_)));
    let second = {
        let url = url.clone();
        tokio::spawn(async move {
            let mut conn = PgConnection::connect(&url).await.unwrap();
            vfs::commit_version(
                &mut conn,
                "org",
                "s1",
                "/work/app",
                "vm",
                epoch,
                Some(V1),
                V3,
            )
            .await
            .unwrap()
        })
    };
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(
        !second.is_finished(),
        "the second publish waits on the lock"
    );
    tx.commit().await.unwrap();
    assert_eq!(
        second.await.unwrap(),
        Decided::Refused(WriteRefusal::StaleBase)
    );
}

#[tokio::test]
async fn a_claim_fences_a_publish_racing_it() {
    let (_db, url) = setup().await;
    let mut conn = PgConnection::connect(&url).await.unwrap();
    vfs::insert_mount(&mut conn, &repo("s1", "/work/app", Some(V1)))
        .await
        .unwrap()
        .unwrap();
    let old = applied(
        vfs::claim_live(&mut conn, "org", "s1", "/work/app", "vm-a")
            .await
            .unwrap(),
    );
    let epoch = old.live_epoch.unwrap();

    // A replacement VM claims the mount; the old VM's publish lands while
    // the claim is still open and must not win once it commits.
    let mut claimer = PgConnection::connect(&url).await.unwrap();
    let mut tx = claimer.begin().await.unwrap();
    applied(
        vfs::claim_live(&mut tx, "org", "s1", "/work/app", "vm-b")
            .await
            .unwrap(),
    );
    let late = {
        let url = url.clone();
        tokio::spawn(async move {
            let mut conn = PgConnection::connect(&url).await.unwrap();
            vfs::commit_version(
                &mut conn,
                "org",
                "s1",
                "/work/app",
                "vm-a",
                epoch,
                Some(V1),
                V2,
            )
            .await
            .unwrap()
        })
    };
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(!late.is_finished());
    tx.commit().await.unwrap();
    assert_eq!(
        late.await.unwrap(),
        Decided::Refused(WriteRefusal::StaleEpoch)
    );
    let mounts = vfs::mounts(&mut conn, "org", "s1").await.unwrap();
    assert_eq!(mounts[0].version.as_deref(), Some(V1));
}

#[tokio::test]
async fn constraints_hold_and_orgs_are_isolated() {
    let (db, url) = setup().await;
    let mut conn = PgConnection::connect(&url).await.unwrap();
    // A cache has no version; a read-only mount has no live copy; a version
    // must be recorded in the mount's org.
    let cache = MountRow {
        source_kind: "cache".into(),
        source_name: Some("target".into()),
        ..repo("s1", "/cache", Some(V1))
    };
    assert!(vfs::insert_mount(&mut conn, &cache).await.is_err());
    let unrecorded = repo("x1", "/work/app", Some(V1));
    let unrecorded = MountRow {
        org_id: "other".into(),
        ..unrecorded
    };
    assert!(vfs::insert_mount(&mut conn, &unrecorded).await.is_err());
    let ro = MountRow {
        mode: "ro".into(),
        ..repo("s1", "/ro", Some(V1))
    };
    vfs::insert_mount(&mut conn, &ro).await.unwrap().unwrap();
    assert_eq!(
        vfs::claim_live(&mut conn, "org", "s1", "/ro", "vm")
            .await
            .unwrap(),
        Decided::Refused(ClaimRefusal::ReadOnly)
    );
    assert!(
        sqlx::query("UPDATE vfs_mounts SET live_at = 'vm', live_epoch = 1 WHERE path = '/ro'")
            .execute(&mut conn)
            .await
            .is_err()
    );

    // The API role sees only its own org's tables and versions.
    let database = db.url.rsplit('/').next().unwrap().to_owned();
    let store = Store::connect(
        &url_for(&base_url(), "daimyo_api", &database),
        &url_for(&base_url(), "daimyo_engine", &database),
    )
    .await
    .unwrap();
    let mut tx = store.org_tx(&OrgName::new("other").unwrap()).await.unwrap();
    assert!(vfs::mounts(&mut tx, "org", "s1").await.unwrap().is_empty());
    assert!(
        vfs::get_version(&mut tx, "org", V1)
            .await
            .unwrap()
            .is_none()
    );
    drop(tx);
    let mut tx = store.org_tx(&OrgName::new("org").unwrap()).await.unwrap();
    assert_eq!(vfs::mounts(&mut tx, "org", "s1").await.unwrap().len(), 1);
    assert!(
        vfs::get_version(&mut tx, "org", V1)
            .await
            .unwrap()
            .is_some()
    );
    // Versions are append-only for the API role.
    assert!(
        sqlx::query("DELETE FROM vfs_versions")
            .execute(&mut *tx)
            .await
            .is_err()
    );
}
