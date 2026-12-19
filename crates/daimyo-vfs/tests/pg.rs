//! The persisted flow end to end: a mount table stored in Postgres, a live
//! copy claimed under an epoch from the lease fencing sequence, a snapshot
//! taken by the journal backend, and the fenced publish committed by
//! `daimyo_store::vfs` — refusing the superseded copy.

use std::sync::Arc;

use daimyo_store::TestDatabase;
use daimyo_store::vfs::{self as rows_db, Decided};
use daimyo_vfs::backends::journal::JournalBackend;
use daimyo_vfs::rows::{mount_row, new_version, table_from_rows};
use daimyo_vfs::{
    Exclusions, LocalDir, MountCeiling, MountMode, MountSource, MountSpec, MountTable,
    WorkspaceBackend,
};
use object_store::ObjectStore;
use object_store::memory::InMemory;
use sqlx::Connection;
use sqlx::postgres::PgConnection;

#[tokio::test]
async fn a_persisted_mount_publishes_only_from_its_live_copy() {
    let base = std::env::var("DAIMYO_TEST_DATABASE_URL")
        .expect("DAIMYO_TEST_DATABASE_URL must point to the dev Postgres");
    let db = TestDatabase::create(&base).await.unwrap();
    let mut conn = PgConnection::connect(&db.url).await.unwrap();
    sqlx::query(
        "INSERT INTO sessions (id, org_id, project, agent, revision, turn_operation, owner, \
         state, idle_ttl_s, max_lifetime_s, expires_at) VALUES ('s1', 'org', 'p', 'a', 'r1', \
         'turn', 'user:test', 'hot', 60, 600, now() + interval '1 hour')",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    let backend = JournalBackend::new(Arc::new(InMemory::new()) as Arc<dyn ObjectStore>, "vfs/");

    // Mount through the in-memory table's rules, persist the row.
    let mut table = MountTable::new("s1");
    let ceilings = [MountCeiling {
        path: "/work".into(),
        source: "repo:*".into(),
        mode: MountMode::Rw,
    }];
    let mount = table
        .mount(
            MountSpec {
                path: "/work/app".into(),
                source: MountSource::Repo { name: "app".into() },
                version: None,
                mode: MountMode::Rw,
                exclusions: Exclusions::Workspace,
            },
            &ceilings,
        )
        .unwrap();
    rows_db::insert_mount(&mut conn, &mount_row("org", mount))
        .await
        .unwrap()
        .unwrap();

    // VM a claims the live copy and publishes a first version.
    let a = tempfile::tempdir().unwrap();
    let vm_a = LocalDir::new(a.path(), "vm-a").unwrap();
    let Decided::Applied(claim_a) =
        rows_db::claim_live(&mut conn, "org", "s1", "/work/app", "vm-a")
            .await
            .unwrap()
    else {
        panic!("claim refused")
    };
    let epoch_a = claim_a.live_epoch.unwrap();
    std::fs::write(a.path().join("README.md"), "v1").unwrap();
    let filter = table.filter("/work/app").unwrap();
    let snap = backend.snapshot(None, &vm_a, &filter).await.unwrap();
    let record = backend.record(&snap.version).await.unwrap();
    rows_db::record_version(
        &mut conn,
        &new_version("org", &snap.version, &record, "journal", "s1"),
    )
    .await
    .unwrap();
    let published = rows_db::commit_version(
        &mut conn,
        "org",
        "s1",
        "/work/app",
        "vm-a",
        epoch_a,
        None,
        snap.version.as_str(),
    )
    .await
    .unwrap();
    assert!(matches!(published, Decided::Applied(_)));

    // VM b replaces it; VM a's next snapshot is a valid version but its
    // publish is refused.
    let Decided::Applied(claim_b) =
        rows_db::claim_live(&mut conn, "org", "s1", "/work/app", "vm-b")
            .await
            .unwrap()
    else {
        panic!("claim refused")
    };
    assert!(claim_b.live_epoch.unwrap() > epoch_a);
    std::fs::write(a.path().join("README.md"), "zombie").unwrap();
    let late = backend
        .snapshot(Some(&snap.version), &vm_a, &filter)
        .await
        .unwrap();
    let late_record = backend.record(&late.version).await.unwrap();
    rows_db::record_version(
        &mut conn,
        &new_version("org", &late.version, &late_record, "journal", "s1"),
    )
    .await
    .unwrap();
    let refused = rows_db::commit_version(
        &mut conn,
        "org",
        "s1",
        "/work/app",
        "vm-a",
        epoch_a,
        Some(snap.version.as_str()),
        late.version.as_str(),
    )
    .await
    .unwrap();
    assert!(matches!(refused, Decided::Refused(_)), "{refused:?}");

    // The persisted table is the checkpoint value, and VM b materializes it.
    let stored = rows_db::mounts(&mut conn, "org", "s1").await.unwrap();
    let table = table_from_rows("s1", &stored).unwrap();
    let mount = table.get("/work/app").unwrap();
    assert_eq!(mount.version.as_ref(), Some(&snap.version));
    assert_eq!(mount.live_at.as_ref().unwrap().location, "vm-b");
    let b = tempfile::tempdir().unwrap();
    let vm_b = LocalDir::new(b.path(), "vm-b").unwrap();
    backend
        .sync(&vm_b, mount.version.as_ref(), &filter)
        .await
        .unwrap();
    assert_eq!(
        std::fs::read_to_string(b.path().join("README.md")).unwrap(),
        "v1"
    );
}
