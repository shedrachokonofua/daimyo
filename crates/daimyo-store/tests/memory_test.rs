//! Memory stores: versions under concurrent writers, search, dreams, and
//! org isolation (§11c.3).
//!
//! These need the dev stack: `task dev:up`, then
//! `DAIMYO_TEST_DATABASE_URL=postgres://daimyo:daimyo@localhost:5432/daimyo cargo test -p daimyo-store`.

use chrono::{Duration as ChronoDuration, Utc};
use serde_json::json;
use sqlx::Connection;
use sqlx::postgres::PgConnection;

use daimyo_store::Store;
use daimyo_store::memory::{self, Chunk, NewDream, NewStore, NewVersion, VersionCursor};

/// The maintenance database URL; tests create their own database inside it.
fn base_url() -> String {
    std::env::var("DAIMYO_TEST_DATABASE_URL").unwrap_or_else(|_| {
        panic!(
            "DAIMYO_TEST_DATABASE_URL is not set; start the dev stack with \
             `task dev:up` and export DAIMYO_TEST_DATABASE_URL=postgres://daimyo:daimyo@localhost:5432/daimyo"
        )
    })
}

/// Rewrites a `postgres://user:pass@host:port/db` URL for another role and database.
fn url_for(base: &str, role: &str, database: &str) -> String {
    let (scheme, rest) = base.split_once("://").expect("url with scheme");
    let (creds, tail) = rest.split_once('@').expect("url with credentials");
    let password = creds.split_once(':').map(|(_, p)| p).unwrap_or("daimyo");
    let (hostport, _) = tail.split_once('/').unwrap_or((tail, ""));
    format!("{scheme}://{role}:{password}@{hostport}/{database}")
}
/// Copies a migrated database and returns the guard plus its owner URL.
/// The guard drops the database when the test ends.
async fn fresh_database() -> (daimyo_store::TestDatabase, String) {
    let db = daimyo_store::TestDatabase::create(&base_url())
        .await
        .expect("create test database");
    let owner_url = db.url.clone();
    (db, owner_url)
}

/// The database name of a URL.
fn db_name(url: &str) -> String {
    url.rsplit('/').next().unwrap_or("daimyo").to_owned()
}

/// One version to record, of a document in the shared namespace.
fn version(path: &str, sha: &str, author: &str) -> NewVersion {
    NewVersion {
        path: path.to_owned(),
        namespace: String::new(),
        sha256: Some(sha.to_owned()),
        size_bytes: sha.len() as i64,
        deleted: false,
        task_id: None,
        session_id: None,
        author: author.to_owned(),
    }
}

/// A store is created once; a second writer keeps the first's project.
#[tokio::test]
async fn a_store_is_created_once_and_listed_by_project() {
    let (db, owner_url) = fresh_database().await;
    let store = Store::connect(&owner_url, &owner_url)
        .await
        .expect("connect");
    let _db = db.with_pools(&store);
    let mut tx = store.engine_tx().await.expect("tx");

    let created = memory::insert_store(
        &mut tx,
        "seven30",
        &NewStore {
            owner: String::new(),
            name: "notes".to_owned(),
            project: "marrow".to_owned(),
            description: Some("What the team learned".to_owned()),
            search: true,
            upkeep: serde_json::json!({}),
            created_by: "user:ada".to_owned(),
        },
    )
    .await
    .expect("insert");
    assert!(created);
    let again = memory::insert_store(
        &mut tx,
        "seven30",
        &NewStore {
            owner: String::new(),
            name: "notes".to_owned(),
            project: "other".to_owned(),
            description: None,
            search: false,
            upkeep: serde_json::json!({}),
            created_by: "user:bea".to_owned(),
        },
    )
    .await
    .expect("insert again");
    assert!(!again, "a store name is not taken over");

    let row = memory::get_store(&mut tx, "seven30", "notes")
        .await
        .expect("get")
        .expect("present");
    assert_eq!(row.project, "marrow");
    assert!(row.search);

    memory::ensure_store(&mut tx, "seven30", "scratch", "marrow", "user:ada")
        .await
        .expect("ensure");
    memory::ensure_store(&mut tx, "seven30", "scratch", "other", "user:bea")
        .await
        .expect("ensure again");
    let scratch = memory::get_store(&mut tx, "seven30", "scratch")
        .await
        .expect("get")
        .expect("present");
    assert_eq!(scratch.project, "marrow", "first use decides the project");

    let marrow = memory::list_stores(&mut tx, "seven30", Some("marrow"), None, 10)
        .await
        .expect("list");
    assert_eq!(
        marrow
            .iter()
            .map(|row| row.name.as_str())
            .collect::<Vec<_>>(),
        vec!["notes", "scratch"]
    );
    let page = memory::list_stores(&mut tx, "seven30", None, Some("notes"), 10)
        .await
        .expect("page");
    assert_eq!(page.len(), 1, "the cursor is the last name returned");
}

/// Two writers of one document get two versions, in order, never one.
#[tokio::test]
async fn concurrent_writes_are_versioned() {
    let (db, owner_url) = fresh_database().await;
    let store = Store::connect(&owner_url, &owner_url)
        .await
        .expect("connect");
    let _db = db.with_pools(&store);
    let mut tx = store.engine_tx().await.expect("tx");
    memory::ensure_store(&mut tx, "seven30", "notes", "marrow", "user:ada")
        .await
        .expect("store");
    tx.commit().await.expect("commit");

    let first = Store::connect(&owner_url, &owner_url)
        .await
        .expect("connect");
    let second = Store::connect(&owner_url, &owner_url)
        .await
        .expect("connect");
    let first = tokio::spawn(async move {
        let mut tx = first.engine_tx().await.expect("tx");
        let row = memory::put_version(
            &mut tx,
            "seven30",
            "notes",
            &version("a.md", "aaa", "user:ada"),
        )
        .await
        .expect("write");
        // Hold the row lock so the other writer is the one that waits.
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        tx.commit().await.expect("commit");
        row.version
    });
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    let second = tokio::spawn(async move {
        let mut tx = second.engine_tx().await.expect("tx");
        let row = memory::put_version(
            &mut tx,
            "seven30",
            "notes",
            &version("a.md", "bbb", "user:bea"),
        )
        .await
        .expect("write");
        tx.commit().await.expect("commit");
        row.version
    });
    let first = first.await.expect("first");
    let second = second.await.expect("second");
    assert_eq!((first, second), (1, 2), "the waiter counts from the winner");

    let mut tx = store.engine_tx().await.expect("tx");
    let current = memory::get_document(&mut tx, "seven30", "notes", "", "a.md")
        .await
        .expect("get")
        .expect("present");
    assert_eq!(current.current_version, 2);
    assert_eq!(current.sha256.as_deref(), Some("bbb"));
    let history =
        memory::list_versions(&mut tx, "seven30", "notes", "", Some("a.md"), "", None, 10)
            .await
            .expect("history");
    assert_eq!(
        history.iter().map(|row| row.version).collect::<Vec<_>>(),
        vec![2, 1]
    );
}

/// A deletion is a tombstone version; restoring records the old body again.
#[tokio::test]
async fn a_deletion_and_a_restore_are_versions() {
    let (db, owner_url) = fresh_database().await;
    let store = Store::connect(&owner_url, &owner_url)
        .await
        .expect("connect");
    let _db = db.with_pools(&store);
    let mut tx = store.engine_tx().await.expect("tx");
    memory::ensure_store(&mut tx, "seven30", "notes", "marrow", "user:ada")
        .await
        .expect("store");
    memory::put_version(
        &mut tx,
        "seven30",
        "notes",
        &version("a.md", "aaa", "user:ada"),
    )
    .await
    .expect("write");
    let tombstone = memory::put_version(
        &mut tx,
        "seven30",
        "notes",
        &NewVersion {
            path: "a.md".to_owned(),
            namespace: String::new(),
            sha256: None,
            size_bytes: 0,
            deleted: true,
            task_id: Some("task-1".to_owned()),
            session_id: None,
            author: "user:ada".to_owned(),
        },
    )
    .await
    .expect("delete");
    assert!(tombstone.deleted);
    assert_eq!(tombstone.version, 2);

    let old = memory::get_version(&mut tx, "seven30", "notes", "", "a.md", 1)
        .await
        .expect("old")
        .expect("present");
    let restored = memory::put_version(
        &mut tx,
        "seven30",
        "notes",
        &version("a.md", old.sha256.as_deref().unwrap(), "user:bea"),
    )
    .await
    .expect("restore");
    assert_eq!(restored.version, 3);
    assert_eq!(restored.sha256.as_deref(), Some("aaa"));

    let listed = memory::list_documents(&mut tx, "seven30", "notes", "", "", None, 10)
        .await
        .expect("list");
    assert_eq!(listed.len(), 1, "a restored document is live again");
    let gone = memory::list_documents(&mut tx, "seven30", "notes", "", "missing", None, 10)
        .await
        .expect("prefix");
    assert!(gone.is_empty());
    assert_eq!(
        memory::count_documents(&mut tx, "seven30", "notes")
            .await
            .expect("count"),
        1
    );
}

/// A per-user namespace is a different document from the shared one.
#[tokio::test]
async fn a_per_user_namespace_is_its_own_document() {
    let (db, owner_url) = fresh_database().await;
    let store = Store::connect(&owner_url, &owner_url)
        .await
        .expect("connect");
    let _db = db.with_pools(&store);
    let mut tx = store.engine_tx().await.expect("tx");
    memory::ensure_store(&mut tx, "seven30", "notes", "marrow", "user:ada")
        .await
        .expect("store");
    memory::put_version(
        &mut tx,
        "seven30",
        "notes",
        &version("a.md", "shared", "user:ada"),
    )
    .await
    .expect("shared");
    memory::put_version(
        &mut tx,
        "seven30",
        "notes",
        &NewVersion {
            path: "a.md".to_owned(),
            namespace: "users/ada".to_owned(),
            sha256: Some("private".to_owned()),
            size_bytes: 7,
            deleted: false,
            task_id: None,
            session_id: Some("session-1".to_owned()),
            author: "user:ada".to_owned(),
        },
    )
    .await
    .expect("private");

    let shared = memory::manifest(&mut tx, "seven30", "notes", "")
        .await
        .expect("manifest");
    assert_eq!(shared.len(), 1);
    assert_eq!(shared[0].sha256, "shared");
    let private = memory::manifest(&mut tx, "seven30", "notes", "users/ada")
        .await
        .expect("manifest");
    assert_eq!(private[0].sha256, "private");
    assert_eq!(private[0].size_bytes, 7);
}

/// A document reads back the attribution of its current version, and a later
/// version by someone else replaces it.
#[tokio::test]
async fn a_document_carries_the_attribution_of_its_current_version() {
    let (db, owner_url) = fresh_database().await;
    let store = Store::connect(&owner_url, &owner_url)
        .await
        .expect("connect");
    let _db = db.with_pools(&store);
    let mut tx = store.engine_tx().await.expect("tx");
    memory::ensure_store(&mut tx, "seven30", "notes", "marrow", "user:ada")
        .await
        .expect("store");
    memory::put_version(
        &mut tx,
        "seven30",
        "notes",
        &NewVersion {
            path: "a.md".to_owned(),
            namespace: "users/ada".to_owned(),
            sha256: Some("first".to_owned()),
            size_bytes: 5,
            deleted: false,
            task_id: Some("task-1".to_owned()),
            session_id: None,
            author: "user:ada".to_owned(),
        },
    )
    .await
    .expect("first");
    let first = memory::get_document(&mut tx, "seven30", "notes", "users/ada", "a.md")
        .await
        .expect("document")
        .expect("present");
    assert_eq!(first.author, "user:ada");
    assert_eq!(first.task_id.as_deref(), Some("task-1"));
    assert_eq!(first.session_id, None);
    memory::put_version(
        &mut tx,
        "seven30",
        "notes",
        &NewVersion {
            path: "a.md".to_owned(),
            namespace: "users/ada".to_owned(),
            sha256: Some("second".to_owned()),
            size_bytes: 6,
            deleted: false,
            task_id: None,
            session_id: Some("session-2".to_owned()),
            author: "user:marrow".to_owned(),
        },
    )
    .await
    .expect("second");
    let listed = memory::list_documents(&mut tx, "seven30", "notes", "users/ada", "", None, 10)
        .await
        .expect("list");
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].current_version, 2);
    assert_eq!(listed[0].author, "user:marrow");
    assert_eq!(listed[0].task_id, None);
    assert_eq!(listed[0].session_id.as_deref(), Some("session-2"));
}

/// Full text and cosine each rank the note that matches, and a chunk without
/// an embedding is still found by text.
#[tokio::test]
async fn search_ranks_text_and_vectors() {
    let (db, owner_url) = fresh_database().await;
    let store = Store::connect(&owner_url, &owner_url)
        .await
        .expect("connect");
    let _db = db.with_pools(&store);
    let mut tx = store.engine_tx().await.expect("tx");
    memory::ensure_store(&mut tx, "seven30", "notes", "marrow", "user:ada")
        .await
        .expect("store");
    sqlx::query("UPDATE memory_stores SET search = true WHERE org_id = $1 AND name = $2")
        .bind("seven30")
        .bind("notes")
        .execute(&mut *tx)
        .await
        .expect("search on");
    for (path, sha, text, embedding) in [
        (
            "deploy.md",
            "d1",
            "the deploy window is tuesday",
            vec![1.0_f32, 0.0, 0.0],
        ),
        (
            "billing.md",
            "b1",
            "invoices go out on the first",
            vec![0.0, 1.0, 0.0],
        ),
        ("notes.md", "n1", "a note about the deploy", Vec::new()),
    ] {
        memory::put_version(&mut tx, "seven30", "notes", &version(path, sha, "user:ada"))
            .await
            .expect("write");
        memory::replace_chunks(
            &mut tx,
            "seven30",
            "notes",
            "",
            path,
            1,
            vec![Chunk {
                content: text.to_owned(),
                embedding,
            }],
        )
        .await
        .expect("index");
        memory::set_indexed(&mut tx, "seven30", "notes", "", path, 1)
            .await
            .expect("indexed");
    }

    let text = memory::search_lexical(&mut tx, "seven30", "notes", "", "", "deploy", 10)
        .await
        .expect("lexical");
    assert_eq!(text.len(), 2, "both deploy notes match");
    assert!(
        text.iter().any(|hit| hit.path == "deploy.md"),
        "the deploy note is found: {text:?}"
    );
    assert!(
        text[0].snippet.contains("<b>"),
        "the snippet is highlighted"
    );

    let vectors =
        memory::search_vector(&mut tx, "seven30", "notes", "", "", 10, vec![0.9, 0.1, 0.0])
            .await
            .expect("vector");
    assert_eq!(vectors[0].path, "deploy.md", "the closest vector wins");
    assert!(
        !vectors.iter().any(|hit| hit.path == "notes.md"),
        "a chunk without an embedding is left out of the vector pass"
    );

    let owed = memory::list_unindexed(&mut tx, 10).await.expect("owed");
    assert!(owed.is_empty(), "indexed documents are caught up");

    memory::put_version(
        &mut tx,
        "seven30",
        "notes",
        &version("deploy.md", "d2", "user:bea"),
    )
    .await
    .expect("rewrite");
    let owed = memory::list_unindexed(&mut tx, 10).await.expect("owed");
    assert_eq!(owed.len(), 1, "a rewrite reopens the document");
    assert_eq!(owed[0].path, "deploy.md");
    assert_eq!(owed[0].current_version, 2);
}

/// A dream records a candidate set, is claimed for apply and is recorded as
/// applied, and is found by its dreamer task.
#[tokio::test]
async fn a_dream_moves_from_running_to_applied() {
    let (db, owner_url) = fresh_database().await;
    let store = Store::connect(&owner_url, &owner_url)
        .await
        .expect("connect");
    let _db = db.with_pools(&store);
    let mut tx = store.engine_tx().await.expect("tx");
    memory::insert_dream(
        &mut tx,
        &NewDream {
            id: "dream-1".to_owned(),
            org_id: "seven30".to_owned(),
            store: "notes".to_owned(),
            project: "marrow".to_owned(),
            namespace: String::new(),
            since: Some(Utc::now() - ChronoDuration::days(7)),
            instructions: Some("merge the duplicates".to_owned()),
            auto_apply: false,
            created_by: "user:ada".to_owned(),
            kind: "dream".to_owned(),
        },
    )
    .await
    .expect("insert");
    let running = memory::set_dream_state(
        &mut tx,
        "seven30",
        "dream-1",
        "pending",
        "running",
        Some("dreamer"),
        Some("task-9"),
        None,
    )
    .await
    .expect("running");
    assert!(running);
    let listed = memory::list_running_dreams(&mut tx, 10)
        .await
        .expect("running");
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].agent.as_deref(), Some("dreamer"));

    let candidate =
        json!([{ "path": "a.md", "action": "write", "sizeBytes": 12, "note": "merged" }]);
    memory::set_dream_candidate(
        &mut tx,
        "seven30",
        "dream-1",
        &candidate,
        Some("approval-1"),
        "candidate",
    )
    .await
    .expect("candidate");
    let claimed = memory::set_dream_state(
        &mut tx,
        "seven30",
        "dream-1",
        "candidate",
        "applying",
        None,
        None,
        None,
    )
    .await
    .expect("claim");
    assert!(claimed);
    let applied = memory::set_dream_applied(
        &mut tx, "seven30", "dream-1", "applying", "applied", 1, None,
    )
    .await
    .expect("applied");
    assert!(applied);

    let dream = memory::get_dream(&mut tx, "seven30", "dream-1")
        .await
        .expect("get")
        .expect("present");
    assert_eq!(dream.state, "applied");
    assert_eq!(dream.applied, 1);
    assert_eq!(dream.candidate, candidate);
    assert!(!dream.auto_apply);
    let of_task = memory::dreams_of_task(&mut tx, "task-9")
        .await
        .expect("task");
    assert_eq!(of_task.len(), 1);
    assert_eq!(of_task[0].id, "dream-1");
    assert!(!of_task[0].auto_apply);
    assert_eq!(of_task[0].created_by, "user:ada");

    let page = memory::list_dreams(&mut tx, "seven30", "notes", "dream", None, 10)
        .await
        .expect("list");
    assert_eq!(page.len(), 1);
    assert_eq!(page[0].kind, "dream");
    let after = memory::list_dreams(&mut tx, "seven30", "notes", "dream", Some("dream-1"), 10)
        .await
        .expect("page");
    assert!(after.is_empty());
    // A dream is not listed among the observations, and only an applied run
    // of the kind asked for counts as the last one.
    let observations = memory::list_dreams(&mut tx, "seven30", "notes", "observation", None, 10)
        .await
        .expect("observations");
    assert!(observations.is_empty());
    let last_dream = memory::last_applied_dream(&mut tx, "seven30", "notes", "", Some("dream"))
        .await
        .expect("the last dream");
    let last_any = memory::last_applied_dream(&mut tx, "seven30", "notes", "", None)
        .await
        .expect("the last run");
    let last_observation =
        memory::last_applied_dream(&mut tx, "seven30", "notes", "", Some("observation"))
            .await
            .expect("the last observation");
    assert!(last_dream.is_some());
    assert_eq!(last_dream, last_any);
    assert_eq!(last_observation, None);
}

/// Claims a candidate set for apply in its own transaction, as an approval
/// does, and reports whether this call made the claim.
async fn claim_candidate(store: &Store, id: &str) -> bool {
    let mut tx = store.engine_tx().await.expect("tx");
    let claimed = memory::set_dream_state(
        &mut tx,
        "seven30",
        id,
        "candidate",
        "applying",
        None,
        None,
        None,
    )
    .await
    .expect("claim");
    tx.commit().await.expect("commit");
    claimed
}

/// Two approvals of one candidate set cannot both apply it: the claim moves
/// `candidate` to `applying` once, whichever transaction gets there first, and
/// a deny or a second apply after that finds nothing to move.
#[tokio::test]
async fn two_approvals_of_one_candidate_cannot_both_apply_it() {
    let (db, owner_url) = fresh_database().await;
    let store = Store::connect(&owner_url, &owner_url)
        .await
        .expect("connect");
    let _db = db.with_pools(&store);
    let mut tx = store.engine_tx().await.expect("tx");
    memory::insert_dream(
        &mut tx,
        &NewDream {
            id: "dream-2".to_owned(),
            org_id: "seven30".to_owned(),
            store: "notes".to_owned(),
            project: "marrow".to_owned(),
            namespace: String::new(),
            since: None,
            instructions: None,
            auto_apply: false,
            created_by: "user:ada".to_owned(),
            kind: "dream".to_owned(),
        },
    )
    .await
    .expect("insert");
    memory::set_dream_state(
        &mut tx,
        "seven30",
        "dream-2",
        "pending",
        "running",
        Some("dreamer"),
        Some("task-10"),
        None,
    )
    .await
    .expect("running");
    let candidate =
        json!([{ "path": "a.md", "action": "write", "sizeBytes": 3, "content": "one" }]);
    memory::set_dream_candidate(&mut tx, "seven30", "dream-2", &candidate, None, "candidate")
        .await
        .expect("candidate");
    tx.commit().await.expect("commit");

    let (first, second) = tokio::join!(
        claim_candidate(&store, "dream-2"),
        claim_candidate(&store, "dream-2")
    );
    assert!(
        first ^ second,
        "exactly one approval claims it: {first} {second}"
    );

    let mut tx = store.engine_tx().await.expect("tx");
    let denied = memory::set_dream_state(
        &mut tx,
        "seven30",
        "dream-2",
        "candidate",
        "denied",
        None,
        None,
        None,
    )
    .await
    .expect("deny");
    assert!(!denied, "a claimed candidate cannot be denied");
    let applied = memory::set_dream_applied(
        &mut tx, "seven30", "dream-2", "applying", "applied", 1, None,
    )
    .await
    .expect("applied");
    assert!(applied);
    let again = memory::set_dream_applied(
        &mut tx, "seven30", "dream-2", "applying", "applied", 2, None,
    )
    .await
    .expect("applied again");
    assert!(!again, "an applied dream is not applied twice");
    let dream = memory::get_dream(&mut tx, "seven30", "dream-2")
        .await
        .expect("get")
        .expect("present");
    assert_eq!(dream.state, "applied");
    assert_eq!(dream.applied, 1);
}

/// Versions page newest first, and a cursor does not skip or repeat a row.
#[tokio::test]
async fn version_history_pages_without_skipping() {
    let (db, owner_url) = fresh_database().await;
    let store = Store::connect(&owner_url, &owner_url)
        .await
        .expect("connect");
    let _db = db.with_pools(&store);
    let mut tx = store.engine_tx().await.expect("tx");
    memory::ensure_store(&mut tx, "seven30", "notes", "marrow", "user:ada")
        .await
        .expect("store");
    for (path, sha) in [("b.md", "b1"), ("a.md", "a1"), ("a.md", "a2")] {
        memory::put_version(&mut tx, "seven30", "notes", &version(path, sha, "user:ada"))
            .await
            .expect("write");
    }
    let first = memory::list_versions(&mut tx, "seven30", "notes", "", None, "", None, 2)
        .await
        .expect("page");
    assert_eq!(first.len(), 2);
    let last = first.last().unwrap();
    let rest = memory::list_versions(
        &mut tx,
        "seven30",
        "notes",
        "",
        None,
        "",
        Some(VersionCursor {
            created_at: last.created_at,
            path: last.path.clone(),
            version: last.version,
            namespace: last.namespace.clone(),
        }),
        10,
    )
    .await
    .expect("rest");
    assert_eq!(rest.len(), 1, "the cursor continues, it does not repeat");
    assert_ne!(rest[0].version, last.version);
}

/// Deleting a store removes its documents, versions, chunks and dreams.
#[tokio::test]
async fn deleting_a_store_removes_everything() {
    let (db, owner_url) = fresh_database().await;
    let store = Store::connect(&owner_url, &owner_url)
        .await
        .expect("connect");
    let _db = db.with_pools(&store);
    let mut tx = store.engine_tx().await.expect("tx");
    memory::ensure_store(&mut tx, "seven30", "notes", "marrow", "user:ada")
        .await
        .expect("store");
    memory::put_version(
        &mut tx,
        "seven30",
        "notes",
        &version("a.md", "aaa", "user:ada"),
    )
    .await
    .expect("write");
    memory::replace_chunks(
        &mut tx,
        "seven30",
        "notes",
        "",
        "a.md",
        1,
        vec![Chunk {
            content: "a note".to_owned(),
            embedding: vec![1.0],
        }],
    )
    .await
    .expect("index");
    assert!(
        memory::delete_store(&mut tx, "seven30", "notes")
            .await
            .expect("delete")
    );
    assert!(
        !memory::delete_store(&mut tx, "seven30", "notes")
            .await
            .expect("again")
    );
    assert!(
        memory::get_document(&mut tx, "seven30", "notes", "", "a.md")
            .await
            .expect("get")
            .is_none()
    );
    let chunks = memory::search_lexical(&mut tx, "seven30", "notes", "", "", "note", 10)
        .await
        .expect("search");
    assert!(chunks.is_empty());
}

/// The API role sees only the org its transaction names.
#[tokio::test]
async fn row_level_security_keeps_a_stores_memories_in_its_org() {
    let (db, owner_url) = fresh_database().await;
    let database = db_name(&owner_url);
    let store = Store::connect(&owner_url, &owner_url)
        .await
        .expect("connect");
    let _db = db.with_pools(&store);
    let mut tx = store.engine_tx().await.expect("tx");
    for org in ["orga", "orgb"] {
        memory::ensure_store(&mut tx, org, "notes", "marrow", "user:ada")
            .await
            .expect("store");
        memory::put_version(&mut tx, org, "notes", &version("a.md", org, "user:ada"))
            .await
            .expect("write");
    }
    tx.commit().await.expect("commit");

    let api_url = url_for(&owner_url, "daimyo_api", &database);
    let mut api = PgConnection::connect(&api_url)
        .await
        .expect("connect as api");
    let hidden = memory::get_store(&mut api, "orga", "notes")
        .await
        .expect("get");
    assert!(hidden.is_none(), "no org is set, so nothing is visible");

    sqlx::query("SELECT set_config('app.org_id', 'orga', false)")
        .execute(&mut api)
        .await
        .expect("set org");
    let visible = memory::get_store(&mut api, "orga", "notes")
        .await
        .expect("get")
        .expect("orga's store");
    assert_eq!(visible.project, "marrow");
    let other = memory::get_store(&mut api, "orgb", "notes")
        .await
        .expect("get");
    assert!(other.is_none(), "orgb's store is not visible");
    let documents = memory::list_documents(&mut api, "orga", "notes", "", "", None, 10)
        .await
        .expect("list");
    assert_eq!(documents.len(), 1);
}

/// A crashed apply is listed as stale only once it has run past the bound, and
/// settling it back to `candidate` takes it off the list. A live apply inside
/// the bound is not listed.
#[tokio::test]
async fn a_stale_applying_dream_is_listed_and_returns_to_candidate() {
    let (db, owner_url) = fresh_database().await;
    let store = Store::connect(&owner_url, &owner_url)
        .await
        .expect("connect");
    let _db = db.with_pools(&store);
    let mut tx = store.engine_tx().await.expect("tx");
    memory::insert_dream(
        &mut tx,
        &NewDream {
            id: "dream-3".to_owned(),
            org_id: "seven30".to_owned(),
            store: "notes".to_owned(),
            project: "marrow".to_owned(),
            namespace: String::new(),
            since: None,
            instructions: None,
            auto_apply: true,
            created_by: "user:ada".to_owned(),
            kind: "dream".to_owned(),
        },
    )
    .await
    .expect("insert");
    memory::set_dream_state(
        &mut tx,
        "seven30",
        "dream-3",
        "pending",
        "running",
        None,
        Some("task-11"),
        None,
    )
    .await
    .expect("running");
    memory::set_dream_candidate(
        &mut tx,
        "seven30",
        "dream-3",
        &json!([{ "path": "a.md", "action": "write", "sizeBytes": 1, "content": "x" }]),
        None,
        "candidate",
    )
    .await
    .expect("candidate");
    assert!(
        memory::set_dream_state(
            &mut tx,
            "seven30",
            "dream-3",
            "candidate",
            "applying",
            None,
            None,
            None,
        )
        .await
        .expect("claim")
    );
    tx.commit().await.expect("commit");

    let mut tx = store.engine_tx().await.expect("tx");
    let live = memory::list_stale(
        &mut tx,
        "applying",
        Utc::now() - ChronoDuration::hours(1),
        10,
    )
    .await
    .expect("list");
    assert!(live.is_empty(), "a claim inside the bound is not stale");
    let stale = memory::list_stale(
        &mut tx,
        "applying",
        Utc::now() + ChronoDuration::hours(1),
        10,
    )
    .await
    .expect("list");
    assert_eq!(stale.len(), 1);
    assert_eq!(stale[0].id, "dream-3");
    assert!(stale[0].auto_apply);
    let pending = memory::list_stale(
        &mut tx,
        "pending",
        Utc::now() + ChronoDuration::hours(1),
        10,
    )
    .await
    .expect("list");
    assert!(
        pending.is_empty(),
        "a dream past `pending` is no stale start"
    );

    let reverted = memory::set_dream_state(
        &mut tx,
        "seven30",
        "dream-3",
        "applying",
        "candidate",
        None,
        None,
        Some("the apply was interrupted"),
    )
    .await
    .expect("revert");
    assert!(reverted);
    let again = memory::set_dream_state(
        &mut tx,
        "seven30",
        "dream-3",
        "applying",
        "candidate",
        None,
        None,
        None,
    )
    .await
    .expect("second revert");
    assert!(!again, "a dream already reverted is not moved again");
    let stale = memory::list_stale(
        &mut tx,
        "applying",
        Utc::now() + ChronoDuration::hours(1),
        10,
    )
    .await
    .expect("list");
    assert!(stale.is_empty());
}
