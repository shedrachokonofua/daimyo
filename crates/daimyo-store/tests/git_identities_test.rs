//! Database coverage for durable GitLab identities and Daimyo-owned memberships.

use daimyo_store::{
    Store, create_test_database,
    git_identities::{self, MembershipRow},
};
use sqlx::{Connection, postgres::PgConnection};

async fn fresh_database() -> String {
    let base = std::env::var("DAIMYO_TEST_DATABASE_URL")
        .expect("DAIMYO_TEST_DATABASE_URL must point to the dev Postgres");
    let url = create_test_database(&base).await.expect("create database");
    Store::migrate(&url).await.expect("migrate");
    url
}

async fn fresh_conn() -> PgConnection {
    PgConnection::connect(&fresh_database().await)
        .await
        .expect("connect")
}

#[tokio::test]
async fn identities_are_upserted_and_scoped_by_org_and_agent() {
    let mut conn = fresh_conn().await;
    assert!(
        git_identities::get(&mut conn, "personal", "dev")
            .await
            .unwrap()
            .is_none()
    );
    let first = git_identities::upsert(&mut conn, "personal", "dev", 101)
        .await
        .unwrap();
    let updated = git_identities::upsert(&mut conn, "personal", "dev", 102)
        .await
        .unwrap();
    assert_eq!(updated.gitlab_user_id, 102);
    assert_eq!(updated.created_at, first.created_at);
    git_identities::upsert(&mut conn, "other", "dev", 201)
        .await
        .unwrap();
    git_identities::upsert(&mut conn, "personal", "review", 103)
        .await
        .unwrap();
    assert_eq!(
        git_identities::get(&mut conn, "other", "dev")
            .await
            .unwrap()
            .unwrap()
            .gitlab_user_id,
        201
    );
    let all = git_identities::list(&mut conn).await.unwrap();
    assert_eq!(
        all.iter()
            .map(|row| (row.org_id.as_str(), row.agent.as_str()))
            .collect::<Vec<_>>(),
        vec![
            ("other", "dev"),
            ("personal", "dev"),
            ("personal", "review")
        ]
    );
}

fn membership(
    org: &str,
    agent: &str,
    kind: &str,
    path: &str,
    id: i64,
    level: i16,
) -> MembershipRow {
    MembershipRow {
        org_id: org.to_owned(),
        agent: agent.to_owned(),
        kind: kind.to_owned(),
        path: path.to_owned(),
        gitlab_id: id,
        access_level: level,
    }
}

#[tokio::test]
async fn memberships_track_only_the_selected_identity_and_target() {
    let mut conn = fresh_conn().await;
    for (org, agent, user) in [
        ("personal", "dev", 101),
        ("other", "dev", 201),
        ("personal", "review", 202),
    ] {
        git_identities::upsert(&mut conn, org, agent, user)
            .await
            .unwrap();
        git_identities::upsert_membership(
            &mut conn,
            &membership(org, agent, "group", "so", 10, 20),
        )
        .await
        .unwrap();
    }
    git_identities::upsert_membership(
        &mut conn,
        &membership("personal", "dev", "project", "so/repo", 11, 20),
    )
    .await
    .unwrap();
    git_identities::upsert_membership(
        &mut conn,
        &membership("personal", "dev", "group", "so", 12, 30),
    )
    .await
    .unwrap();
    let rows = git_identities::list_memberships(&mut conn, "personal", "dev")
        .await
        .unwrap();
    assert_eq!(
        rows,
        vec![
            membership("personal", "dev", "group", "so", 12, 30),
            membership("personal", "dev", "project", "so/repo", 11, 20)
        ]
    );
    git_identities::delete_membership(&mut conn, "personal", "dev", "group", "so")
        .await
        .unwrap();
    git_identities::delete_membership(&mut conn, "personal", "dev", "group", "so")
        .await
        .unwrap();
    assert_eq!(
        git_identities::list_memberships(&mut conn, "personal", "dev")
            .await
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        git_identities::list_memberships(&mut conn, "other", "dev")
            .await
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        git_identities::list_memberships(&mut conn, "personal", "review")
            .await
            .unwrap()
            .len(),
        1
    );
}

#[tokio::test]
async fn membership_kind_is_constrained() {
    let mut conn = fresh_conn().await;
    git_identities::upsert(&mut conn, "personal", "dev", 101)
        .await
        .unwrap();
    assert!(
        git_identities::upsert_membership(
            &mut conn,
            &membership("personal", "dev", "user", "so", 10, 20)
        )
        .await
        .is_err()
    );
}

#[tokio::test]
async fn reconcile_lock_serializes_even_before_identity_exists() {
    let url = fresh_database().await;
    let mut first = PgConnection::connect(&url).await.unwrap();
    let mut second = PgConnection::connect(&url).await.unwrap();
    let mut first_tx = first.begin().await.unwrap();
    git_identities::lock_reconcile(&mut first_tx, "personal", "dev")
        .await
        .unwrap();
    let mut second_tx = second.begin().await.unwrap();
    git_identities::lock_reconcile(&mut second_tx, "other", "dev")
        .await
        .unwrap();
    assert!(
        tokio::time::timeout(
            std::time::Duration::from_millis(100),
            git_identities::lock_reconcile(&mut second_tx, "personal", "dev")
        )
        .await
        .is_err()
    );
    first_tx.commit().await.unwrap();
    git_identities::lock_reconcile(&mut second_tx, "personal", "dev")
        .await
        .unwrap();
    second_tx.commit().await.unwrap();
}
