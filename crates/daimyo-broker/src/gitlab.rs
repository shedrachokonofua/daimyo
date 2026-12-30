//! GitLab REST v4 administration for per-agent users and per-task PATs.

use chrono::NaiveDate;
use daimyo_types::grants::SecretString;
use reqwest::{Method, Response, StatusCode};
use serde::Deserialize;
use serde_json::json;
use url::Url;

use crate::error::{BrokerError, Result};

/// The namespace in which a user receives direct membership.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MemberOf {
    /// A group, including its subgroups and projects.
    Group,
    /// A single project.
    Project,
}

impl MemberOf {
    fn resource(self) -> &'static str {
        match self {
            Self::Group => "groups",
            Self::Project => "projects",
        }
    }
}

/// The result of ensuring a direct membership without changing existing access.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Membership {
    /// Resolved group or project id, suitable for the ownership journal.
    pub gitlab_id: u64,
    /// Only newly added memberships may be recorded as Daimyo-owned.
    pub added: bool,
    /// The existing or newly assigned GitLab access level.
    pub access_level: u8,
}

/// PAT metadata returned by GitLab; never contains the token itself.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
pub struct Pat {
    /// Stable token id used for revocation.
    pub id: u64,
    /// Token label, including `daimyo:<task>` for task-owned PATs.
    pub name: String,
    /// GitLab user that owns this PAT.
    pub user_id: u64,
    /// Whether the PAT is currently usable.
    pub active: bool,
    /// Whether the PAT has already been revoked.
    pub revoked: bool,
}

/// Admin-token client. Its credential is never included in Debug or API errors.
pub struct GitlabAdmin {
    http: reqwest::Client,
    base: Url,
    token: SecretString,
}

impl std::fmt::Debug for GitlabAdmin {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GitlabAdmin")
            .field("base", &self.base)
            .field("token", &"***")
            .finish()
    }
}

#[derive(Deserialize)]
struct Id {
    id: u64,
}

#[derive(Deserialize)]
struct User {
    id: u64,
    username: String,
    #[serde(default)]
    email: Option<String>,
}

#[derive(Clone, Copy, Debug, Deserialize)]
pub(crate) struct Member {
    pub(crate) access_level: u8,
}

#[derive(Deserialize)]
struct CreatedPat {
    id: u64,
    token: String,
}

impl GitlabAdmin {
    /// Uses an instance root (including an optional relative-URL prefix), or
    /// an existing `/api/v4` base, with a server-only administrator token.
    pub fn new(mut base: Url, token: SecretString) -> Self {
        let root = base.path().trim_end_matches('/');
        let api = if root.ends_with("/api/v4") {
            format!("{root}/")
        } else {
            format!("{root}/api/v4/")
        };
        base.set_path(&api);
        base.set_query(None);
        base.set_fragment(None);
        Self {
            http: reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .timeout(std::time::Duration::from_secs(10))
                .build()
                .expect("building GitLab HTTP client"),
            base,
            token,
        }
    }

    fn error(call: &str, reason: impl std::fmt::Display) -> BrokerError {
        BrokerError::Grant(format!("GitLab {call}: {reason}"))
    }

    fn endpoint(&self, segments: &[&str]) -> Result<Url> {
        let mut url = self.base.clone();
        url.path_segments_mut()
            .map_err(|()| Self::error("endpoint", "base URL cannot hold path segments"))?
            .pop_if_empty()
            .extend(segments.iter().copied());
        Ok(url)
    }

    async fn send(
        &self,
        method: Method,
        url: Url,
        body: Option<serde_json::Value>,
        call: &str,
    ) -> Result<Response> {
        let mut request = self
            .http
            .request(method, url)
            .header("PRIVATE-TOKEN", self.token.expose());
        if let Some(body) = body {
            request = request.json(&body);
        }
        // Neither response bodies nor transport errors are safe to render: an
        // upstream may echo a credential, and reqwest errors may contain URLs.
        request
            .send()
            .await
            .map_err(|_| Self::error(call, "request failed"))
    }

    fn success(response: Response, call: &str) -> Result<Response> {
        if response.status().is_success() {
            Ok(response)
        } else {
            Err(Self::error(
                call,
                format_args!("returned {}", response.status()),
            ))
        }
    }

    async fn decode<T: serde::de::DeserializeOwned>(response: Response, call: &str) -> Result<T> {
        Self::success(response, call)?
            .json()
            .await
            .map_err(|_| Self::error(call, "invalid response JSON"))
    }

    async fn find_user(&self, username: &str) -> Result<Option<User>> {
        let mut url = self.endpoint(&["users"])?;
        url.query_pairs_mut().append_pair("username", username);
        let call = "GET users?username";
        let users: Vec<User> =
            Self::decode(self.send(Method::GET, url, None, call).await?, call).await?;
        Ok(users.into_iter().find(|user| user.username == username))
    }

    /// The account an administrator sees, including its private email.
    async fn user(&self, id: u64) -> Result<User> {
        let call = format!("GET users/{id}");
        let response = self
            .send(
                Method::GET,
                self.endpoint(&["users", &id.to_string()])?,
                None,
                &call,
            )
            .await?;
        Self::decode(response, &call).await
    }

    /// Adopts an existing username only when its admin-visible email is the
    /// derived address; any other account is refused by name.
    async fn adopt_user(&self, username: &str, email: &str, id: u64) -> Result<u64> {
        let account = self.user(id).await?;
        if account.username == username && account.email.as_deref() == Some(email) {
            return Ok(id);
        }
        Err(Self::error(
            "GET users/:id",
            format!(
                "GitLab user {username:?} already exists but its email is not the derived agent address; refusing to adopt it"
            ),
        ))
    }

    /// Finds an exact username or creates a confirmed user with a random password.
    /// An existing account is adopted only when `GET /users/:id` reports `email`.
    pub async fn ensure_user(&self, username: &str, name: &str, email: &str) -> Result<u64> {
        if let Some(user) = self.find_user(username).await? {
            return self.adopt_user(username, email, user.id).await;
        }
        let call = "POST users";
        let response = self
            .send(
                Method::POST,
                self.endpoint(&["users"])?,
                Some(json!({
                    "username": username, "name": name, "email": email,
                    "skip_confirmation": true, "force_random_password": true,
                })),
                call,
            )
            .await?;
        if response.status() == StatusCode::CONFLICT
            && let Some(user) = self.find_user(username).await?
        {
            return self.adopt_user(username, email, user.id).await;
        }
        Ok(Self::decode::<Id>(response, call).await?.id)
    }

    /// Resolves a full namespace/project path as one URL-encoded path segment.
    pub async fn resolve_id(&self, kind: MemberOf, path: &str) -> Result<u64> {
        let call = format!("GET {}/:path", kind.resource());
        let response = self
            .send(
                Method::GET,
                self.endpoint(&[kind.resource(), path])?,
                None,
                &call,
            )
            .await?;
        Ok(Self::decode::<Id>(response, &call).await?.id)
    }

    pub(crate) async fn member(
        &self,
        kind: MemberOf,
        id: u64,
        user: u64,
    ) -> Result<Option<Member>> {
        let call = format!("GET {}/{id}/members/{user}", kind.resource());
        let response = self
            .send(
                Method::GET,
                self.endpoint(&[
                    kind.resource(),
                    &id.to_string(),
                    "members",
                    &user.to_string(),
                ])?,
                None,
                &call,
            )
            .await?;
        if response.status() == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        Self::decode(response, &call).await.map(Some)
    }

    /// Adds missing direct access using a known GitLab group/project id.
    /// Existing membership is untouched; callers must use `set_member_level`
    /// only for journaled Daimyo-owned membership.
    pub async fn ensure_member_by_id(
        &self,
        kind: MemberOf,
        id: u64,
        user: u64,
        level: u8,
    ) -> Result<Membership> {
        if let Some(member) = self.member(kind, id, user).await? {
            return Ok(Membership {
                gitlab_id: id,
                added: false,
                access_level: member.access_level,
            });
        }
        let call = format!("POST {}/{id}/members", kind.resource());
        let response = self
            .send(
                Method::POST,
                self.endpoint(&[kind.resource(), &id.to_string(), "members"])?,
                Some(json!({"user_id":user,"access_level":level})),
                &call,
            )
            .await?;
        if response.status() == StatusCode::CONFLICT
            && let Some(member) = self.member(kind, id, user).await?
        {
            return Ok(Membership {
                gitlab_id: id,
                added: false,
                access_level: member.access_level,
            });
        }
        Self::success(response, &call)?;
        Ok(Membership {
            gitlab_id: id,
            added: true,
            access_level: level,
        })
    }

    /// Adds missing direct access. Existing membership is untouched; callers
    /// must use `set_member_level` only for journaled Daimyo-owned membership.
    pub async fn ensure_member(
        &self,
        kind: MemberOf,
        path: &str,
        user: u64,
        level: u8,
    ) -> Result<Membership> {
        let id = self.resolve_id(kind, path).await?;
        self.ensure_member_by_id(kind, id, user, level).await
    }

    /// Changes access only after the caller establishes ownership in its journal.
    pub async fn set_member_level(
        &self,
        kind: MemberOf,
        id: u64,
        user: u64,
        level: u8,
    ) -> Result<()> {
        let call = format!("PUT {}/{id}/members/{user}", kind.resource());
        let response = self
            .send(
                Method::PUT,
                self.endpoint(&[
                    kind.resource(),
                    &id.to_string(),
                    "members",
                    &user.to_string(),
                ])?,
                Some(json!({"access_level":level})),
                &call,
            )
            .await?;
        Self::success(response, &call)?;
        Ok(())
    }

    /// Removes direct membership by path; an already-absent resource succeeds.
    pub async fn remove_member(&self, kind: MemberOf, path: &str, user: u64) -> Result<()> {
        let call = format!("GET {}/:path", kind.resource());
        let response = self
            .send(
                Method::GET,
                self.endpoint(&[kind.resource(), path])?,
                None,
                &call,
            )
            .await?;
        if response.status() == StatusCode::NOT_FOUND {
            return Ok(());
        }
        let id = Self::decode::<Id>(response, &call).await?.id;
        self.remove_member_by_id(kind, id, user).await
    }

    /// Removes journaled membership by stable id, including after a path rename.
    pub async fn remove_member_by_id(&self, kind: MemberOf, id: u64, user: u64) -> Result<()> {
        let call = format!("DELETE {}/{id}/members/{user}", kind.resource());
        let response = self
            .send(
                Method::DELETE,
                self.endpoint(&[
                    kind.resource(),
                    &id.to_string(),
                    "members",
                    &user.to_string(),
                ])?,
                None,
                &call,
            )
            .await?;
        Self::deleted(response, &call)
    }

    /// Creates a per-task token; the returned secret must never enter the journal.
    pub async fn create_pat(
        &self,
        user: u64,
        name: &str,
        scopes: &[&str],
        expires: NaiveDate,
    ) -> Result<(u64, String)> {
        let call = format!("POST users/{user}/personal_access_tokens");
        let response = self
            .send(
                Method::POST,
                self.endpoint(&["users", &user.to_string(), "personal_access_tokens"])?,
                Some(json!({"name":name,"scopes":scopes,"expires_at":expires.to_string()})),
                &call,
            )
            .await?;
        let pat: CreatedPat = Self::decode(response, &call).await?;
        if pat.token.is_empty() {
            return Err(Self::error(&call, "returned an empty token"));
        }
        Ok((pat.id, pat.token))
    }

    /// Revokes a PAT, treating 404 as already revoked.
    pub async fn revoke_pat(&self, id: u64) -> Result<()> {
        let call = format!("DELETE personal_access_tokens/{id}");
        let response = self
            .send(
                Method::DELETE,
                self.endpoint(&["personal_access_tokens", &id.to_string()])?,
                None,
                &call,
            )
            .await?;
        Self::deleted(response, &call)
    }

    fn deleted(response: Response, call: &str) -> Result<()> {
        if response.status() != StatusCode::NOT_FOUND {
            Self::success(response, call)?;
        }
        Ok(())
    }

    /// Lists every page of this user's PAT metadata for orphan-token sweeping.
    pub async fn list_pats(&self, user: u64) -> Result<Vec<Pat>> {
        let call = "GET personal_access_tokens";
        let mut page = 1_u64;
        let mut pats = Vec::new();
        loop {
            let mut url = self.endpoint(&["personal_access_tokens"])?;
            url.query_pairs_mut()
                .append_pair("user_id", &user.to_string())
                .append_pair("revoked", "false")
                .append_pair("per_page", "100")
                .append_pair("page", &page.to_string());
            let response = Self::success(self.send(Method::GET, url, None, call).await?, call)?;
            let next = response
                .headers()
                .get("x-next-page")
                .map(|value| {
                    let value = value
                        .to_str()
                        .map_err(|_| Self::error(call, "invalid pagination header"))?;
                    if value.is_empty() {
                        Ok(None)
                    } else {
                        value
                            .parse::<u64>()
                            .map(Some)
                            .map_err(|_| Self::error(call, "invalid next page"))
                    }
                })
                .transpose()?;
            let batch: Vec<Pat> = Self::decode(response, call).await?;
            let full = batch.len() == 100;
            pats.extend(batch);
            match next {
                Some(None) => break,
                Some(Some(next)) => {
                    if next <= page {
                        return Err(Self::error(call, "non-increasing next page"));
                    }
                    page = next;
                }
                None if full => page += 1,
                None => break,
            }
        }
        Ok(pats)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use wiremock::matchers::{body_json, header, method, path, query_param};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    fn admin(server: &MockServer) -> GitlabAdmin {
        GitlabAdmin::new(
            server.uri().parse().unwrap(),
            SecretString::new("admin-secret"),
        )
    }

    #[tokio::test]
    async fn creates_missing_user_and_reuses_exact_username() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/api/v4/users"))
            .and(query_param("username", "daimyo_o_a"))
            .and(header("PRIVATE-TOKEN", "admin-secret"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!([])))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/api/v4/users"))
            .and(body_json(json!({"username":"daimyo_o_a", "name":"Agent", "email":"a.o@daimyo.invalid", "skip_confirmation":true, "force_random_password":true})))
            .respond_with(ResponseTemplate::new(201).set_body_json(json!({"id":7})))
            .expect(1)
            .mount(&server).await;
        let client = admin(&server);
        assert_eq!(
            client
                .ensure_user("daimyo_o_a", "Agent", "a.o@daimyo.invalid")
                .await
                .unwrap(),
            7
        );
        server.reset().await;
        Mock::given(method("GET"))
            .and(path("/api/v4/users"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(json!([{"id":7,"username":"daimyo_o_a"}])),
            )
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/api/v4/users/7"))
            .respond_with(ResponseTemplate::new(200).set_body_json(
                json!({"id":7,"username":"daimyo_o_a","email":"a.o@daimyo.invalid"}),
            ))
            .expect(1)
            .mount(&server)
            .await;
        assert_eq!(
            client
                .ensure_user("daimyo_o_a", "Agent", "a.o@daimyo.invalid")
                .await
                .unwrap(),
            7
        );
    }

    #[tokio::test]
    async fn refuses_to_adopt_an_existing_user_whose_email_differs() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/api/v4/users"))
            .and(query_param("username", "daimyo_o_a"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(json!([{"id":7,"username":"daimyo_o_a"}])),
            )
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/api/v4/users/7"))
            .respond_with(ResponseTemplate::new(200).set_body_json(
                json!({"id":7,"username":"daimyo_o_a","email":"someone-else@example.test"}),
            ))
            .expect(1)
            .mount(&server)
            .await;
        let err = admin(&server)
            .ensure_user("daimyo_o_a", "Agent", "a.o@daimyo.invalid")
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("daimyo_o_a"), "{err}");
        assert!(err.contains("email"), "{err}");
        assert!(!err.contains("someone-else"), "{err}");
    }

    async fn resolve(server: &MockServer, kind: MemberOf) {
        Mock::given(method("GET"))
            .and(path(format!("/api/v4/{}/so%2Fsub", kind.resource())))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"id":42})))
            .mount(server)
            .await;
    }

    #[tokio::test]
    async fn adds_only_missing_membership_and_reports_ownership() {
        for kind in [MemberOf::Group, MemberOf::Project] {
            let server = MockServer::start().await;
            resolve(&server, kind).await;
            let members = format!("/api/v4/{}/42/members", kind.resource());
            Mock::given(method("GET"))
                .and(path(format!("{members}/7")))
                .respond_with(ResponseTemplate::new(404))
                .mount(&server)
                .await;
            Mock::given(method("POST"))
                .and(path(members))
                .and(body_json(json!({"user_id":7,"access_level":30})))
                .respond_with(ResponseTemplate::new(201))
                .expect(1)
                .mount(&server)
                .await;
            assert_eq!(
                admin(&server)
                    .ensure_member(kind, "so/sub", 7, 30)
                    .await
                    .unwrap(),
                Membership {
                    gitlab_id: 42,
                    added: true,
                    access_level: 30
                }
            );
        }
    }

    #[tokio::test]
    async fn does_not_change_preexisting_membership() {
        let server = MockServer::start().await;
        resolve(&server, MemberOf::Group).await;
        Mock::given(method("GET"))
            .and(path("/api/v4/groups/42/members/7"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"access_level":20})))
            .mount(&server)
            .await;
        assert_eq!(
            admin(&server)
                .ensure_member(MemberOf::Group, "so/sub", 7, 30)
                .await
                .unwrap(),
            Membership {
                gitlab_id: 42,
                added: false,
                access_level: 20
            }
        );
        assert_eq!(server.received_requests().await.unwrap().len(), 2);
    }

    #[tokio::test]
    async fn changes_and_removes_owned_membership_by_id() {
        let server = MockServer::start().await;
        Mock::given(method("PUT"))
            .and(path("/api/v4/projects/42/members/7"))
            .and(body_json(json!({"access_level":20})))
            .respond_with(ResponseTemplate::new(200))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("DELETE"))
            .and(path("/api/v4/projects/42/members/7"))
            .respond_with(ResponseTemplate::new(404))
            .expect(1)
            .mount(&server)
            .await;
        let client = admin(&server);
        client
            .set_member_level(MemberOf::Project, 42, 7, 20)
            .await
            .unwrap();
        client
            .remove_member_by_id(MemberOf::Project, 42, 7)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn creates_pat_and_revokes_idempotently_without_leaking_secrets() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/api/v4/users/7/personal_access_tokens"))
            .and(header("PRIVATE-TOKEN", "admin-secret"))
            .and(body_json(json!({"name":"daimyo:task", "scopes":["write_repository"],"expires_at":"2026-10-25"})))
            .respond_with(ResponseTemplate::new(201).set_body_json(json!({"id":99,"token":"pat-secret"})))
            .expect(1)
            .mount(&server).await;
        Mock::given(method("DELETE"))
            .and(path("/api/v4/personal_access_tokens/99"))
            .respond_with(ResponseTemplate::new(404))
            .expect(1)
            .mount(&server)
            .await;
        let client = admin(&server);
        let pat = client
            .create_pat(
                7,
                "daimyo:task",
                &["write_repository"],
                NaiveDate::from_ymd_opt(2026, 10, 25).unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(pat, (99, "pat-secret".to_owned()));
        client.revoke_pat(99).await.unwrap();
        assert!(!format!("{client:?}").contains("admin-secret"));
    }

    #[tokio::test]
    async fn lists_all_pat_pages_for_user() {
        let server = MockServer::start().await;
        for (page, id, next) in [("1", 99, "2"), ("2", 100, "")] {
            Mock::given(method("GET"))
                .and(path("/api/v4/personal_access_tokens"))
                .and(query_param("user_id", "7"))
                .and(query_param("revoked", "false"))
                .and(query_param("page", page))
                .and(query_param("per_page", "100"))
                .respond_with(ResponseTemplate::new(200).insert_header("x-next-page", next).set_body_json(json!([{"id":id,"name":"daimyo:task","user_id":7,"active":true,"revoked":false}])))
                .expect(1)
                .mount(&server).await;
        }
        let pats = admin(&server).list_pats(7).await.unwrap();
        assert_eq!(pats.iter().map(|pat| pat.id).collect::<Vec<_>>(), [99, 100]);
    }

    #[tokio::test]
    async fn errors_name_call_and_status_but_not_response_secret() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(403).set_body_string("pat-secret admin-secret"))
            .mount(&server)
            .await;
        let err = admin(&server)
            .create_pat(
                7,
                "daimyo:t",
                &["read_repository"],
                NaiveDate::from_ymd_opt(2026, 10, 25).unwrap(),
            )
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("POST users/7/personal_access_tokens"), "{err}");
        assert!(err.contains("403"), "{err}");
        assert!(!err.contains("secret"), "{err}");
    }

    #[tokio::test]
    async fn concurrent_user_creation_reloads_winning_user() {
        let server = MockServer::start().await;
        let calls = std::sync::atomic::AtomicUsize::new(0);
        Mock::given(method("GET"))
            .and(path("/api/v4/users"))
            .respond_with(move |_: &wiremock::Request| {
                let body = if calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
                    json!([])
                } else {
                    json!([{"id":7,"username":"daimyo_o_a"}])
                };
                ResponseTemplate::new(200).set_body_json(body)
            })
            .expect(2)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/api/v4/users"))
            .respond_with(ResponseTemplate::new(409))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/api/v4/users/7"))
            .respond_with(ResponseTemplate::new(200).set_body_json(
                json!({"id":7,"username":"daimyo_o_a","email":"a.o@daimyo.invalid"}),
            ))
            .expect(1)
            .mount(&server)
            .await;
        assert_eq!(
            admin(&server)
                .ensure_user("daimyo_o_a", "Agent", "a.o@daimyo.invalid")
                .await
                .unwrap(),
            7
        );
    }

    #[tokio::test]
    async fn concurrent_membership_addition_does_not_claim_ownership() {
        let server = MockServer::start().await;
        resolve(&server, MemberOf::Group).await;
        let calls = std::sync::atomic::AtomicUsize::new(0);
        Mock::given(method("GET"))
            .and(path("/api/v4/groups/42/members/7"))
            .respond_with(move |_: &wiremock::Request| {
                if calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
                    ResponseTemplate::new(404)
                } else {
                    ResponseTemplate::new(200).set_body_json(json!({"access_level":20}))
                }
            })
            .expect(2)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/api/v4/groups/42/members"))
            .respond_with(ResponseTemplate::new(409))
            .expect(1)
            .mount(&server)
            .await;
        assert_eq!(
            admin(&server)
                .ensure_member(MemberOf::Group, "so/sub", 7, 30)
                .await
                .unwrap(),
            Membership {
                gitlab_id: 42,
                added: false,
                access_level: 20
            }
        );
    }

    #[tokio::test]
    async fn refuses_redirects_instead_of_forwarding_admin_token() {
        let server = MockServer::start().await;
        let destination = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(302).insert_header("location", destination.uri()))
            .mount(&server)
            .await;
        assert!(admin(&server).list_pats(7).await.is_err());
        assert!(destination.received_requests().await.unwrap().is_empty());
    }

    /// A body that stalls after its headers must hit the client's total
    /// request timeout (10s), not hang forever, and the same client must
    /// still serve the next request once the upstream recovers.
    #[tokio::test]
    async fn stalled_response_body_times_out_and_client_recovers() {
        use std::sync::atomic::{AtomicBool, Ordering};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let stall = std::sync::Arc::new(AtomicBool::new(true));
        let server_stall = stall.clone();
        let server = tokio::spawn(async move {
            loop {
                let (mut stream, _) = match listener.accept().await {
                    Ok(accepted) => accepted,
                    Err(_) => return,
                };
                let stall = server_stall.clone();
                tokio::spawn(async move {
                    // Read the request headers (terminated by a blank line).
                    let mut request = Vec::new();
                    let mut byte = [0_u8; 1];
                    while !request.ends_with(b"\r\n\r\n") {
                        match stream.read(&mut byte).await {
                            Ok(0) | Err(_) => return,
                            Ok(_) => request.push(byte[0]),
                        }
                    }
                    if stall.swap(false, Ordering::SeqCst) {
                        // Promise a JSON array, deliver only its opening
                        // byte, then stall the body indefinitely.
                        let _ = stream
                            .write_all(
                                b"HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: 2\r\n\r\n[",
                            )
                            .await;
                        let _ = stream.flush().await;
                        std::future::pending::<()>().await;
                    } else {
                        let _ = stream
                            .write_all(
                                b"HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: 2\r\nconnection: close\r\n\r\n[]",
                            )
                            .await;
                        let _ = stream.flush().await;
                    }
                });
            }
        });

        let client = GitlabAdmin::new(
            format!("http://{addr}").parse().unwrap(),
            SecretString::new("admin-secret"),
        );
        // First request stalls mid-body: the decode must fail via the
        // client timeout (~10s) with the existing sanitized error.
        let started = std::time::Instant::now();
        let err = client.list_pats(7).await.unwrap_err().to_string();
        let elapsed = started.elapsed();
        assert!(
            elapsed >= std::time::Duration::from_secs(9),
            "stalled body failed too early, after {elapsed:?}: {err}"
        );
        assert!(
            elapsed < std::time::Duration::from_secs(30),
            "stalled body was not bounded near the 10s timeout, took {elapsed:?}: {err}"
        );
        assert!(err.contains("GET personal_access_tokens"), "{err}");
        assert!(!err.contains("secret"), "{err}");
        // The same client recovers for the next (healthy) request.
        assert_eq!(client.list_pats(7).await.unwrap(), Vec::<Pat>::new());
        server.abort();
    }
}
