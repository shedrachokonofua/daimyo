//! Per-object decoding of watched and listed CRs.
//!
//! A typed `Api<K>` decodes a whole list page or watch event as `K`: one
//! object the CRD schema admits but the controller's types reject fails the
//! page, the watcher retries it forever, and every other object of the kind
//! goes unreconciled. [`Watched<K>`] decodes each object on its own and keeps
//! an undecodable one as [`Watched::Invalid`] with its metadata, status and
//! decode error, so the controller reports it and moves on.
use std::borrow::Cow;

use k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta;
use kube::Resource;
use kube::core::DynamicResourceScope;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Deserializer};
use serde_json::Value;

use daimyo_types::crd::Status;

/// One object of kind `K`, decoded on its own.
#[derive(Clone, Debug)]
#[allow(
    clippy::large_enum_variant,
    reason = "almost every object is valid; boxing it would allocate per event"
)]
pub enum Watched<K> {
    /// The object decodes as `K`.
    Valid(K),
    /// The object does not decode as `K`.
    Invalid(Invalid),
}

/// What is known of an object that does not decode as its kind.
#[derive(Clone, Debug)]
pub struct Invalid {
    /// The object's metadata (empty when even that does not decode).
    pub metadata: ObjectMeta,
    /// The object's status, when it decodes.
    pub status: Option<Status>,
    /// Why the object does not decode.
    pub error: String,
}

impl<K: DeserializeOwned> Watched<K> {
    /// Decodes `value` as `K`, keeping it as [`Watched::Invalid`] if it is
    /// not one. Never fails, so one object cannot fail a list or watch.
    pub fn decode(value: &Value) -> Self {
        match K::deserialize(value) {
            Ok(object) => Self::Valid(object),
            Err(error) => Self::Invalid(Invalid {
                metadata: value
                    .get("metadata")
                    .and_then(|metadata| ObjectMeta::deserialize(metadata).ok())
                    .unwrap_or_default(),
                status: value
                    .get("status")
                    .and_then(|status| Status::deserialize(status).ok()),
                error: error.to_string(),
            }),
        }
    }
}

impl<'de, K: DeserializeOwned> Deserialize<'de> for Watched<K> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Ok(Self::decode(&Value::deserialize(deserializer)?))
    }
}

/// `K`'s resource, with a dynamic scope so one `Api::namespaced_with` serves
/// cluster-scoped and namespaced kinds alike.
impl<K: Resource<DynamicType = ()>> Resource for Watched<K> {
    type DynamicType = ();
    type Scope = DynamicResourceScope;

    fn kind(dt: &()) -> Cow<'_, str> {
        K::kind(dt)
    }

    fn group(dt: &()) -> Cow<'_, str> {
        K::group(dt)
    }

    fn version(dt: &()) -> Cow<'_, str> {
        K::version(dt)
    }

    fn api_version(dt: &()) -> Cow<'_, str> {
        K::api_version(dt)
    }

    fn plural(dt: &()) -> Cow<'_, str> {
        K::plural(dt)
    }

    fn meta(&self) -> &ObjectMeta {
        match self {
            Self::Valid(object) => object.meta(),
            Self::Invalid(invalid) => &invalid.metadata,
        }
    }

    fn meta_mut(&mut self) -> &mut ObjectMeta {
        match self {
            Self::Valid(object) => object.meta_mut(),
            Self::Invalid(invalid) => &mut invalid.metadata,
        }
    }
}

#[cfg(test)]
mod tests {
    use daimyo_types::crd::{Agent, RevisionRef};
    use kube::core::{ObjectList, WatchEvent};
    use serde_json::{Value, json};

    use super::Watched;

    fn agent(name: &str, revision: Value) -> Value {
        json!({
            "apiVersion": "daimyo.shdr.ch/v1alpha1",
            "kind": "Agent",
            "metadata": {"name": name, "namespace": "org-seven30", "resourceVersion": "7"},
            "spec": {"project": "marrow", "endpoints": {"stable": {"revision": revision}}},
            "status": {"conditions": []},
        })
    }

    fn list(items: Vec<Value>) -> Value {
        json!({
            "apiVersion": "daimyo.shdr.ch/v1alpha1",
            "kind": "AgentList",
            "metadata": {"resourceVersion": "9"},
            "items": items,
        })
    }

    #[test]
    fn one_undecodable_agent_does_not_fail_the_list() {
        let page = list(vec![
            agent("one", json!("latest")),
            agent("bad", json!({"newest": true})),
            agent("two", json!("r-2")),
        ]);
        assert!(
            serde_json::from_value::<ObjectList<Agent>>(page.clone()).is_err(),
            "a typed list fails on the undecodable agent"
        );
        let decoded: ObjectList<Watched<Agent>> =
            serde_json::from_value(page).expect("the list decodes");
        let mut valid = Vec::new();
        let mut invalid = Vec::new();
        for item in decoded.items {
            match item {
                Watched::Valid(agent) => valid.push(agent),
                Watched::Invalid(object) => invalid.push(object),
            }
        }
        assert_eq!(
            valid
                .iter()
                .map(|agent| agent.metadata.name.as_deref().unwrap())
                .collect::<Vec<_>>(),
            ["one", "two"]
        );
        assert_eq!(
            valid[1].spec.endpoints["stable"].revision,
            RevisionRef::Pinned("r-2".parse().unwrap())
        );
        let [bad] = invalid.as_slice() else {
            panic!("one invalid agent, got {invalid:?}")
        };
        assert_eq!(bad.metadata.name.as_deref(), Some("bad"));
        assert_eq!(bad.metadata.namespace.as_deref(), Some("org-seven30"));
        assert_eq!(bad.metadata.resource_version.as_deref(), Some("7"));
        assert!(bad.status.is_some());
        assert!(bad.error.contains("newest"), "{}", bad.error);
    }

    #[test]
    fn an_undecodable_watch_event_keeps_its_metadata() {
        let event = json!({"type": "MODIFIED", "object": agent("bad", json!(42))});
        let decoded: WatchEvent<Watched<Agent>> =
            serde_json::from_value(event).expect("the event decodes");
        let WatchEvent::Modified(Watched::Invalid(bad)) = decoded else {
            panic!("expected an invalid modified agent, got {decoded:?}")
        };
        assert_eq!(bad.metadata.name.as_deref(), Some("bad"));
    }
}
