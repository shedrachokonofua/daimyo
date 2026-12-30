//! Grant-derived task-network policy (#44). Only URLs dialled by the
//! workload belong here. Credential issuers and machine calls run elsewhere.
use daimyo_types::crd::{EgressProtocol, GrantSpec, SandboxClassSpec};
use serde_json::{Value, json};
use std::{collections::BTreeSet, net::IpAddr};
use url::Url;

mod reconcile;
pub use reconcile::check_placement;
pub(crate) use reconcile::{agent, class, remove};

/// Trusted installation configuration. The operator confirms Cilium
/// enforcement, removal of additive allows and upstream authentication.
#[derive(Clone, Debug)]
pub struct Config {
    /// Manage CNPs in the task namespaces.
    pub enabled: bool,
    /// Installation has verified enforcement and upstream authentication.
    pub enforcement_confirmed: bool,
    /// Broker API route.
    pub api: Url,
    /// Model inference gateway (LiteLLM).
    pub model: Url,
    /// Optional model gateway for `model.gateway: true` grants.
    pub model_gateway: Option<Url>,
    /// Default Git server, overridden by org.git.baseUrl.
    pub git: Url,
    /// S3 endpoint used by S3 and journal grants.
    pub storage: Url,
    /// Kubernetes grant endpoint.
    pub kubernetes: Url,
    /// Swarm-only Git proxy, if enabled.
    pub git_proxy: Option<Url>,
}

#[derive(Debug, Eq, PartialEq, Ord, PartialOrd)]
enum Destination {
    Service(String, String),
    Ip(String),
    Name(String),
    ApiServer,
}

fn destination(raw: &str) -> Result<Destination, String> {
    let parse_ip = |ip: IpAddr, prefix: u8| {
        let bits = if ip.is_ipv4() { 32 } else { 128 };
        if prefix > bits {
            return Err("invalid IP prefix".to_owned());
        }
        let addr = match ip {
            IpAddr::V4(v) => u128::from(u32::from(v)),
            IpAddr::V6(v) => u128::from(v),
        };
        if addr.trailing_zeros() < u32::from(bits - prefix) {
            return Err("CIDR contains host bits".into());
        }
        Ok(Destination::Ip(format!("{ip}/{prefix}")))
    };
    if let Some((ip, n)) = raw.split_once('/') {
        return parse_ip(
            ip.parse().map_err(|_| "invalid CIDR")?,
            n.parse().map_err(|_| "invalid prefix")?,
        );
    }
    if let Ok(ip) = raw.parse::<IpAddr>() {
        return parse_ip(ip, if ip.is_ipv4() { 32 } else { 128 });
    }
    let host = raw.strip_suffix('.').unwrap_or(raw).to_ascii_lowercase();
    let parts = host.split('.').collect::<Vec<_>>();
    if parts.len() < 2
        || host.len() > 253
        || parts.iter().all(|s| s.bytes().all(|b| b.is_ascii_digit()))
        || parts.iter().any(|s| {
            s.is_empty()
                || s.len() > 63
                || s.starts_with('-')
                || s.ends_with('-')
                || !s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
        })
    {
        return Err("expected exact DNS name, IP or CIDR".into());
    }
    match parts.as_slice() {
        [name, ns, "svc"] | [name, ns, "svc", "cluster", "local"] => {
            Ok(Destination::Service(name.to_string(), ns.to_string()))
        }
        [.., "svc"] | [.., "cluster", "local"] => Err("expected service.namespace.svc".into()),
        _ => Ok(Destination::Name(host)),
    }
}

#[derive(Default)]
struct Rules(BTreeSet<(Destination, u16, &'static str)>);
impl Rules {
    fn url(&mut self, url: &Url) -> Result<(), String> {
        if !matches!(url.scheme(), "http" | "https" | "ws" | "wss") {
            return Err("unsupported upstream scheme".into());
        }
        let host = match url.host().ok_or("missing upstream host")? {
            url::Host::Domain(name) => name.to_owned(),
            h => h.to_string().trim_matches(['[', ']']).to_owned(),
        };
        let target =
            if host == "kubernetes.default.svc" || host == "kubernetes.default.svc.cluster.local" {
                Destination::ApiServer
            } else {
                destination(&host)?
            };
        self.add(
            target,
            url.port_or_known_default().ok_or("missing port")?,
            "TCP",
        )
    }

    fn add(&mut self, dest: Destination, port: u16, proto: &'static str) -> Result<(), String> {
        if port == 0 {
            return Err("port must be positive".into());
        }
        self.0.insert((dest, port, proto));
        Ok(())
    }

    fn render(self) -> Vec<Value> {
        self.0.into_iter().map(|(dst, port, protocol)| {
            let mut rule = match dst {
                Destination::Service(service_name, namespace) => json!({
                    "toServices": [{"k8sService": {"serviceName": service_name, "namespace": namespace}}]
                }),
                Destination::Name(host) => json!({"toFQDNs": [{"matchName": host}]}),
                Destination::Ip(network) => json!({"toCIDR": [network]}),
                Destination::ApiServer => json!({"toEntities": ["kube-apiserver"]}),
            };
            rule["toPorts"] = json!([{"ports": [{"port": port.to_string(), "protocol": protocol}]}]);
            rule
        }).collect()
    }
}

fn policy(org: &str, label: &str, name: &str, rules: Rules) -> Value {
    let mut egress = vec![json!({
        "toEndpoints":[{"matchLabels":{"k8s:io.kubernetes.pod.namespace":"kube-system","k8s:k8s-app":"kube-dns"}}],
        "toPorts":[{"ports":[{"port":"53","protocol":"UDP"},{"port":"53","protocol":"TCP"}],
                    "rules":{"dns":[{"matchPattern":"*"}]}}]
    })];
    egress.extend(rules.render());
    let mut selector =
        json!({"matchLabels":{"daimyo.shdr.ch/org":org,(format!("daimyo.shdr.ch/{label}")):name}});
    if label == "agent" {
        selector["matchExpressions"] = json!([{"key":"daimyo.shdr.ch/sandbox","operator":"DoesNotExist"},
            {"key":"daimyo.shdr.ch/sandbox-class","operator":"DoesNotExist"}]);
    }
    json!({"endpointSelector":selector,"egress":egress})
}

#[derive(Default)]
struct Plan {
    revisions: BTreeSet<String>,
    unauthenticated: BTreeSet<String>,
    rules: Rules,
}

impl Plan {
    fn inspect_auth(&mut self, id: &str, grants: &[GrantSpec]) {
        for g in grants {
            if g.http.as_ref().is_some_and(|h| h.auth.is_none())
                || g.mcp.as_ref().is_some_and(|m| m.auth.is_none())
            {
                self.unauthenticated.insert(format!("{id}/{}", g.name));
            }
        }
    }

    fn include(
        &mut self,
        config: Option<&Config>,
        id: &str,
        grants: &[GrantSpec],
        journal: bool,
    ) -> Result<(), String> {
        self.revisions.insert(id.into());
        self.inspect_auth(id, grants);
        let Some(config) = config else { return Ok(()) };
        self.rules.url(&config.api)?;
        if journal {
            self.rules.url(&config.storage)?;
        }
        for g in grants {
            if let Some(http) = &g.http {
                self.rules.url(&http.base_url)?;
            }
            if let Some(mcp) = &g.mcp {
                self.rules.url(&mcp.url)?;
            }
            if g.git.is_some() {
                self.rules.url(&config.git)?;
            }
            if let Some(model) = &g.model {
                if model.gateway {
                    let gateway = config.model_gateway.as_ref().ok_or_else(|| {
                        format!(
                            "revision {id} grant {} enables gateway mode, but no model gateway is configured",
                            g.name
                        )
                    })?;
                    self.rules.url(gateway)?;
                } else {
                    self.rules.url(&config.model)?;
                }
            }
            if g.s3.is_some() {
                self.rules.url(&config.storage)?;
            }
            if g.kubernetes.is_some() {
                self.rules.url(&config.kubernetes)?;
            }
            // The tunnel client dials the authenticated gateway, never the forwarded ports.
            if let Some(tunnel) = &g.tunnel {
                self.rules.url(&tunnel.url)?;
            }
        }
        Ok(())
    }
}

fn sandbox_rules(spec: &SandboxClassSpec) -> Result<Rules, String> {
    let mut rules = Rules::default();
    if spec.egress.len() > 128 {
        return Err("at most 128 sandbox destinations".into());
    }
    for entry in &spec.egress {
        let proto = match entry.protocol {
            EgressProtocol::Tcp => "TCP",
            EgressProtocol::Udp => "UDP",
        };
        rules.add(destination(&entry.destination)?, entry.port, proto)?;
    }
    Ok(rules)
}

pub(crate) fn validate_class(spec: &SandboxClassSpec) -> Result<(), String> {
    sandbox_rules(spec).map(drop)
}

fn sandbox(
    org: &str,
    name: &str,
    spec: &SandboxClassSpec,
    proxy: Option<&Url>,
) -> Result<Vec<Value>, String> {
    let base = policy(org, "sandbox-class", name, sandbox_rules(spec)?);
    let mut specs = Vec::new();
    if spec.swarm.is_some()
        && let Some(url) = proxy
    {
        let mut rules = Rules::default();
        rules.url(url)?;
        let mut selector = base["endpointSelector"].clone();
        selector["matchLabels"]["daimyo.shdr.ch/swarm-sandbox"] = json!("true");
        specs.push(json!({"endpointSelector":selector,"egress":rules.render()}));
    }
    specs.push(base);
    Ok(specs)
}

#[cfg(test)]
mod tests {
    use super::*;

    pub(super) fn config() -> Config {
        Config {
            enabled: true,
            enforcement_confirmed: true,
            api: Url::parse("http://daimyo-api.system.svc:8080").unwrap(),
            model: Url::parse("https://litellm.example.org").unwrap(),
            model_gateway: Some(Url::parse("https://gateway.example.org/v1").unwrap()),
            storage: Url::parse("http://10.23.0.1:9000").unwrap(),
            git: Url::parse("https://gitlab.example.org:8443").unwrap(),
            kubernetes: Url::parse("https://kubernetes.default.svc").unwrap(),
            git_proxy: Some(Url::parse("http://git.system.svc:8082/v1/git").unwrap()),
        }
    }

    #[test]
    fn deterministic_union_keeps_direct_destinations_and_flags_bypass() {
        let cfg = config();
        let first: Vec<GrantSpec> = serde_json::from_value(json!([
            {"name":"web","http":{"baseUrl":"https://api.example.org/v1","pathPrefixes":["/"]}},
            {"name":"tools","mcp":{"url":"http://tools.team.svc.cluster.local:9001/mcp"}},
            {"name":"git","git":{"repo":"team/app","access":"read"}},
            {"name":"model","model":{"models":["default"]}}
        ]))
        .unwrap();
        let second: Vec<GrantSpec> = serde_json::from_value(json!([
            {"name":"s3","s3":{"prefixes":[]}},
            {"name":"api","kubernetes":{"serviceAccount":"reader"}},
            {"name":"tunnel","tunnel":{"url":"wss://tunnel.example.net:9443/ws","ports":[22],"auth":{"taskToken":{"audience":"test"}}}},
            {"name":"secure","http":{"baseUrl":"http://[2001:db8::1]:9090","pathPrefixes":["/"],"auth":{"taskToken":{"audience":"x"}}}}
        ])).unwrap();
        let mut a = Plan::default();
        a.include(Some(&cfg), "r-1", &first, false).unwrap();
        a.include(Some(&cfg), "r-2", &second, false).unwrap();
        let mut b = Plan::default();
        b.include(Some(&cfg), "r-2", &second, false).unwrap();
        assert!(b.unauthenticated.is_empty());
        b.include(Some(&cfg), "r-1", &first, false).unwrap();
        assert_eq!(
            a.unauthenticated,
            BTreeSet::from(["r-1/web".into(), "r-1/tools".into()])
        );
        assert_eq!(a.rules.0, b.rules.0);
        insta::assert_json_snapshot!("agent_policy", policy("qa", "agent", "builder", a.rules));
    }

    #[test]
    fn model_egress_follows_grant_gateway_mode_and_unions_concurrent_revisions() {
        let cfg = config();
        let litellm_only: Vec<GrantSpec> = serde_json::from_value(json!([
            {"name":"llm","model":{"models":["default"]}}
        ]))
        .unwrap();
        let gateway_only: Vec<GrantSpec> = serde_json::from_value(json!([
            {"name":"gw","model":{"models":["default"],"gateway":true,"budgetUsd":5.0}}
        ]))
        .unwrap();

        let mut litellm_plan = Plan::default();
        litellm_plan
            .include(Some(&cfg), "r-1", &litellm_only, false)
            .unwrap();
        let litellm_json = serde_json::to_string(&litellm_plan.rules.render()).unwrap();
        assert!(
            litellm_json.contains("litellm.example.org"),
            "{litellm_json}"
        );
        assert!(
            !litellm_json.contains("gateway.example.org"),
            "{litellm_json}"
        );

        let mut gw_plan = Plan::default();
        gw_plan
            .include(Some(&cfg), "r-2", &gateway_only, false)
            .unwrap();
        let gw_json = serde_json::to_string(&gw_plan.rules.render()).unwrap();
        assert!(gw_json.contains("gateway.example.org"), "{gw_json}");
        assert!(!gw_json.contains("litellm.example.org"), "{gw_json}");

        let mut both = Plan::default();
        both.include(Some(&cfg), "r-1", &litellm_only, false)
            .unwrap();
        both.include(Some(&cfg), "r-2", &gateway_only, false)
            .unwrap();
        let both_json = serde_json::to_string(&both.rules.render()).unwrap();
        assert!(both_json.contains("litellm.example.org"), "{both_json}");
        assert!(both_json.contains("gateway.example.org"), "{both_json}");

        let mut no_gw_cfg = cfg;
        no_gw_cfg.model_gateway = None;
        let err = Plan::default()
            .include(Some(&no_gw_cfg), "r-2", &gateway_only, false)
            .unwrap_err();
        assert!(err.contains("no model gateway is configured"), "{err}");
    }

    #[test]
    fn empty_grants_admit_only_dns_and_api_unless_journal_is_minted() {
        let mut p = Plan::default();
        p.include(Some(&config()), "r-1", &[], false).unwrap();
        assert_eq!(p.rules.0.len(), 1);
        p.include(Some(&config()), "r-2", &[], true).unwrap();
        assert_eq!(p.rules.0.len(), 2);
    }

    #[test]
    fn sandbox_defaults_are_isolated_and_git_is_swarm_only() {
        let mut spec: SandboxClassSpec = serde_json::from_value(json!({
            "image":"example", "resources":{"cpu":"1","memory":"1Gi","workspace":"4Gi"},
            "defaultTtl":"1h","maxTtl":"1h"
        }))
        .unwrap();
        let cfg = config();
        let proxy = cfg.git_proxy.as_ref();
        let plain = sandbox("qa", "shell", &spec, proxy).unwrap();
        assert_eq!(plain.len(), 1);
        assert_eq!(plain[0]["egress"].as_array().unwrap().len(), 1);
        spec.swarm = Some(serde_json::from_value(json!({})).unwrap());
        assert_eq!(plain, sandbox("qa", "shell", &spec, None).unwrap());
        spec.egress = serde_json::from_value(json!([
            {"destination":"cache.build.svc","port":5000},
            {"destination":"10.4.0.0/16","port":123,"protocol":"UDP"},
            {"destination":"registry.example.org","port":443}
        ]))
        .unwrap();
        insta::assert_json_snapshot!(
            "sandbox_policy",
            sandbox("qa", "shell", &spec, proxy).unwrap()
        );
        for invalid in [
            "*",
            "*.evil.test",
            "https://a.test",
            "10.0.0.1/24",
            "::/129",
            "a.svc",
            "bad..test",
            "0.0.0.999",
        ] {
            assert!(destination(invalid).is_err(), "{invalid}");
        }
        spec.egress[0].port = 0;
        assert!(validate_class(&spec).is_err());
    }
}
