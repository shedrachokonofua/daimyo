//! The CRDs as the chart ships them, and YAML 1.1 safety for their keys and lists.
//!
//! `serde_yaml` writes YAML 1.2, where a key `on:` is the string "on". The
//! YAML 1.1 readers in the delivery path (kubectl server-side apply, some
//! Helm tooling) read it as the boolean `true`, so `machine.states.*.on`
//! reached the apiserver under the key `true` (fixed by hand in e33318c5).
//! Every generator goes through [`quote_yaml11_keys`] so a regeneration
//! cannot lose the quoting again.

use k8s_openapi::apiextensions_apiserver::pkg::apis::apiextensions::v1::CustomResourceDefinition;
use kube::CustomResourceExt;

use crate::crd::{Agent, ConfigBundle, Org, Policy, Project, SandboxClass, Schedule, Workflow};

/// Every Daimyo CRD, in the order the chart and `daimyo-server crds` list them.
pub fn all() -> Vec<CustomResourceDefinition> {
    vec![
        Org::crd(),
        Project::crd(),
        Agent::crd(),
        ConfigBundle::crd(),
        SandboxClass::crd(),
        Workflow::crd(),
        Policy::crd(),
        Schedule::crd(),
    ]
}

/// Plain scalars YAML 1.1 reads as booleans.
const YAML11_BOOLS: [&str; 22] = [
    "y", "Y", "yes", "Yes", "YES", "n", "N", "no", "No", "NO", "true", "True", "TRUE", "false",
    "False", "FALSE", "on", "On", "ON", "off", "Off", "OFF",
];

/// Double-quotes every mapping key of block-style YAML that YAML 1.1 would
/// read as a boolean (`on:` → `"on":`), leaving block scalar content alone.
/// Also protect string list entries such as required field names. Genuine
/// YAML 1.2 booleans in lists must retain their type.
pub fn quote_yaml11_keys(yaml: &str) -> String {
    let mut out = String::with_capacity(yaml.len() + 16);
    // Inside a block scalar (`|`, `>-`, …) started at this indent.
    let mut scalar: Option<usize> = None;
    for line in yaml.split_inclusive('\n') {
        let body = line.trim_end_matches('\n');
        let indent = body.len() - body.trim_start().len();
        if let Some(parent) = scalar {
            if body.trim().is_empty() || indent > parent {
                out.push_str(line);
                continue;
            }
            scalar = None;
        }
        let trimmed = &body[indent..];
        let (dash, rest) = match trimmed.strip_prefix("- ") {
            Some(rest) => ("- ", rest),
            None => ("", trimmed),
        };
        match rest.split_once(':') {
            Some((key, after))
                if (after.is_empty() || after.starts_with(' ')) && YAML11_BOOLS.contains(&key) =>
            {
                out.push_str(&body[..indent]);
                out.push_str(dash);
                out.push('"');
                out.push_str(key);
                out.push_str("\":");
                out.push_str(after);
                out.push_str(&line[body.len()..]);
            }
            None if !dash.is_empty()
                && YAML11_BOOLS.contains(&rest)
                && !matches!(rest, "true" | "True" | "TRUE" | "false" | "False" | "FALSE") =>
            {
                out.push_str(&body[..indent]);
                out.push_str(dash);
                out.push('"');
                out.push_str(rest);
                out.push('"');
                out.push_str(&line[body.len()..]);
            }
            _ => out.push_str(line),
        }
        let end = body.trim_end();
        if ["|", ">", "|-", ">-", "|+", ">+"]
            .iter()
            .any(|marker| end.ends_with(&format!(" {marker}")) || end == *marker)
        {
            scalar = Some(indent);
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::quote_yaml11_keys;

    #[test]
    fn boolean_like_keys_are_quoted_and_nothing_else() {
        let yaml = "on:\n  type: array\noff: 1\n- yes: x\nonly: 2\nkey: on\n\"on\": 3\nn: 1\n";
        assert_eq!(
            quote_yaml11_keys(yaml),
            "\"on\":\n  type: array\n\"off\": 1\n- \"yes\": x\nonly: 2\nkey: on\n\"on\": 3\n\"n\": 1\n"
        );
    }

    #[test]
    fn required_names_survive_yaml11_without_changing_boolean_values_or_prose() {
        let yaml =
            "required:\n- attempts\n- on\nenum:\n- true\n- false\n- off\ndescription: |\n  - on\n";
        assert_eq!(
            quote_yaml11_keys(yaml),
            "required:\n- attempts\n- \"on\"\nenum:\n- true\n- false\n- \"off\"\ndescription: |\n  - on\n"
        );
    }

    #[test]
    fn block_scalar_content_is_left_alone() {
        let yaml = "description: |-\n  on: a line of prose\n  no: neither\non:\n  x: 1\n";
        assert_eq!(
            quote_yaml11_keys(yaml),
            "description: |-\n  on: a line of prose\n  no: neither\n\"on\":\n  x: 1\n"
        );
    }
}
