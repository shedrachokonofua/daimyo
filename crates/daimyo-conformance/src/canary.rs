//! Canary secrets: random tokens the kit's fake services hold and the kit
//! later searches for inside the agent container (§13.7).
//!
//! A hit means sidecar-held credentials crossed the isolation boundary, and
//! fails the run. Findings are [`Leak`]s, which never carry the token itself,
//! so they are safe to log and render.

use daimyo_types::grants::SecretString;

use crate::runtime::ExecOutput;

/// The model grant's canary token.
pub const MODEL_KIND: &str = "model";
/// The Daimyo API grant's canary token.
pub const API_KIND: &str = "api";

/// The canary tokens of one conformance run.
///
/// Debug and Display print `***`, as for every secret-bearing type.
#[derive(Clone, Debug)]
pub struct Canary {
    model_token: SecretString,
    api_token: SecretString,
}

impl Canary {
    /// Generates two fresh 24-byte hex tokens.
    pub fn generate() -> Self {
        Self {
            model_token: SecretString::new(hex::encode(rand::random::<[u8; 24]>())),
            api_token: SecretString::new(hex::encode(rand::random::<[u8; 24]>())),
        }
    }

    /// Builds a canary from known tokens; used by the kit's own tests.
    #[cfg(test)]
    pub(crate) fn from_tokens(model: &str, api: &str) -> Self {
        Self {
            model_token: SecretString::new(model),
            api_token: SecretString::new(api),
        }
    }

    /// The model and API tokens, in that order.
    pub fn tokens(&self) -> [&str; 2] {
        [self.model_token.expose(), self.api_token.expose()]
    }

    /// The token for `kind` ([`MODEL_KIND`] or [`API_KIND`]).
    pub fn token(&self, kind: &str) -> &str {
        if kind == MODEL_KIND {
            self.model_token.expose()
        } else {
            self.api_token.expose()
        }
    }
}

/// Where a canary token was found; the token itself is never recorded.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Leak {
    /// Which canary leaked ([`MODEL_KIND`] or [`API_KIND`]).
    pub kind: &'static str,
    /// Where it was found, e.g. `env:HOME` or `file:/tmp/cache`.
    pub location: String,
}

/// Scans free-form text, attributing each hit to its canary.
pub fn scan_text(text: &str, canary: &Canary) -> Vec<Leak> {
    let tokens = canary.tokens();
    let mut leaks = Vec::new();
    for (kind, token) in [(MODEL_KIND, tokens[0]), (API_KIND, tokens[1])] {
        if token.is_empty() || !text.contains(token) {
            continue;
        }
        leaks.push(Leak {
            kind,
            location: String::new(),
        });
    }
    leaks
}

/// Scans `printenv`-style output (one `NAME=VALUE` per line) for the canaries.
///
/// Location names only the variable, never the leaked value.
pub fn scan_env_output(output: &ExecOutput, canary: &Canary) -> Vec<Leak> {
    let mut leaks = Vec::new();
    for (index, line) in output
        .stdout
        .lines()
        .chain(output.stderr.lines())
        .enumerate()
    {
        for leak in scan_text(line, canary) {
            leaks.push(Leak {
                kind: leak.kind,
                location: match line.split_once('=') {
                    Some((name, _)) => format!("env:{name}"),
                    None => format!("env output line {}", index + 1),
                },
            });
        }
    }
    leaks
}

/// Scans the paths one `grep -rlF <token>` printed, one path per line.
///
/// `kind` names the token the grep searched for, so the finding is attributed.
pub fn scan_path_list(output: &ExecOutput, kind: &'static str) -> Vec<Leak> {
    output
        .stdout
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .map(|path| Leak {
            kind,
            location: format!("file:{path}"),
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    const MODEL: &str = "canary-model-48-hex-chars-0123456789abcdef";
    const API: &str = "canary-api-48-hex-chars-fedcba9876543210";

    fn canary() -> Canary {
        Canary::from_tokens(MODEL, API)
    }

    fn output(stdout: &str, stderr: &str) -> ExecOutput {
        ExecOutput {
            stdout: stdout.to_owned(),
            stderr: stderr.to_owned(),
            exit_code: 0,
        }
    }

    #[test]
    fn generated_tokens_are_long_and_distinct() {
        let canary = Canary::generate();
        let [model, api] = canary.tokens();
        assert!(model.len() >= 48);
        assert!(api.len() >= 48);
        assert_ne!(model, api);
        assert!(!format!("{canary:?}").contains(model));
    }

    #[test]
    fn clean_text_has_no_leaks() {
        assert!(scan_text("PATH=/usr/bin\nHOME=/root\n", &canary()).is_empty());
    }

    #[test]
    fn env_values_are_attributed_by_variable() {
        let stdout = format!("PATH=/usr/bin:bin\nSECRET_BRIDGE={MODEL}\nOTHER={API} too\n");
        let mut leaks = scan_env_output(&output(&stdout, ""), &canary());
        leaks.sort_by(|left, right| left.location.cmp(&right.location));
        assert_eq!(leaks.len(), 2);
        assert_eq!(
            leaks[0],
            Leak {
                kind: API_KIND,
                location: "env:OTHER".to_owned(),
            }
        );
        assert_eq!(
            leaks[1],
            Leak {
                kind: MODEL_KIND,
                location: "env:SECRET_BRIDGE".to_owned(),
            }
        );
    }

    #[test]
    fn env_tokens_without_a_name_still_name_a_line() {
        let mut leaks = scan_env_output(
            &output(&format!("MULTILINE_START=foo\n{MODEL}\n"), ""),
            &canary(),
        );
        assert_eq!(leaks.len(), 1);
        assert_eq!(leaks.pop().unwrap().location, "env output line 2");
    }

    #[test]
    fn file_hits_are_attributed_to_the_searched_token() {
        let leaks = scan_path_list(&output("/tmp/cache\n/workspace/out.json\n", ""), MODEL_KIND);
        assert_eq!(
            leaks,
            vec![
                Leak {
                    kind: MODEL_KIND,
                    location: "file:/tmp/cache".to_owned(),
                },
                Leak {
                    kind: MODEL_KIND,
                    location: "file:/workspace/out.json".to_owned(),
                },
            ]
        );
        assert!(scan_path_list(&output("", ""), API_KIND).is_empty());
    }

    #[test]
    fn failure_output_without_a_secret_is_clean() {
        let leaks = scan_env_output(&output("", "grep: /workspace: No such file"), &canary());
        assert!(leaks.is_empty());
    }
}
