//! Per-org ES256 signing (P4): local PEM keys and OpenBao Transit.

use std::collections::HashMap;
use std::path::Path;

use async_trait::async_trait;
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use daimyo_types::ids::OrgName;
use p256::PublicKey;
use p256::ecdsa::SigningKey;
use p256::elliptic_curve::Generate;
use p256::elliptic_curve::pkcs8::{DecodePrivateKey, DecodePublicKey};
use p256::elliptic_curve::sec1::ToSec1Point;
use secrecy::{ExposeSecret, SecretString};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::error::SignerError;
use crate::jwk::{Es256PublicJwk, Jwks};

/// Signs ES256 JWTs for one org and publishes that org's public keys (§7.2, P4).
#[async_trait]
pub trait Signer: Send + Sync {
    /// The `kid` the signer will put on the next token for `org`.
    async fn kid(&self, org: &OrgName) -> Result<String, SignerError>;

    /// Signs `signing_input` (`base64url(header).base64url(payload)`) for `org`.
    ///
    /// Returns the `kid` and the raw IEEE P1363 signature (`r || s`, 64 bytes).
    async fn sign_es256(
        &self,
        org: &OrgName,
        signing_input: &[u8],
    ) -> Result<(String, Vec<u8>), SignerError>;

    /// The org's current JWKS, including keys still inside the 7 day rotation window.
    async fn jwks(&self, org: &OrgName) -> Result<Value, SignerError>;
}

/// ES256 keys held in memory, one per org, loaded from PEM or generated for tests.
///
/// Orgs created after boot get a key generated on first use: `lookup` fills
/// the map under a lock, so a `local` signer never reports `NoKey` for a
/// well-formed org name.
pub struct LocalSigner {
    keys: std::sync::Mutex<HashMap<String, LocalKey>>,
}

struct LocalKey {
    kid: String,
    signing: SigningKey,
}

impl LocalSigner {
    /// Loads `*.pem` PKCS#8 files from `dir`; the file stem is the org name and the `kid`.
    pub fn from_pem_dir(dir: impl AsRef<Path>) -> Result<Self, SignerError> {
        let mut keys = HashMap::new();
        let entries = std::fs::read_dir(dir.as_ref())
            .map_err(|err| SignerError::KeyMaterial(err.to_string()))?;
        for entry in entries {
            let entry = entry.map_err(|err| SignerError::KeyMaterial(err.to_string()))?;
            let path = entry.path();
            if path.extension().and_then(|ext| ext.to_str()) != Some("pem") {
                continue;
            }
            let org = path
                .file_stem()
                .and_then(|stem| stem.to_str())
                .ok_or_else(|| SignerError::KeyMaterial("pem file name is not utf-8".into()))?
                .to_owned();
            let pem = std::fs::read_to_string(&path)
                .map_err(|err| SignerError::KeyMaterial(err.to_string()))?;
            keys.insert(org.clone(), LocalKey::from_pem(&org, &pem)?);
        }
        Ok(Self {
            keys: std::sync::Mutex::new(keys),
        })
    }

    /// Generates a fresh in-memory key for each org. The `kid` is `local-<org>`.
    pub fn generate(orgs: impl IntoIterator<Item = OrgName>) -> Self {
        let keys = orgs
            .into_iter()
            .map(|org| {
                let name = org.to_string();
                (name.clone(), LocalKey::generate(&format!("local-{name}")))
            })
            .collect();
        Self {
            keys: std::sync::Mutex::new(keys),
        }
    }

    /// The public JWK for `org`, used by tests that verify without HTTP.
    pub fn public_jwk(&self, org: &OrgName) -> Result<Es256PublicJwk, SignerError> {
        let (kid, signing) = self.lookup(org)?;
        Ok(Es256PublicJwk::from_verifying_key(
            kid,
            signing.verifying_key(),
        ))
    }

    /// The `(kid, signing key)` for `org`, generating and storing a fresh key
    /// when the org has none yet — e.g. an org created after boot, which the
    /// startup org list could not have named.
    fn lookup(&self, org: &OrgName) -> Result<(String, SigningKey), SignerError> {
        let mut keys = self
            .keys
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let name = org.to_string();
        let key = keys
            .entry(name.clone())
            .or_insert_with(|| LocalKey::generate(&format!("local-{name}")));
        Ok((key.kid.clone(), key.signing.clone()))
    }
}

impl std::fmt::Debug for LocalSigner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let keys = self
            .keys
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        f.debug_struct("LocalSigner")
            .field("orgs", &keys.keys().collect::<Vec<_>>())
            .finish()
    }
}

impl LocalKey {
    fn from_pem(kid: &str, pem: &str) -> Result<Self, SignerError> {
        let signing = SigningKey::from_pkcs8_pem(pem)
            .map_err(|err| SignerError::KeyMaterial(err.to_string()))?;
        Ok(Self {
            kid: kid.to_owned(),
            signing,
        })
    }

    fn generate(kid: &str) -> Self {
        Self {
            kid: kid.to_owned(),
            signing: SigningKey::generate(),
        }
    }
}

#[async_trait]
impl Signer for LocalSigner {
    async fn kid(&self, org: &OrgName) -> Result<String, SignerError> {
        Ok(self.lookup(org)?.0)
    }

    async fn sign_es256(
        &self,
        org: &OrgName,
        signing_input: &[u8],
    ) -> Result<(String, Vec<u8>), SignerError> {
        let (kid, signing) = self.lookup(org)?;
        let signature: p256::ecdsa::Signature =
            p256::ecdsa::signature::Signer::sign(&signing, signing_input);
        Ok((kid, signature.to_bytes().to_vec()))
    }

    async fn jwks(&self, org: &OrgName) -> Result<Value, SignerError> {
        Ok(Jwks {
            keys: vec![self.public_jwk(org)?],
        }
        .to_value())
    }
}

/// OpenBao Transit signer for key `daimyo-<org>` (§7.2).
///
/// Signing posts to `/v1/transit/sign/daimyo-<org>` with `marshaling_algorithm=jws`.
/// JWKS comes from non-expired versions of `/v1/transit/keys/daimyo-<org>`.
pub struct TransitSigner {
    http: reqwest::Client,
    address: url::Url,
    token: SecretString,
}

impl TransitSigner {
    /// Builds a signer for an OpenBao address. `token` is sent as `X-Vault-Token` and never logged.
    pub fn new(http: reqwest::Client, address: url::Url, token: SecretString) -> Self {
        Self {
            http,
            address,
            token,
        }
    }

    fn key_name(org: &OrgName) -> String {
        format!("daimyo-{org}")
    }

    fn url(&self, path: &str) -> Result<url::Url, SignerError> {
        self.address
            .join(path)
            .map_err(|err| SignerError::Transit(err.to_string()))
    }
}

impl std::fmt::Debug for TransitSigner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TransitSigner")
            .field("address", &self.address.as_str())
            .field("token", &"***")
            .finish()
    }
}

#[async_trait]
impl Signer for TransitSigner {
    async fn kid(&self, org: &OrgName) -> Result<String, SignerError> {
        let value = self.jwks(org).await?;
        let keys = Jwks::from_value(&value)?;
        keys.keys
            .iter()
            .max_by_key(|key| version_of(&key.kid))
            .map(|key| key.kid.clone())
            .ok_or_else(|| SignerError::NoKey(org.to_string()))
    }

    async fn sign_es256(
        &self,
        org: &OrgName,
        signing_input: &[u8],
    ) -> Result<(String, Vec<u8>), SignerError> {
        let path = format!("v1/transit/sign/{}", Self::key_name(org));
        let response = self
            .http
            .post(self.url(&path)?)
            .header("X-Vault-Token", self.token.expose_secret())
            .json(&json!({
                // OpenBao decodes `input` with Go's StdEncoding: standard
                // alphabet, padded. Unpadded input is rejected with a 400.
                "input": base64::engine::general_purpose::STANDARD.encode(signing_input),
                "marshaling_algorithm": "jws",
            }))
            .send()
            .await
            .map_err(|err| SignerError::Transit(err.to_string()))?;
        let status = response.status();
        let body: Value = response
            .json()
            .await
            .map_err(|err| SignerError::Transit(err.to_string()))?;
        if !status.is_success() {
            return Err(SignerError::Transit(format!(
                "transit sign returned {status}"
            )));
        }
        let signature = body
            .pointer("/data/signature")
            .and_then(Value::as_str)
            .ok_or_else(|| SignerError::Transit("transit sign response has no signature".into()))?;
        decode_transit_signature(signature)
    }

    async fn jwks(&self, org: &OrgName) -> Result<Value, SignerError> {
        let path = format!("v1/transit/keys/{}", Self::key_name(org));
        let response = self
            .http
            .get(self.url(&path)?)
            .header("X-Vault-Token", self.token.expose_secret())
            .send()
            .await
            .map_err(|err| SignerError::Transit(err.to_string()))?;
        let status = response.status();
        let body: TransitKeyResponse = response
            .json()
            .await
            .map_err(|err| SignerError::Transit(err.to_string()))?;
        if !status.is_success() {
            return Err(SignerError::Transit(format!(
                "transit keys returned {status}"
            )));
        }
        if body.data.key_type != "ecdsa-p256" {
            return Err(SignerError::Transit(format!(
                "transit key {} is {}, expected ecdsa-p256",
                Self::key_name(org),
                body.data.key_type
            )));
        }
        let mut keys = Vec::new();
        for (version, info) in body.data.keys {
            if info.expired {
                continue;
            }
            let Some(public_key) = info.public_key else {
                continue;
            };
            keys.push(public_key_from_pem(&version, &public_key)?);
        }
        keys.sort_by(|left, right| left.kid.cmp(&right.kid));
        Ok(Jwks { keys }.to_value())
    }
}

#[derive(Debug, Deserialize)]
struct TransitKeyResponse {
    data: TransitKeyData,
}

#[derive(Debug, Deserialize)]
struct TransitKeyData {
    #[serde(rename = "type")]
    key_type: String,
    keys: HashMap<String, TransitKeyVersion>,
}

#[derive(Debug, Deserialize)]
struct TransitKeyVersion {
    #[serde(default)]
    expired: bool,
    public_key: Option<String>,
}

/// Decodes `vault:v<version>:<base64url-r||s>` into `(kid, raw signature)`.
fn decode_transit_signature(signature: &str) -> Result<(String, Vec<u8>), SignerError> {
    let mut parts = signature.split(':');
    match (parts.next(), parts.next(), parts.next(), parts.next()) {
        (Some("vault"), Some(version), Some(encoded), None) if version.starts_with('v') => {
            let raw = URL_SAFE_NO_PAD
                .decode(encoded)
                .or_else(|_| base64::engine::general_purpose::STANDARD.decode(encoded))
                .map_err(|err| SignerError::Transit(err.to_string()))?;
            if raw.len() != 64 {
                return Err(SignerError::Transit(
                    "transit jws signature is not 64 bytes".into(),
                ));
            }
            Ok((version.trim_start_matches('v').to_owned(), raw))
        }
        _ => Err(SignerError::Transit(
            "transit signature is not vault:vN:<bytes>".into(),
        )),
    }
}

fn public_key_from_pem(kid: &str, pem: &str) -> Result<Es256PublicJwk, SignerError> {
    let key = PublicKey::from_public_key_pem(pem)
        .map_err(|err| SignerError::KeyMaterial(err.to_string()))?;
    let point = key.to_sec1_point(false);
    let mut x = [0u8; 32];
    let mut y = [0u8; 32];
    x.copy_from_slice(
        point
            .x()
            .ok_or_else(|| SignerError::KeyMaterial("transit public key has no x".into()))?,
    );
    y.copy_from_slice(
        point
            .y()
            .ok_or_else(|| SignerError::KeyMaterial("transit public key has no y".into()))?,
    );
    Ok(Es256PublicJwk {
        kid: kid.to_owned(),
        x,
        y,
    })
}

/// Transit kids are the key version (`"1"`, `"2"`). Non-numeric kids sort last.
fn version_of(kid: &str) -> u64 {
    kid.parse().unwrap_or(0)
}
