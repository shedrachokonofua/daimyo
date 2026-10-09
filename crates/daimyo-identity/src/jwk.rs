//! ES256 public keys as JWKS documents (§7.2).

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use p256::ecdsa::VerifyingKey;
use serde_json::{Value, json};

use crate::error::SignerError;

/// One ES256 public key ready to publish in a JWKS.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Es256PublicJwk {
    /// Key id placed in the JWT `kid` header.
    pub kid: String,
    /// Uncompressed P-256 x coordinate.
    pub x: [u8; 32],
    /// Uncompressed P-256 y coordinate.
    pub y: [u8; 32],
}

impl Es256PublicJwk {
    /// Builds a JWK from a P-256 verifying key.
    pub fn from_verifying_key(kid: impl Into<String>, key: &VerifyingKey) -> Self {
        let point = key.to_sec1_point(false);
        let mut x = [0u8; 32];
        let mut y = [0u8; 32];
        x.copy_from_slice(point.x().expect("uncompressed point has x"));
        y.copy_from_slice(point.y().expect("uncompressed point has y"));
        Self {
            kid: kid.into(),
            x,
            y,
        }
    }
}

/// A JWKS document containing only ES256 keys.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Jwks {
    /// Keys in publication order.
    pub keys: Vec<Es256PublicJwk>,
}

impl Jwks {
    /// An empty key set.
    pub fn empty() -> Self {
        Self { keys: Vec::new() }
    }

    /// Parses an ES256 JWKS, skipping keys of other types.
    pub fn from_value(value: &Value) -> Result<Self, SignerError> {
        let Some(keys) = value.get("keys").and_then(Value::as_array) else {
            return Err(SignerError::KeyMaterial(
                "jwks document has no keys array".into(),
            ));
        };
        let mut parsed = Vec::new();
        for key in keys {
            if let Some(jwk) = parse_es256(key)? {
                parsed.push(jwk);
            }
        }
        Ok(Self { keys: parsed })
    }

    /// Serializes this key set as a JWKS document.
    pub fn to_value(&self) -> Value {
        json!({
            "keys": self.keys.iter().map(jwk_value).collect::<Vec<_>>()
        })
    }

    /// The key with `kid`, if published.
    pub fn find(&self, kid: &str) -> Option<&Es256PublicJwk> {
        self.keys.iter().find(|key| key.kid == kid)
    }
}

fn parse_es256(value: &Value) -> Result<Option<Es256PublicJwk>, SignerError> {
    let kty = value.get("kty").and_then(Value::as_str);
    let crv = value.get("crv").and_then(Value::as_str);
    if kty != Some("EC") || crv != Some("P-256") {
        return Ok(None);
    }
    let kid = value
        .get("kid")
        .and_then(Value::as_str)
        .ok_or_else(|| SignerError::KeyMaterial("es256 jwk has no kid".into()))?;
    let x = decode_coord(value, "x")?;
    let y = decode_coord(value, "y")?;
    Ok(Some(Es256PublicJwk {
        kid: kid.to_owned(),
        x,
        y,
    }))
}

fn decode_coord(value: &Value, name: &str) -> Result<[u8; 32], SignerError> {
    let text = value
        .get(name)
        .and_then(Value::as_str)
        .ok_or_else(|| SignerError::KeyMaterial(format!("es256 jwk has no {name}")))?;
    let bytes = URL_SAFE_NO_PAD
        .decode(text)
        .map_err(|err| SignerError::KeyMaterial(err.to_string()))?;
    bytes
        .try_into()
        .map_err(|_| SignerError::KeyMaterial(format!("es256 {name} is not 32 bytes")))
}

fn jwk_value(key: &Es256PublicJwk) -> Value {
    json!({
        "kty": "EC",
        "crv": "P-256",
        "alg": "ES256",
        "use": "sig",
        "kid": key.kid,
        "x": b64(&key.x),
        "y": b64(&key.y),
    })
}

fn b64(bytes: &[u8]) -> String {
    URL_SAFE_NO_PAD.encode(bytes)
}
