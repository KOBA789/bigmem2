//! Cloudflare Access JWT check, same rules as ~/src/atlas/server/auth.ts: RS256 signature by a key from
//! `${issuer}/cdn-cgi/access/certs` (kid), iss, aud, exp/nbf (60 s skew) and an email claim.
//! The header alone is never trusted: nginx is reachable from the LAN without Access.

use axum::http::{HeaderMap, header};
use jsonwebtoken::jwk::JwkSet;
use jsonwebtoken::{Algorithm, DecodingKey, Validation, decode, decode_header};
use std::collections::HashMap;
use std::time::{Duration, Instant};

pub struct Access {
    issuer: String,
    aud: String,
    keys: tokio::sync::Mutex<(HashMap<String, DecodingKey>, Option<Instant>)>,
    http: reqwest::Client,
}

#[derive(serde::Deserialize)]
struct Claims {
    email: Option<String>,
}

impl Access {
    pub fn new(issuer: String, aud: String) -> Self {
        let http = reqwest::Client::builder().timeout(Duration::from_secs(5)).build().unwrap();
        Access { issuer, aud, keys: Default::default(), http}
    }

    fn token(h: &HeaderMap) -> Option<String> {
        if let Some(t) = h.get("cf-access-jwt-assertion").and_then(|v| v.to_str().ok()) {
            return Some(t.to_string());
        }
        let c = h.get(header::COOKIE)?.to_str().ok()?;
        c.split(';').find_map(|p| p.trim().strip_prefix("CF_Authorization=")).map(str::to_string)
    }

    /// Returns a reason code on failure (never the token itself).
    pub async fn verify(&self, h: &HeaderMap) -> Result<(), &'static str> {
        let t = Self::token(h).ok_or("no_token")?;
        if t.len() > 8192 {
            return Err("malformed");
        }
        let kid = decode_header(&t).map_err(|_| "malformed")?.kid.ok_or("alg")?;
        let key = self.key(&kid).await.ok_or("unknown_kid")?;
        let mut v = Validation::new(Algorithm::RS256);
        v.set_issuer(&[&self.issuer]);
        v.set_audience(&[&self.aud]);
        v.leeway = 60;
        let c = decode::<Claims>(&t, &key, &v).map_err(|_| "invalid")?;
        c.claims.email.filter(|e| !e.is_empty()).map(|_| ()).ok_or("no_email")
    }

    /// kid -> key; refetches the JWKS for an unknown kid at most once a minute.
    async fn key(&self, kid: &str) -> Option<DecodingKey> {
        let mut g = self.keys.lock().await;
        if let Some(k) = g.0.get(kid) {
            return Some(k.clone());
        }
        if g.1.is_some_and(|t| t.elapsed() < Duration::from_secs(60)) {
            return None;
        }
        g.1 = Some(Instant::now());
        let url = format!("{}/cdn-cgi/access/certs", self.issuer);
        let set: JwkSet = self.http.get(url).send().await.ok()?.json().await.ok()?;
        g.0 = set
            .keys
            .iter()
            .filter_map(|j| Some((j.common.key_id.clone()?, DecodingKey::from_jwk(j).ok()?)))
            .collect();
        g.0.get(kid).cloned()
    }
}
