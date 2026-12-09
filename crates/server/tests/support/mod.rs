//! What the server's tests share: signed tokens, the API on the memory stores, registrations.

use std::sync::Arc;

use base64::Engine as _;
use jsonwebtoken::jwk::JwkSet;
use jsonwebtoken::{EncodingKey, Header};
use secrecy::{SecretSlice, SecretString};
use tabula_archive::AesKeyRing;
use tabula_core::{BlobStores, Clock, TaskClass};
use tabula_proto::task::v1 as pb;
use tabula_server::{
    GrantKey, JwtAuthenticator, JwtPolicy, Principal, Scope, Scopes, StaticJwks, TaskApi,
    TaskApiConfig, TaskApiParts,
};
use tabula_testkit::memory::{MemoryBlobStore, MemoryStore};
use time::OffsetDateTime;
use tonic::Request;

pub(crate) const ISSUER: &str = "https://kubernetes.default.svc";
pub(crate) const KEY_PEM: &str = "-----BEGIN PRIVATE KEY-----
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgrAJ+gvF3IDMqMkCS
7elalZB7N4wOB8qIY6EaIVLx4SChRANCAATAyNgvNoorhwg1QyWp/gii7buMg9mc
u9swYD+TUZPovsyQ55ZRlwcZOfQRzXe9p0qTWY+hs7NApfmVomI6kvAF
-----END PRIVATE KEY-----
";
pub(crate) const BILLING: &str = "system:serviceaccount:billing:worker";

pub(crate) struct Wall;

impl Clock for Wall {
    fn now(&self) -> OffsetDateTime {
        OffsetDateTime::now_utc()
    }
}

pub(crate) fn jwks() -> JwkSet {
    serde_json::from_value(serde_json::json!({ "keys": [{
        "kty": "EC", "crv": "P-256", "kid": "k1", "alg": "ES256", "use": "sig",
        "x": "wMjYLzaKK4cINUMlqf4Iou27jIPZnLvbMGA_k1GT6L4",
        "y": "zJDnllGXBxk59BHNd72nSpNZj6Gzs0Cl-ZWiYjqS8AU",
    }]}))
    .expect("a key set")
}

pub(crate) fn token(sub: &str, aud: &str) -> String {
    let mut header = Header::new(jsonwebtoken::Algorithm::ES256);
    header.kid = Some("k1".to_owned());
    let exp = OffsetDateTime::now_utc().unix_timestamp() + 600;
    let claims = serde_json::json!({ "iss": ISSUER, "aud": aud, "sub": sub, "exp": exp });
    let key = EncodingKey::from_ec_pem(KEY_PEM.as_bytes()).expect("a signing key");
    jsonwebtoken::encode(&header, &claims, &key).expect("signed")
}

pub(crate) fn call<T>(sub: &str, body: T) -> Request<T> {
    let mut request = Request::new(body);
    let value = format!("Bearer {}", token(sub, "tabula"));
    request
        .metadata_mut()
        .insert("authorization", value.parse().expect("metadata"));
    request
}

pub(crate) fn key_ring() -> Arc<AesKeyRing> {
    let key: Vec<u8> = (0..32).collect();
    let key = SecretString::from(base64::engine::general_purpose::STANDARD.encode(key));
    Arc::new(AesKeyRing::from_base64("test", [("test", &key)]).expect("ring"))
}

pub(crate) struct Fixture {
    pub(crate) api: TaskApi,
    pub(crate) store: Arc<MemoryStore>,
    pub(crate) blobs: Arc<MemoryBlobStore>,
    pub(crate) keys: Arc<AesKeyRing>,
}

pub(crate) fn fixture() -> Fixture {
    let store = Arc::new(MemoryStore::default());
    let blobs = Arc::new(MemoryBlobStore::new());
    let keys = key_ring();
    let scopes = Scopes::new([
        (Principal::new(BILLING), Scope::new(["orders"])),
        (
            Principal::new("system:serviceaccount:crm:worker"),
            Scope::new(["contacts"]),
        ),
    ]);
    let api = TaskApi::new(
        TaskApiParts {
            jobs: store.clone(),
            catalog: store.clone(),
            restrictions: store.clone(),
            blobs: BlobStores::single(blobs.clone()),
            keys: keys.clone(),
            auth: Arc::new(JwtAuthenticator::new(
                JwtPolicy::new(ISSUER, "tabula"),
                Arc::new(StaticJwks(jwks())),
            )),
            scopes,
            grants: GrantKey::new(&SecretSlice::from(vec![9u8; 32])).expect("key"),
            clock: Arc::new(Wall),
        },
        TaskApiConfig::default(),
    )
    .expect("api");
    Fixture {
        api,
        store,
        blobs,
        keys,
    }
}

pub(crate) fn registration(name: &str, major: u32) -> pb::RegisterSectionRequest {
    pb::RegisterSectionRequest {
        protocol: Some(pb::ProtocolVersion { major, minor: 0 }),
        sdk: "test".to_owned(),
        section: Some(pb::SectionRegistration {
            name: name.to_owned(),
            version: 1,
            info: Some(pb::SectionInfo {
                purpose: "orders".to_owned(),
                legal_basis: "contract".to_owned(),
                retention: "10 years".to_owned(),
                recipients: "none".to_owned(),
            }),
            export_policy: Some(pb::ExportPolicy {
                policy: Some(pb::export_policy::Policy::Exported(pb::Exported {})),
            }),
            erase_policy: Some(pb::ErasePolicy {
                policy: Some(pb::erase_policy::Policy::Explicit(pb::Explicit {})),
            }),
            erasable: true,
            ..pb::SectionRegistration::default()
        }),
    }
}

pub(crate) fn control() -> TaskClass {
    TaskClass::new("control").expect("class")
}
