//! Boundary-agnostic serialization/deserialization for propagated context keys.
//!
//! `obs` intentionally knows nothing about HTTP, SQS, gRPC, Kafka, or ECS, and does not
//! hardcode a binary trust model onto keys. Instead, **each boundary decides what it
//! trusts** using four tiny primitives:
//!
//! - [`inject`]: calls [`Injector::clear_prefix`] **first** (wiping any forged proxied
//!   headers or stale inherited env vars—known or unknown!), then writes all active
//!   propagated keys under the configured [`WirePrefix`].
//! - [`strip`]: calls [`Injector::clear_prefix`] only (e.g. before forwarding a request
//!   out to a third-party external API).
//! - [`extract`]: for **trusted internal** boundaries (SQS, internal RPC, ECS): reads all
//!   keys under [`WirePrefix`] (bounded by a cap), enabling zero-boilerplate pass-through
//!   even across deploy skew.
//! - [`extract_key`]: surgical single-key lookup for an untrusted/edge boundary that wants
//!   to inspect one specific key (or read a standard non-prefixed header directly at edge).
//!
//! ## Naming Across Transports (with `.prefix("acme")` and key `"request.id"`)
//!
//! | Surface | Rendered key | Helper on [`WirePrefix`] |
//! |---|---|---|
//! | JSON logs, `metrique` EMF, SQS attributes | `acme.request.id` | [`WirePrefix::dot_key`] |
//! | HTTP headers / gRPC metadata | `acme-request-id` | [`WirePrefix::http_header`] |
//! | ECS / POSIX environment variables | `ACME_REQUEST_ID` | [`WirePrefix::env_var`] |
//!
//! ## Recipe 1: HTTP Header Carrier & Sidecar Spoof Defense
//!
//! When a sidecar wraps an untrusted container forwarding HTTP requests to a centralized
//! internal proxy, **do not call `extract`** on the container's headers—run under the
//! sidecar's own context and call [`inject`]. Because [`inject`] calls `clear_prefix`
//! first, every forged `acme-*` header (even unknown future keys) is wiped before the
//! sidecar writes its real keys.
//!
//! ```no_run
//! use std::collections::HashMap;
//! use obs::wire::{self, Extractor, Injector, WirePrefix};
//!
//! struct HttpHeaders(HashMap<String, String>);
//!
//! impl Injector for HttpHeaders {
//!     fn clear_prefix(&mut self, prefix: WirePrefix) {
//!         let p = prefix.http_prefix();
//!         self.0.retain(|k, _| !k.to_ascii_lowercase().starts_with(&p));
//!     }
//!     fn set(&mut self, prefix: WirePrefix, canonical_key: &str, value: &str) {
//!         if !value.contains(['\r', '\n']) {
//!             self.0.insert(prefix.http_header(canonical_key), value.to_owned());
//!         }
//!     }
//! }
//!
//! impl Extractor for HttpHeaders {
//!     fn get(&self, prefix: WirePrefix, canonical_key: &str) -> Option<&str> {
//!         self.0.get(&prefix.http_header(canonical_key)).map(String::as_str)
//!     }
//!     fn visit_prefix(&self, prefix: WirePrefix, visit: &mut dyn FnMut(&str, &str)) {
//!         let p = prefix.http_prefix();
//!         for (k, v) in &self.0 {
//!             if let Some(rest) = k.to_ascii_lowercase().strip_prefix(&p) {
//!                 visit(&rest.replace('-', "."), v);
//!             }
//!         }
//!     }
//! }
//!
//! # async fn sidecar_forward(sandbox_id: &str, outbound: &mut HttpHeaders) {
//! obs::with_context(async {
//!     obs::set_propagated("sandbox.id", sandbox_id);
//!     wire::inject(outbound); // strips forged `acme-*`, writes `acme-sandbox-id`
//! }).await;
//! # }
//! ```
//!
//! ## Recipe 2: Mixed Public + Internal API Entrypoint
//!
//! When one HTTP endpoint serves both untrusted external callers and trusted internal
//! services (unknown until auth runs):
//! 1. At HTTP ingress, start with [`crate::with_context`] and mint a fresh `"request.id"`
//!    immediately so pre-auth logs are attributed cleanly without trusting inbound headers.
//! 2. Once auth verifies an internal caller, either run post-auth work inside
//!    `wire::extract(&headers).run(...)` or record the caller's trace ID as a link field on
//!    your wide event.
//!
//! ## Recipe 3: ECS / Child-Process Env Vars
//!
//! Implement `Injector` using [`WirePrefix::env_prefix`] / [`WirePrefix::env_var`] so
//! [`inject`] strips stale inherited `ACME_*` vars without touching `PATH` or `AWS_REGION`.
//! For a one-shot ECS `RunTask` batch job, run `wire::extract(&ProcessEnv).run(...)` once
//! in `main()`.

use std::future::Future;

/// Reserved, system-wide namespace prefix configured via `setup::Builder::prefix`.
///
/// Formats dot-separated canonical keys (e.g. `"request.id"`) consistently across logs/EMF
/// (`"acme.request.id"`), HTTP headers (`"acme-request-id"`), and POSIX env vars
/// (`"ACME_REQUEST_ID"`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct WirePrefix(&'static str);

impl WirePrefix {
    /// Create a prefix from a canonical lowercase identifier (e.g. `"acme"` or `"pokemon"`).
    pub const fn new(canonical: &'static str) -> Self {
        Self(canonical)
    }

    /// Raw canonical prefix string (e.g. `"acme"`).
    pub const fn as_str(&self) -> &'static str {
        self.0
    }

    /// Lowercase kebab-case HTTP header prefix (e.g. `"acme-"`).
    pub fn http_prefix(&self) -> String {
        format!("{}-", self.0.replace(['.', '_'], "-").to_ascii_lowercase())
    }

    /// Lowercase kebab-case HTTP header name (e.g. `"request.id"` → `"acme-request-id"`).
    pub fn http_header(&self, canonical_key: &str) -> String {
        format!(
            "{}-{}",
            self.0.replace(['.', '_'], "-").to_ascii_lowercase(),
            canonical_key.replace(['.', '_'], "-").to_ascii_lowercase()
        )
    }

    /// Uppercase POSIX environment variable prefix (e.g. `"ACME_"`).
    pub fn env_prefix(&self) -> String {
        format!("{}_", self.0.replace(['.', '-'], "_").to_ascii_uppercase())
    }

    /// Uppercase POSIX environment variable name (e.g. `"request.id"` → `"ACME_REQUEST_ID"`).
    pub fn env_var(&self, canonical_key: &str) -> String {
        format!(
            "{}_{}",
            self.0.replace(['.', '-'], "_").to_ascii_uppercase(),
            canonical_key.replace(['.', '-'], "_").to_ascii_uppercase()
        )
    }

    /// Dot-separated prefix (e.g. `"acme."`, used in JSON logs, EMF, and SQS).
    pub fn dot_prefix(&self) -> String {
        format!("{}.", self.0)
    }

    /// Dot-separated key name (e.g. `"request.id"` → `"acme.request.id"`).
    pub fn dot_key(&self, canonical_key: &str) -> String {
        format!("{}.{}", self.0, canonical_key)
    }
}

/// Implemented by outbound boundary carriers (HTTP header map, SQS message attributes,
/// ECS container environment map, gRPC metadata, etc.).
pub trait Injector {
    /// Remove **every** existing entry belonging to `prefix` (known or unknown!) before
    /// [`inject`] writes active keys, or when [`strip`] sanitizes an outbound carrier.
    fn clear_prefix(&mut self, prefix: WirePrefix);

    /// Write one active propagated key under `prefix`, applying any transport-specific
    /// escaping/sanitization.
    fn set(&mut self, prefix: WirePrefix, canonical_key: &str, value: &str);
}

/// Implemented by inbound boundary carriers.
pub trait Extractor {
    /// Look up a single key under `prefix` by its bare canonical name (used by [`extract_key`]).
    fn get(&self, prefix: WirePrefix, canonical_key: &str) -> Option<&str>;

    /// Visit every `(canonical_key, value)` pair under `prefix` (used by [`extract`] on
    /// trusted internal boundaries so intermediate services pass through unknown keys
    /// automatically across deploy skew).
    fn visit_prefix(&self, prefix: WirePrefix, visit: &mut dyn FnMut(&str, &str));
}

/// Propagated keys extracted from a trusted inbound boundary carrier.
///
/// Attach to a handler via [`ExtractedContext::run`], which opens a new context frame
/// under the current/process-base context populated with these propagated keys.
pub struct ExtractedContext {
    values: crate::ctx::Fields,
    dropped: usize,
}

impl ExtractedContext {
    /// Open a child of the current context and populate it before polling `fut`.
    pub async fn run<F: Future>(self, fut: F) -> F::Output {
        crate::with_context(async move {
            crate::ctx::populate(self.values);
            fut.await
        })
        .await
    }

    /// Number of rejected pairs, including oversized keys or values.
    pub fn dropped_count(&self) -> usize {
        self.dropped
    }
}

/// Remove every reserved key first, then write the active propagated values.
/// A local key and the process base never enter the carrier.
pub fn inject(carrier: &mut impl Injector) {
    let state = crate::ctx::current();
    let prefix = state.prefix();
    carrier.clear_prefix(prefix);
    for (key, value) in state.snapshot().propagated() {
        carrier.set(prefix, key, value);
    }
}

/// Wipe the entire configured namespace, leaving other carrier fields intact.
pub fn strip(carrier: &mut impl Injector) {
    carrier.clear_prefix(crate::ctx::read(crate::ctx::State::prefix));
}

/// Accept at most 32 pairs from a **trusted** peer. Keys must be nonempty.
/// Keys and values are limited to 256 bytes each. Unknown keys pass through. The
/// reserved `force.sample` flag recognizes `1` and `true`.
pub fn extract(carrier: &impl Extractor) -> ExtractedContext {
    let mut result = ExtractedContext {
        values: Default::default(),
        dropped: 0,
    };
    let mut accepted = 0;
    carrier.visit_prefix(
        crate::ctx::read(crate::ctx::State::prefix),
        &mut |key, value| {
            if accepted == 32 || key.is_empty() || key.len() > 256 || value.len() > 256 {
                result.dropped += 1;
            } else {
                result.values.insert(key.to_owned(), value.to_owned());
                accepted += 1;
            }
        },
    );
    result
}

/// Read a single key without installing any context. The caller decides how to
/// validate this value at the trust boundary.
pub fn extract_key(canonical_key: &'static str, carrier: &impl Extractor) -> Option<String> {
    carrier
        .get(crate::ctx::read(crate::ctx::State::prefix), canonical_key)
        .map(str::to_owned)
}
