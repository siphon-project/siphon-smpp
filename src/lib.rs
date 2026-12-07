//! `siphon-smpp` — SMPP 3.4 addon for the siphon scripting platform.
//!
//! This crate is a **siphon addon**, not a standalone server. It plugs an
//! `smpp` Python namespace into a siphon binary so user scripts can write:
//!
//! ```python
//! from siphon import smpp, log, cache
//!
//! @smpp.on_pdu("submit_sm")
//! async def handle_submit(pdu, session):
//!     log.info(f"submit_sm from {session.system_id}: {pdu.short_message!r}")
//!     dest = pdu.destination_addr
//!     if not await cache.exists(f"reg:{dest}"):
//!         return pdu.reply(command_status="ESME_RINVDSTADR")
//!     # ...route the SMS...
//!     return pdu.reply(message_id="abc123")
//!
//! @smpp.on_bind
//! async def authorize(bind, session):
//!     password_ok = await check_credentials(bind.system_id, bind.password)
//!     return bind.accept() if password_ok else bind.reject("ESME_RBINDFAIL")
//! ```
//!
//! ## Install contract
//!
//! Composing binaries register the namespace + task during startup.
//! Together they:
//!
//! 1. build a Python module with the `smpp` decorators + helper types and
//!    register it under the name `"smpp"`;
//! 2. spawn a tokio-side SMPP server (per [`SmppConfig`]) wired to the
//!    script registry — when a PDU arrives, the matching `@smpp.on_pdu`
//!    handler is invoked on siphon's script asyncio loop.
//!
//! ## Config
//!
//! `SmppConfig` is loaded from a separate YAML/TOML file referenced by the
//! main siphon config (e.g. `addons.smpp = "/etc/siphon/smpp.yaml"`).
//! Keeping addon config out of siphon's main config schema means siphon
//! doesn't need to know about every addon's options at compile time.
//! See [`config`] for the schema.
//!
//! ## What stays in Rust vs. moves to Python
//!
//! Rust handles: TCP framing, bind/enquire_link/inactivity timers,
//! sequence-number windowing, PDU codec, retransmission of unacked
//! deliver_sm, and rate limiting in both directions (`max_msg_per_sec`
//! per outbound bind and per inbound ESME session). Python handles:
//! routing decisions, ESME credential verification, message
//! persistence/queueing, throttling *policy*.

// Tests may block freely: `clippy.toml`'s disallowed-methods guards the
// threads production code runs on, and a test thread is not one of them.
#![cfg_attr(test, allow(clippy::disallowed_methods))]

pub mod config;
pub(crate) mod dispatch;
pub mod install;
pub(crate) mod metrics;
pub(crate) mod outcome;
pub mod pyclasses;
pub mod runtime;
pub mod sends;
#[cfg(test)]
mod session_tests;
#[cfg(test)]
mod test_support;
pub mod tlv;

pub use config::SmppConfig;
#[doc(hidden)]
pub use dispatch::bench_support;
pub use install::{namespace, task};
pub use pyclasses::{Pdu, Receipt};

#[derive(Debug, thiserror::Error)]
pub enum InstallError {
    #[error("python error: {0}")]
    Python(String),
    #[error("siphon namespace registration: {0}")]
    Siphon(String),
    #[error("config: {0}")]
    Config(#[from] config::ConfigError),
    #[error("io: {0}")]
    Io(#[from] std::io::Error),
}

/// Register SMPP readiness, operator drain and graceful shutdown with the host.
/// Safe to register before the addon's runtime task starts.
pub fn lifecycle() -> std::sync::Arc<dyn siphon::LifecycleParticipant> {
    std::sync::Arc::new(runtime::Lifecycle)
}
