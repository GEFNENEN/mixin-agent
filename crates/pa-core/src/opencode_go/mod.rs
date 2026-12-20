//! `OpenCode Go` account catalog and quota client.
//!
//! The catalog is intentionally separate from `auth.json`: `auth.json` remains
//! the single request credential, while this directory records the accounts the
//! user can switch between. See `accounts.rs` and `quota.rs`.

pub mod accounts;
pub mod quota;
