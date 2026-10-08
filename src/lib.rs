// SPDX-License-Identifier: MIT
//! `lore-store-pg`: an [`lore_server::plugins::ImmutableStorePluginFactory`]
//! for Epic's [`lore-server`](https://github.com/EpicGames/lore) that stores
//! fragment payloads in any S3-compatible bucket (Cloudflare R2, MinIO, AWS
//! S3 itself) and the fragment lifecycle/association bookkeeping upstream's
//! `aws` plugin keeps in DynamoDB in Postgres instead.
//!
//! See `store.rs` for the design writeup and the mapping from DynamoDB's
//! conditional-write primitives onto SQL.

pub mod config;
pub mod plugin;
pub mod store;

pub use config::PgR2ImmutableStorePluginConfig;
pub use plugin::PLUGIN_NAME;
pub use plugin::PgR2ImmutableStorePluginFactory;
pub use store::PgR2ImmutableStore;
