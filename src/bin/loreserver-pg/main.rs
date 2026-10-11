// SPDX-License-Identifier: MIT
//! Drop-in replacement for upstream's `loreserver` binary that additionally
//! registers the `pg_r2` immutable store plugin. `server_main` still
//! registers every built-in plugin (`aws`, `hashicorp`) on top of whatever
//! is passed in here, so this only adds to the stock binary's plugin set —
//! it never has to touch the `lore` repo itself.
//!
//! Select it with `[immutable_store] mode = "pg_r2"` in the server config.

use anyhow::Result;
use lore_server::plugins::PluginRegistry;
use lore_server::server::server_main;
use lore_server::server_config::ServerConfig;
use lore_store_pg::PgR2ImmutableStorePluginFactory;

fn main() -> Result<()> {
    let mut plugin_registry = PluginRegistry::new();
    plugin_registry.register_immutable_store_plugin(Box::new(PgR2ImmutableStorePluginFactory));

    server_main(ServerConfig {
        plugin_registry,
        ..Default::default()
    })
}
