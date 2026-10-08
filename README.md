# lore-store-pg

An `ImmutableStorePluginFactory` for Epic's [`lore-server`](https://github.com/EpicGames/lore)
that stores fragment payloads in any S3-compatible bucket (Cloudflare R2,
MinIO, AWS S3 itself) and the fragment lifecycle/association bookkeeping
upstream's `aws` plugin keeps in DynamoDB in **Postgres** instead.

## Why

`lore-server`'s only built-in blob-storage plugin (`aws`) hard-requires
DynamoDB alongside S3 — not optional, not swappable for a plain S3-only mode.
For anyone who wants S3-compatible storage (especially R2, which has no
DynamoDB equivalent) without standing up a second cloud provider just for a
small metadata table, this plugin swaps that DynamoDB dependency for Postgres,
which most self-hosters already have.

## Status

Early scaffold. Core `ImmutableStore` methods (`query`, `get_metadata`, `get`,
`put`, `obliterate`, `copy`) are implemented, modeled directly on upstream's
`AwsImmutableStore` (same ordering invariants, same conditional-write
semantics translated to SQL). Not yet run against
[`lore_storage::conformance::verify_immutable_store`](https://github.com/EpicGames/lore/blob/main/lore-storage/src/conformance.rs) —
that's the next step before trusting this with real data.

## How it fits together

`lore-server` exposes a `ServerConfig`/`PluginRegistry` extension point
specifically for derived binaries to add plugins without forking the server
itself (`lore-server/src/server_config.rs` upstream). `src/bin/loreserver-pg`
is a ~15-line binary that registers this plugin and then defers to
`lore_server::server::server_main` — every built-in plugin (`aws`,
`hashicorp`) is still registered on top, so this is additive, not a fork.

Two Postgres tables replace DynamoDB's two tables:

- `fragment_state` — one row per hash, tracking Stored / Obliterating /
  Obliterated.
- `fragment_associations` — one row per `(hash, partition, context)` tuple
  that's currently live.

See `migrations/0001_init.sql` for the schema and `src/store.rs` for the
full design writeup and the DynamoDB → SQL mapping.

## Using it

```toml
[immutable_store]
mode = "pg-r2"

[plugins.pg-r2.immutable_store]
s3_bucket           = "my-bucket"
s3_endpoint_url     = "https://<account>.r2.cloudflarestorage.com"
s3_region           = "auto"
s3_force_path_style = true
database_url        = "postgres://..."
```

Run `src/bin/loreserver-pg` in place of upstream's `loreserver`.

## Local development

`Cargo.toml` currently points at `lore-storage`/`lore-server`/`lore-base`/
`lore-aws` via `path = "../lore/..."`, assuming a sibling checkout of
[`EpicGames/lore`](https://github.com/EpicGames/lore). Before this crate is
published or open-sourced on its own, switch those to `git` dependencies
pinned to a specific `rev`, so it builds for anyone without that local
checkout.

## License

MIT
