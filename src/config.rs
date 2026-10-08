// SPDX-License-Identifier: MIT
//! Configuration for the `pg-r2` immutable store plugin.
//!
//! Mirrors the shape of upstream's `AwsImmutableStorePluginConfig`
//! (`lore-server/src/plugins/aws.rs`), with the two DynamoDB table names
//! replaced by a single Postgres `database_url`.

use lore_aws::clients::HttpClientSettings;
use serde::Deserialize;

fn default_slow_threshold() -> u64 {
    u64::MAX
}

fn default_timeout() -> u64 {
    5_000
}

fn default_max_pg_connections() -> u32 {
    5
}

#[derive(Debug, Clone, Deserialize)]
pub struct PgR2ImmutableStorePluginConfig {
    /// HTTP client settings for the S3 (R2) client.
    #[serde(default)]
    pub http: HttpClientSettings,

    /// S3-compatible bucket name for storing fragment payloads.
    pub s3_bucket: String,

    /// S3-compatible endpoint URL (R2, `MinIO`, `LocalStack`, etc).
    #[serde(default)]
    pub s3_endpoint_url: Option<String>,

    /// Optional S3 region. R2 uses `"auto"`.
    #[serde(default)]
    pub s3_region: Option<String>,

    /// Force path-style S3 addressing (required for most non-AWS S3-compatible
    /// endpoints, including R2).
    #[serde(default)]
    pub s3_force_path_style: bool,

    /// Postgres connection string holding `fragment_state` and
    /// `fragment_associations` (see migrations/0001_init.sql).
    pub database_url: String,

    /// Max Postgres connections in the pool.
    #[serde(default = "default_max_pg_connections")]
    pub database_max_connections: u32,

    /// Slow operation threshold in milliseconds for S3 operations.
    #[serde(default = "default_slow_threshold")]
    pub s3_slow_operation_threshold_millis: u64,

    /// Timeout in milliseconds for S3 operations.
    #[serde(default = "default_timeout")]
    pub timeout_millis: u64,

    /// Bypasses the exists/state probe and always (re)writes the payload.
    #[serde(default)]
    pub force_write: bool,
}
