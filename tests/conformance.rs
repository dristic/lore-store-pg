// SPDX-License-Identifier: MIT
//! Runs upstream's `lore_storage::conformance::verify_immutable_store` battery
//! against a real `PgR2ImmutableStore` — a real Postgres (migrated fresh) and
//! a real S3-compatible endpoint (LocalStack's community edition locally;
//! any S3-compatible endpoint, including real R2, works via the env vars
//! below), not mocks.
//!
//! Needs a running Postgres + S3-compatible endpoint. See `Justfile`'s
//! `test-infra-up` recipe, or set the env vars below to point at your own.

use std::sync::Arc;
use std::time::Duration;

use lore_aws::clients::AwsClientBuilder;
use lore_aws::clients::DEFAULT_POOL_IDLE_TIMEOUT_SECONDS;
use lore_aws::clients::HttpClientSettings;
use lore_aws::clients::TimeoutConfig;
use lore_storage::conformance::Capabilities;
use lore_storage::conformance::verify_immutable_store;
use lore_store_pg::PgR2ImmutableStore;
use sqlx::postgres::PgPoolOptions;

fn env_or(key: &str, default: &str) -> String {
    std::env::var(key).unwrap_or_else(|_| default.to_string())
}

#[tokio::test]
async fn pg_r2_store_passes_the_immutable_store_conformance_suite() {
    let database_url = env_or(
        "TEST_DATABASE_URL",
        "postgres://postgres:postgres@127.0.0.1:55433/lore_store_pg_test",
    );
    let s3_endpoint_url = env_or("TEST_S3_ENDPOINT_URL", "http://127.0.0.1:9000");
    let s3_bucket = env_or("TEST_S3_BUCKET", "lore-store-pg-test");

    // The AWS SDK's default credential chain reads these from the
    // environment; LocalStack's community edition accepts any non-empty
    // credentials, so default to its own convention unless the caller
    // already pointed them somewhere else (e.g. real R2 keys, to run this
    // suite against a real bucket instead).
    if std::env::var("AWS_ACCESS_KEY_ID").is_err() {
        // SAFETY: single-threaded test setup, before any other thread reads env.
        unsafe {
            std::env::set_var("AWS_ACCESS_KEY_ID", "test");
            std::env::set_var("AWS_SECRET_ACCESS_KEY", "test");
        }
    }

    let pool = PgPoolOptions::new()
        .max_connections(5)
        .connect(&database_url)
        .await
        .expect("connect to test Postgres (see Justfile's test-infra-up)");

    // Fresh schema every run: conformance checks assume an empty store, and
    // this suite doesn't own a dedicated database per run.
    sqlx::query("DROP TABLE IF EXISTS fragment_associations")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("DROP TABLE IF EXISTS fragment_state")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("DROP TABLE IF EXISTS _sqlx_migrations")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::migrate!("./migrations").run(&pool).await.unwrap();

    let http_settings = HttpClientSettings {
        pool_idle_timeout_seconds: DEFAULT_POOL_IDLE_TIMEOUT_SECONDS,
        nodelay: false,
        max_connections: None,
        connection_acquire_timeout_millis: None,
    };

    let s3 = AwsClientBuilder::builder()
        .with_http_settings(&http_settings)
        .endpoint(s3_endpoint_url)
        // R2 accepts (and the plugin normally sends) "auto" here, but
        // LocalStack validates region names strictly and rejects it — use a
        // real region name for this local/CI harness specifically.
        .maybe_region(Some(env_or("TEST_S3_REGION", "us-east-1")))
        .with_timeout_config(
            TimeoutConfig::builder()
                .operation_timeout(Duration::from_millis(5_000))
                .build(),
        )
        .build_config()
        .s3_with_path_style(true)
        .ensure_bucket(&s3_bucket)
        .build()
        .await
        .expect("build S3 client against the test endpoint (see Justfile's test-infra-up)");

    let store = Arc::new(PgR2ImmutableStore::new(s3, s3_bucket, pool, false));

    verify_immutable_store(store, Capabilities::new("pg_r2")).await;
}
