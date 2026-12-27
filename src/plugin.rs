// SPDX-License-Identifier: MIT
//! The `pg_r2` `ImmutableStorePluginFactory` — wires [`PgR2ImmutableStorePluginConfig`]
//! into a running [`PgR2ImmutableStore`].

use std::sync::Arc;
use std::time::Duration;

use lore_aws::clients::AwsClientBuilder;
use lore_aws::clients::StoreKind;
use lore_aws::clients::TimeoutConfig;
use lore_base::error::PluginConfigError;
use lore_base::error::PluginInitError;
use lore_base::runtime::runtime;
use lore_server::plugins::ImmutableStorePluginFactory;
use lore_server::plugins::PluginError;
use lore_storage::ImmutableStore;
use sqlx::postgres::PgPoolOptions;
use tracing::info;

use crate::config::PgR2ImmutableStorePluginConfig;
use crate::store::PgR2ImmutableStore;

pub const PLUGIN_NAME: &str = "pg_r2";

pub struct PgR2ImmutableStorePluginFactory;

impl ImmutableStorePluginFactory for PgR2ImmutableStorePluginFactory {
    fn name(&self) -> &'static str {
        PLUGIN_NAME
    }

    fn validate_config(&self, config: &toml::Value) -> Result<(), PluginError> {
        let _plugin_config: PgR2ImmutableStorePluginConfig = config.clone().try_into().map_err(|e| {
            PluginError::from(PluginConfigError {
                plugin_name: self.name().to_string(),
                message: format!("Failed to deserialize pg_r2 immutable store config: {e}"),
            })
        })?;
        Ok(())
    }

    fn create(&self, config: &toml::Value) -> Result<Arc<dyn ImmutableStore>, PluginError> {
        let plugin_name = self.name();
        let plugin_config: PgR2ImmutableStorePluginConfig =
            config.clone().try_into().map_err(|e| {
                PluginError::from(PluginConfigError {
                    plugin_name: plugin_name.to_string(),
                    message: format!("Failed to deserialize pg_r2 immutable store config: {e}"),
                })
            })?;

        info!(
            plugin_name,
            s3_bucket = %plugin_config.s3_bucket,
            "Creating pg_r2 immutable store"
        );

        // Plugin construction is a synchronous trait method, run once at
        // startup — same constraint upstream's `AwsImmutableStorePluginFactory`
        // works around the same way.
        #[allow(clippy::disallowed_methods)]
        let (s3_client, pool) = tokio::task::block_in_place(|| {
            runtime().block_on(Box::pin(async {
                let s3_client = AwsClientBuilder::builder()
                    .with_http_settings(&plugin_config.http)
                    .for_store(StoreKind::Immutable)
                    .maybe_endpoint(plugin_config.s3_endpoint_url.clone())
                    .maybe_region(plugin_config.s3_region.clone())
                    .with_timeout_config(
                        TimeoutConfig::builder()
                            .operation_timeout(Duration::from_millis(plugin_config.timeout_millis))
                            .build(),
                    )
                    .build_config()
                    .with_slow_operation_threshold(plugin_config.s3_slow_operation_threshold_millis)
                    .s3_with_path_style(plugin_config.s3_force_path_style)
                    .ensure_bucket(&plugin_config.s3_bucket)
                    .build()
                    .await
                    .map_err(|e| {
                        PluginError::from(PluginInitError {
                            plugin_name: plugin_name.to_string(),
                            message: format!("Failed to create S3 client: {e}"),
                        })
                    })?;

                let pool = PgPoolOptions::new()
                    .max_connections(plugin_config.database_max_connections)
                    .connect(&plugin_config.database_url)
                    .await
                    .map_err(|e| {
                        PluginError::from(PluginInitError {
                            plugin_name: plugin_name.to_string(),
                            message: format!("Failed to connect to Postgres: {e}"),
                        })
                    })?;

                sqlx::migrate!("./migrations").run(&pool).await.map_err(|e| {
                    PluginError::from(PluginInitError {
                        plugin_name: plugin_name.to_string(),
                        message: format!("Failed to run Postgres migrations: {e}"),
                    })
                })?;

                Ok::<_, PluginError>((s3_client, pool))
            }))
        })?;

        Ok(Arc::new(PgR2ImmutableStore::new(
            s3_client,
            plugin_config.s3_bucket,
            pool,
            plugin_config.force_write,
        )))
    }
}
