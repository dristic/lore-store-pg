// SPDX-License-Identifier: MIT
//! `PgR2ImmutableStore`: an `ImmutableStore` backed by an S3-compatible
//! bucket (e.g. Cloudflare R2) for payloads, and Postgres for the fragment
//! lifecycle state + partition associations that upstream's `aws` plugin
//! keeps in DynamoDB.
//!
//! Modeled directly on `AwsImmutableStore`
//! (lore-aws/src/store/immutable_store.rs upstream) — same orchestration,
//! same ordering invariants:
//!
//! - `put` writes the S3 object, *then* the state row, *then* the
//!   association. Reordering this is exactly the bug class upstream's own
//!   "carry fragment metadata on the S3 object" change fixed.
//! - `obliterate` deletes the association *before* marking the hash, then
//!   re-deletes it after marking (closing the race window for a writer that
//!   recreated the association while the hash still looked live), and only
//!   deletes the payload once no partition references the hash any more.
//!
//! DynamoDB's conditional-write primitives map onto ordinary SQL:
//! - `attribute_not_exists` create → `INSERT ... ON CONFLICT DO NOTHING`
//! - attribute-equality CAS → `UPDATE ... WHERE state = $old`, checking
//!   `rows_affected() == 1`
//!
//! This is a greenfield design with nothing to migrate from, so — unlike
//! upstream — there is no legacy-metadata-table fallback path.

use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use bytes::BytesMut;
use lore_aws::aws::error::AwsCallError;
use lore_aws::aws::error::S3ErrorCode;
use lore_aws::aws::error::transient;
use lore_aws::aws_error::AwsError;
use lore_aws::s3::S3;
use lore_aws::store::object_metadata::from_object_metadata;
use lore_aws::store::object_metadata::to_object_metadata;
use lore_base::error::AddressNotFound;
use lore_base::error::SlowDown;
use lore_base::types::Address;
use lore_base::types::Context;
use lore_base::types::FRAGMENT_SIZE_THRESHOLD;
use lore_base::types::Fragment;
use lore_base::types::FragmentFlags;
use lore_base::types::Hash;
use lore_base::types::Partition;
use lore_storage::FlushOptions;
use lore_storage::ImmutableStore as ImmutableStoreTrait;
use lore_storage::StoreError;
use lore_storage::StoreGetData;
use lore_storage::StoreMatch;
use lore_storage::StoreMatchResult;
use lore_storage::StoreObliterateStats;
use lore_storage::immutable_store::CopyBehavior;
use lore_storage::immutable_store::sanitise_fragment_behavior_flags;
use lore_storage::local::store_lock::StoreGuard;
use sqlx::PgPool;
use sqlx::Row;
use tokio::time::Duration;
use tracing::info;
use tracing::warn;

/// Where a payload is in its lifecycle. Mirrors upstream's `FragmentState` —
/// same three states, same meaning: presence of the row is what DynamoDB (or
/// here, Postgres) adds on top of S3, letting a caller answer "does this
/// hash exist, and may it be read" without a blob-store request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FragmentState {
    Stored,
    Obliterating,
    Obliterated,
}

impl FragmentState {
    fn from_i16(v: i16) -> Self {
        match v {
            1 => Self::Obliterating,
            2 => Self::Obliterated,
            _ => Self::Stored,
        }
    }

    fn as_i16(self) -> i16 {
        match self {
            Self::Stored => 0,
            Self::Obliterating => 1,
            Self::Obliterated => 2,
        }
    }

    fn is_obliteration(self) -> bool {
        self != Self::Stored
    }
}

/// Mark a fragment as durably stored. Derived on read, never persisted —
/// durability is a fact about this store, not the payload.
fn stored_durable(mut fragment: Fragment) -> Fragment {
    fragment.flags |= FragmentFlags::PayloadStoredDurable.bits();
    fragment
}

fn pg_err(e: sqlx::Error) -> StoreError {
    StoreError::internal_with_context(e, "Postgres operation failed")
}

type S3Error = AwsError<AwsCallError<S3ErrorCode>>;

/// `SlowDown` where a retry after a wait can clear the failure (S3 shed the
/// call, or it never got an answer), internal otherwise. Same split as
/// upstream's `store_failure`.
fn s3_err(e: S3Error, context: &'static str) -> StoreError {
    if matches!(&e, AwsError::Aws(call) if transient(call).is_some()) {
        return StoreError::from(SlowDown);
    }
    warn!(error = %e, context, "S3 call failed");
    StoreError::internal_with_context(e, context)
}

/// Whether S3 answered that the object doesn't exist. A `HEAD` reply has no
/// body to name a code, so it reports `NotFound` rather than `NoSuchKey`.
fn is_missing_object(e: &S3Error) -> bool {
    matches!(
        e,
        AwsError::Aws(AwsCallError::Service(service))
            if service.code.is_no_such_key() || service.code.is_not_found()
    )
}

pub struct PgR2ImmutableStore {
    s3: S3,
    bucket: String,
    pool: PgPool,
    force_write: bool,
    /// How long `obliterate` waits after its second association delete
    /// before re-checking for a writer that raced it. Mirrors upstream's
    /// `obliteration_drain`.
    obliteration_drain: Duration,
}

impl PgR2ImmutableStore {
    pub fn new(s3: S3, bucket: String, pool: PgPool, force_write: bool) -> Self {
        Self {
            s3,
            bucket,
            pool,
            force_write,
            obliteration_drain: Duration::from_millis(200),
        }
    }

    fn s3_key(hash: Hash) -> String {
        hex::encode(hash.data())
    }

    // ---- Postgres primitives ------------------------------------------

    async fn exists(&self, partition: Partition, address: Address) -> Result<bool, StoreError> {
        let row = sqlx::query(
            "SELECT 1 FROM fragment_associations WHERE hash = $1 AND partition = $2 AND context = $3",
        )
        .bind(address.hash.data().as_slice())
        .bind(partition.data().as_slice())
        .bind(address.context.data().as_slice())
        .fetch_optional(&self.pool)
        .await
        .map_err(pg_err)?;
        Ok(row.is_some())
    }

    async fn has_associations(&self, hash: Hash) -> Result<bool, StoreError> {
        let row = sqlx::query("SELECT 1 FROM fragment_associations WHERE hash = $1 LIMIT 1")
            .bind(hash.data().as_slice())
            .fetch_optional(&self.pool)
            .await
            .map_err(pg_err)?;
        Ok(row.is_some())
    }

    async fn has_partition_association(
        &self,
        partition: Partition,
        hash: Hash,
    ) -> Result<bool, StoreError> {
        let row = sqlx::query(
            "SELECT 1 FROM fragment_associations WHERE hash = $1 AND partition = $2 LIMIT 1",
        )
        .bind(hash.data().as_slice())
        .bind(partition.data().as_slice())
        .fetch_optional(&self.pool)
        .await
        .map_err(pg_err)?;
        Ok(row.is_some())
    }

    async fn associate_fragment(
        &self,
        partition: Partition,
        address: Address,
    ) -> Result<(), StoreError> {
        sqlx::query(
            "INSERT INTO fragment_associations (hash, partition, context) VALUES ($1, $2, $3) \
             ON CONFLICT DO NOTHING",
        )
        .bind(address.hash.data().as_slice())
        .bind(partition.data().as_slice())
        .bind(address.context.data().as_slice())
        .execute(&self.pool)
        .await
        .map_err(pg_err)?;
        Ok(())
    }

    async fn delete_association(
        &self,
        partition: Partition,
        address: Address,
    ) -> Result<(), StoreError> {
        sqlx::query(
            "DELETE FROM fragment_associations WHERE hash = $1 AND partition = $2 AND context = $3",
        )
        .bind(address.hash.data().as_slice())
        .bind(partition.data().as_slice())
        .bind(address.context.data().as_slice())
        .execute(&self.pool)
        .await
        .map_err(pg_err)?;
        Ok(())
    }

    async fn load_state(&self, hash: Hash) -> Result<Option<FragmentState>, StoreError> {
        let row = sqlx::query("SELECT state FROM fragment_state WHERE hash = $1")
            .bind(hash.data().as_slice())
            .fetch_optional(&self.pool)
            .await
            .map_err(pg_err)?;
        Ok(row.map(|r| FragmentState::from_i16(r.get::<i16, _>("state"))))
    }

    /// Create the state row as `Stored`, unless one already exists — the
    /// Postgres equivalent of DynamoDB's `attribute_not_exists` `RowAbsent`
    /// condition. Returns whatever state ends up in place, so the caller can
    /// tell "we just published" from "an obliteration already holds this".
    async fn publish_state(&self, hash: Hash) -> Result<FragmentState, StoreError> {
        let row = sqlx::query(
            "INSERT INTO fragment_state (hash, state) VALUES ($1, $2) \
             ON CONFLICT (hash) DO NOTHING RETURNING state",
        )
        .bind(hash.data().as_slice())
        .bind(FragmentState::Stored.as_i16())
        .fetch_optional(&self.pool)
        .await
        .map_err(pg_err)?;

        match row {
            Some(row) => Ok(FragmentState::from_i16(row.get::<i16, _>("state"))),
            None => self.load_state(hash).await?.ok_or_else(|| {
                StoreError::internal("fragment_state row vanished after a lost create")
            }),
        }
    }

    /// Advance the state row from `from` to `to`, only if it is still
    /// `from` — the Postgres equivalent of DynamoDB's `StateUnchanged` CAS
    /// condition. `SlowDown` tells the caller to retry rather than treat
    /// the lost race as a hard failure, matching upstream.
    async fn advance_state(
        &self,
        hash: Hash,
        from: FragmentState,
        to: FragmentState,
    ) -> Result<(), StoreError> {
        let result = sqlx::query("UPDATE fragment_state SET state = $1 WHERE hash = $2 AND state = $3")
            .bind(to.as_i16())
            .bind(hash.data().as_slice())
            .bind(from.as_i16())
            .execute(&self.pool)
            .await
            .map_err(pg_err)?;

        if result.rows_affected() == 1 {
            Ok(())
        } else {
            Err(StoreError::from(SlowDown))
        }
    }

    async fn revive_state(&self, hash: Hash) -> Result<(), StoreError> {
        sqlx::query("UPDATE fragment_state SET state = $1 WHERE hash = $2")
            .bind(FragmentState::Stored.as_i16())
            .bind(hash.data().as_slice())
            .execute(&self.pool)
            .await
            .map_err(pg_err)?;
        Ok(())
    }

    // ---- S3 primitives --------------------------------------------------

    async fn write_payload_and_state(
        &self,
        hash: Hash,
        fragment: Fragment,
        payload: Bytes,
    ) -> Result<(), StoreError> {
        if payload.len() != fragment.size_payload as usize {
            return Err(StoreError::internal(format!(
                "payload size {} does not match fragment size_payload {} for {hash}",
                payload.len(),
                fragment.size_payload
            )));
        }

        self.s3
            .put_object(
                &self.bucket,
                &Self::s3_key(hash),
                payload,
                Some(to_object_metadata(&fragment)),
            )
            .await
            .map_err(|e| s3_err(e, "S3 put_object failed"))?;

        match self.publish_state(hash).await? {
            FragmentState::Stored => Ok(()),
            FragmentState::Obliterating => {
                info!(%hash, "Payload uploaded while an obliteration holds the hash; retry");
                Err(StoreError::from(SlowDown))
            }
            FragmentState::Obliterated => {
                info!(%hash, "Payload revives a tombstoned hash");
                self.revive_state(hash).await
            }
        }
    }

    async fn delete_payload(&self, hash: Hash) -> Result<(), StoreError> {
        self.s3
            .delete_object(&self.bucket, &Self::s3_key(hash), None)
            .await
            .map_err(|e| s3_err(e, "S3 delete_object failed"))?;
        Ok(())
    }

    async fn load(&self, hash: Hash) -> Result<(Fragment, Bytes), StoreError> {
        let key = Self::s3_key(hash);
        let mut output = self.s3.get_object(&self.bucket, &key, None).await.map_err(|e| {
            if is_missing_object(&e) {
                StoreError::from(AddressNotFound::from(Address::zero_context_hash(hash)))
            } else {
                s3_err(e, "S3 get_object failed")
            }
        })?;

        let fragment = from_object_metadata(output.metadata())
            .map_err(|e| StoreError::internal_with_context(e, "S3 object carries no usable fragment metadata"))?;
        lore_storage::validate_fragment_size(&fragment)?;

        const MAX_OBJECT_SIZE: usize = FRAGMENT_SIZE_THRESHOLD;
        let mut buffer = BytesMut::with_capacity((fragment.size_payload as usize).min(MAX_OBJECT_SIZE));
        while let Some(chunk) = output.body.next().await {
            let chunk = chunk
                .map_err(|e| StoreError::internal_with_context(e, "failed reading S3 response body"))?;
            buffer.extend_from_slice(chunk.as_ref());
        }

        if buffer.len() != fragment.size_payload as usize {
            return Err(StoreError::internal(format!(
                "size mismatch loading {hash}: got {} bytes, fragment declares {}",
                buffer.len(),
                fragment.size_payload
            )));
        }

        Ok((stored_durable(fragment), buffer.freeze()))
    }

    async fn head_fragment(&self, hash: Hash) -> Result<Fragment, StoreError> {
        let output = self
            .s3
            .head_object(&self.bucket, &Self::s3_key(hash))
            .await
            .map_err(|e| {
                if is_missing_object(&e) {
                    StoreError::from(AddressNotFound::from(Address::zero_context_hash(hash)))
                } else {
                    s3_err(e, "S3 head_object failed")
                }
            })?;

        let fragment = from_object_metadata(output.metadata())
            .map_err(|e| StoreError::internal_with_context(e, "S3 object carries no usable fragment metadata"))?;
        Ok(stored_durable(fragment))
    }
}

#[async_trait]
impl ImmutableStoreTrait for PgR2ImmutableStore {
    /// Nothing on disk to claim.
    async fn hold_for_command(self: Arc<Self>) -> Result<Option<StoreGuard>, StoreError> {
        Ok(None)
    }

    /// Durable storage for every tenant at once — a payload is only ever
    /// served to the partition that holds an association for it. Same
    /// reasoning as upstream's `AwsImmutableStore`: the bucket and the
    /// Postgres tables are both shared across every partition.
    fn isolates_partitions(&self) -> bool {
        true
    }

    /// The exact association is also all this store reads: establishing a
    /// weaker (but cheaper) `MatchPartition` would cost a query per address,
    /// which `query`'s batching already avoids paying.
    fn query_scope(&self) -> StoreMatch {
        StoreMatch::MatchFull
    }

    async fn query(
        self: Arc<Self>,
        partition: Partition,
        addresses: &[Address],
        results: &mut [StoreMatchResult],
    ) -> Result<(), StoreError> {
        debug_assert_eq!(addresses.len(), results.len());

        // One batched existence read for every address's (hash, partition,
        // context) tuple, and one batched state read for every distinct
        // hash among them — two round trips total, however many addresses
        // are being resolved.
        let hashes: Vec<&[u8]> = addresses.iter().map(|a| a.hash.data().as_slice()).collect();
        let partitions: Vec<&[u8]> = addresses.iter().map(|_| partition.data().as_slice()).collect();
        let contexts: Vec<&[u8]> = addresses.iter().map(|a| a.context.data().as_slice()).collect();

        let assoc_rows = sqlx::query(
            "SELECT hash, context FROM fragment_associations \
             WHERE (hash, partition, context) IN ( \
                 SELECT * FROM UNNEST($1::bytea[], $2::bytea[], $3::bytea[]) \
             )",
        )
        .bind(&hashes)
        .bind(&partitions)
        .bind(&contexts)
        .fetch_all(&self.pool)
        .await
        .map_err(pg_err)?;

        let associated: std::collections::HashSet<(Vec<u8>, Vec<u8>)> = assoc_rows
            .into_iter()
            .map(|r| (r.get::<Vec<u8>, _>("hash"), r.get::<Vec<u8>, _>("context")))
            .collect();

        let distinct_hashes: Vec<&[u8]> = addresses
            .iter()
            .map(|a| a.hash.data().as_slice())
            .collect::<std::collections::HashSet<_>>()
            .into_iter()
            .collect();

        let state_rows = sqlx::query("SELECT hash, state FROM fragment_state WHERE hash = ANY($1)")
            .bind(&distinct_hashes)
            .fetch_all(&self.pool)
            .await
            .map_err(pg_err)?;

        let states: std::collections::HashMap<Vec<u8>, FragmentState> = state_rows
            .into_iter()
            .map(|r| {
                (
                    r.get::<Vec<u8>, _>("hash"),
                    FragmentState::from_i16(r.get::<i16, _>("state")),
                )
            })
            .collect();

        for (address, result) in addresses.iter().zip(results.iter_mut()) {
            let key = (address.hash.data().to_vec(), address.context.data().to_vec());
            let state = states.get(address.hash.data().as_slice()).copied();

            *result = if associated.contains(&key) && state == Some(FragmentState::Stored) {
                StoreMatchResult {
                    match_made: StoreMatch::MatchFull,
                    partition,
                    context: address.context,
                    stored_local: false,
                    stored_durable: true,
                }
            } else {
                StoreMatchResult::default()
            };
        }

        Ok(())
    }

    async fn get_metadata(
        self: Arc<Self>,
        partition: Partition,
        address: Address,
    ) -> Result<StoreGetData, StoreError> {
        let miss = StoreGetData::default();

        let (associated, state) =
            tokio::join!(self.exists(partition, address), self.load_state(address.hash));

        if !associated? {
            return Ok(miss);
        }

        match state? {
            Some(FragmentState::Stored) => {
                let fragment = self.head_fragment(address.hash).await?;
                Ok(StoreGetData::metadata(fragment, StoreMatch::MatchFull, partition))
            }
            Some(FragmentState::Obliterating | FragmentState::Obliterated) | None => Ok(miss),
        }
    }

    async fn get(
        self: Arc<Self>,
        partition: Partition,
        address: Address,
    ) -> Result<StoreGetData, StoreError> {
        let (associated, load_result) =
            tokio::join!(self.exists(partition, address), self.load(address.hash));

        if !associated? {
            return Err(StoreError::from(AddressNotFound::from(address)));
        }

        let (fragment, payload) = load_result?;
        lore_storage::validate_fragment_payload(&fragment, payload.len())?;
        Ok(StoreGetData {
            fragment,
            match_made: StoreMatch::MatchFull,
            partition,
            payload: Some(payload),
            content: None,
        })
    }

    async fn put(
        self: Arc<Self>,
        partition: Partition,
        address: Address,
        mut fragment: Fragment,
        payload: Option<Bytes>,
        _force: bool,
    ) -> Result<(), StoreError> {
        sanitise_fragment_behavior_flags(&mut fragment);

        if let Some(payload) = payload.as_ref() {
            lore_storage::validate_fragment_payload(&fragment, payload.len())?;
        } else {
            lore_storage::validate_fragment_size(&fragment)?;
        }

        let probe = if self.force_write {
            (None, false)
        } else {
            let (associated, state) =
                tokio::join!(self.exists(partition, address), self.load_state(address.hash));
            (state?, associated?)
        };

        match probe {
            (Some(FragmentState::Obliterating), _) => {
                info!(%address, "Put raced an in-progress obliteration");
                Err(StoreError::from(SlowDown))
            }
            (Some(FragmentState::Stored), true) => Ok(()),
            (Some(FragmentState::Stored), false) if payload.is_some() => {
                self.associate_fragment(partition, address).await
            }
            (Some(FragmentState::Stored), false) => {
                Err(StoreError::internal("Payload buffer required"))
            }
            _ => match payload {
                Some(payload) => {
                    self.write_payload_and_state(address.hash, fragment, payload)
                        .await?;
                    self.associate_fragment(partition, address).await
                }
                None => Err(StoreError::internal("Payload buffer required")),
            },
        }
    }

    async fn obliterate(
        self: Arc<Self>,
        partition: Partition,
        address: Address,
        stats: Arc<StoreObliterateStats>,
    ) -> Result<(), StoreError> {
        let Some(state) = self.load_state(address.hash).await? else {
            info!(%address, "No fragment state, nothing to obliterate");
            return Ok(());
        };

        if state.is_obliteration() {
            // The payload is someone else's to reclaim, but this partition must
            // still stop naming the content.
            info!(%address, "Already being, or already, obliterated; deleting the association only");
            return self.delete_association(partition, address).await;
        }

        // The reference goes first: once this returns, this partition no
        // longer names the content. Everything after it is reclamation.
        self.delete_association(partition, address).await?;
        stats
            .num_fragments
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);

        self.advance_state(address.hash, FragmentState::Stored, FragmentState::Obliterating)
            .await?;
        info!(%address, "Acquired obliteration mark");

        // A writer that raced the first delete and recreated the
        // association while the hash still looked live is turned away by
        // this second delete plus the mark now being up.
        self.delete_association(partition, address).await?;

        tokio::time::sleep(self.obliteration_drain).await;

        if self.has_associations(address.hash).await? {
            info!(%address, "Still associated elsewhere; releasing the obliteration mark");
            return self
                .advance_state(address.hash, FragmentState::Obliterating, FragmentState::Stored)
                .await
                .inspect_err(|e| warn!(?e, "Failed to release the obliteration mark"));
        }

        self.delete_payload(address.hash).await?;
        stats
            .num_payloads
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);

        self.advance_state(address.hash, FragmentState::Obliterating, FragmentState::Obliterated)
            .await
            .inspect_err(|e| warn!(?e, "Failed to finalize obliterate"))
    }

    async fn copy(
        self: Arc<Self>,
        source_partition: Partition,
        source_address: Address,
        destination_partition: Partition,
        destination_context: Context,
        _behavior: CopyBehavior,
    ) -> Result<(), StoreError> {
        let destination_address = Address {
            hash: source_address.hash,
            context: destination_context,
        };

        let present = if source_address.context.is_zero() {
            self.has_partition_association(source_partition, source_address.hash)
                .await?
        } else {
            self.exists(source_partition, source_address).await?
        };
        if !present {
            return Err(StoreError::from(AddressNotFound::from(source_address)));
        }

        self.associate_fragment(destination_partition, destination_address)
            .await
    }

    // ---- No local cache tier, so nothing to collect ---------------------
    // Mirrors `AwsImmutableStore` exactly: these are no-ops there too, since
    // a pure remote store (R2 + Postgres, same as S3 + DynamoDB) has no
    // local disk cache to evict from or compact.

    async fn evict(
        self: Arc<Self>,
        _max_capacity: usize,
        _sync_data: bool,
        _sink: Option<lore_storage::gc_event::GcEventSinkRef>,
    ) -> Result<usize, StoreError> {
        Ok(0)
    }

    async fn compact(
        self: Arc<Self>,
        _max_size: usize,
        _at: Option<usize>,
        _sync_data: bool,
        _sink: Option<lore_storage::gc_event::GcEventSinkRef>,
    ) -> Result<Option<usize>, StoreError> {
        Ok(None)
    }

    async fn compact_resume_at(self: Arc<Self>) -> Option<usize> {
        None
    }

    async fn verify(self: Arc<Self>, _heal: bool) -> Result<(), StoreError> {
        Ok(())
    }

    async fn flush(self: Arc<Self>, _options: FlushOptions) -> Result<(), StoreError> {
        Ok(())
    }

    fn max_query_batch(&self) -> Option<usize> {
        // Postgres has no hard batch ceiling like DynamoDB's BatchGetItem;
        // callers still shouldn't hand this an unbounded slice, so keep a
        // generous but real limit.
        Some(1000)
    }
}
