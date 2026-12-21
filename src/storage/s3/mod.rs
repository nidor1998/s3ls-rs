pub mod client_builder;

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use anyhow::Result;
use async_trait::async_trait;
use aws_sdk_s3::Client;
use aws_sdk_s3::error::SdkError;
use aws_sdk_s3::types::RequestPayer;
use aws_smithy_types::error::display::DisplayErrorContext;
use aws_smithy_types::error::metadata::ProvideErrorMetadata;
use tokio::sync::mpsc::Sender;
use tokio::task::JoinSet;
use tracing::debug;

use crate::config::ClientConfig;
use crate::storage::StorageTrait;
use crate::types::token::PipelineCancellationToken;
use crate::types::{EXPRESS_ONEZONE_ACCESS_POINT_SUFFIX, ListEntry, S3Object, VersionInfo};
use leaky_bucket::RateLimiter;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

const EXPRESS_ONEZONE_STORAGE_SUFFIX: &str = "--x-s3";

/// Whether to use ListObjectsV2 or ListObjectVersions.
#[derive(Clone, Copy)]
pub(crate) enum ListingMode {
    Objects,
    Versions,
}

/// A single page of listing results from S3.
pub(crate) struct ListPage {
    pub objects: Vec<ListEntry>,
    pub sub_prefixes: Vec<String>,
    pub is_truncated: bool,
    pub continuation_token: Option<String>,
    pub key_marker: Option<String>,
    pub version_id_marker: Option<String>,
}

/// Trait abstracting the page-fetching call so the listing algorithm can be tested
/// without a real S3 client.
#[async_trait]
#[allow(clippy::too_many_arguments)]
pub(crate) trait PageFetcher: Send + Sync {
    async fn fetch_page(
        &self,
        mode: ListingMode,
        max_keys: i32,
        prefix: Option<&str>,
        delimiter: Option<&str>,
        continuation_token: Option<&str>,
        key_marker: Option<&str>,
        version_id_marker: Option<&str>,
    ) -> Result<ListPage>;
}

// ---------------------------------------------------------------------------
// S3PageFetcher — real AWS SDK implementation of PageFetcher
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct S3PageFetcher {
    client: Client,
    bucket: String,
    request_payer: Option<RequestPayer>,
    fetch_owner: bool,
    fetch_restore_status: bool,
}

impl S3PageFetcher {
    async fn fetch_list_objects_page(
        &self,
        max_keys: i32,
        prefix: Option<&str>,
        delimiter: Option<&str>,
        continuation_token: Option<&str>,
    ) -> Result<ListPage> {
        tracing::trace!(
            bucket = %self.bucket,
            prefix = ?prefix,
            delimiter = ?delimiter,
            max_keys,
            continuation_token = ?continuation_token,
            "ListObjectsV2 request"
        );
        let mut req = self
            .client
            .list_objects_v2()
            .bucket(&self.bucket)
            .max_keys(max_keys);

        if let Some(prefix) = prefix {
            req = req.prefix(prefix);
        }
        if let Some(delimiter) = delimiter {
            req = req.delimiter(delimiter);
        }
        if let Some(token) = continuation_token {
            req = req.continuation_token(token);
        }
        if let Some(ref payer) = self.request_payer {
            req = req.request_payer(payer.clone());
        }
        if self.fetch_owner {
            req = req.fetch_owner(true);
        }
        if self.fetch_restore_status {
            req = req.optional_object_attributes(
                aws_sdk_s3::types::OptionalObjectAttributes::RestoreStatus,
            );
        }

        let response = req.send().await.map_err(|e| {
            let (code, msg) = extract_sdk_error_details(&e);
            tracing::error!(
                bucket = %self.bucket,
                prefix = ?prefix,
                s3_error_code = %code,
                s3_error_message = %msg,
                "S3 ListObjectsV2 API call failed"
            );
            anyhow::anyhow!(e).context(format!(
                "S3 ListObjectsV2 failed for s3://{}/{}",
                self.bucket,
                prefix.unwrap_or("")
            ))
        })?;

        let objects: Vec<ListEntry> = response
            .contents()
            .iter()
            .filter_map(convert_object)
            .collect();

        let sub_prefixes: Vec<String> = response
            .common_prefixes()
            .iter()
            .filter_map(|cp| cp.prefix().map(|p| p.to_string()))
            .collect();

        Ok(ListPage {
            objects,
            sub_prefixes,
            is_truncated: response.is_truncated() == Some(true),
            continuation_token: response.next_continuation_token().map(|s| s.to_string()),
            key_marker: None,
            version_id_marker: None,
        })
    }

    async fn fetch_list_versions_page(
        &self,
        max_keys: i32,
        prefix: Option<&str>,
        delimiter: Option<&str>,
        key_marker: Option<&str>,
        version_id_marker: Option<&str>,
    ) -> Result<ListPage> {
        tracing::trace!(
            bucket = %self.bucket,
            prefix = ?prefix,
            delimiter = ?delimiter,
            max_keys,
            key_marker = ?key_marker,
            version_id_marker = ?version_id_marker,
            "ListObjectVersions request"
        );
        let mut req = self
            .client
            .list_object_versions()
            .bucket(&self.bucket)
            .max_keys(max_keys);

        if let Some(prefix) = prefix {
            req = req.prefix(prefix);
        }
        if let Some(delimiter) = delimiter {
            req = req.delimiter(delimiter);
        }
        if let Some(marker) = key_marker {
            req = req.key_marker(marker);
        }
        if let Some(marker) = version_id_marker {
            req = req.version_id_marker(marker);
        }
        if let Some(ref payer) = self.request_payer {
            req = req.request_payer(payer.clone());
        }
        // ListObjectVersions always returns Owner, so no fetch_owner toggle.
        // RestoreStatus, however, must be opted into via OptionalObjectAttributes.
        if self.fetch_restore_status {
            req = req.optional_object_attributes(
                aws_sdk_s3::types::OptionalObjectAttributes::RestoreStatus,
            );
        }

        let response = req.send().await.map_err(|e| {
            let (code, msg) = extract_sdk_error_details(&e);
            tracing::error!(
                bucket = %self.bucket,
                prefix = ?prefix,
                s3_error_code = %code,
                s3_error_message = %msg,
                "S3 ListObjectVersions API call failed"
            );
            anyhow::anyhow!(e).context(format!(
                "S3 ListObjectVersions failed for s3://{}/{}",
                self.bucket,
                prefix.unwrap_or("")
            ))
        })?;

        let mut objects: Vec<ListEntry> = Vec::new();

        for version in response.versions() {
            if let Some(entry) = convert_object_version(version) {
                objects.push(entry);
            }
        }

        for marker in response.delete_markers() {
            if let Some(entry) = convert_delete_marker(marker) {
                objects.push(entry);
            }
        }

        let sub_prefixes: Vec<String> = response
            .common_prefixes()
            .iter()
            .filter_map(|cp| cp.prefix().map(|p| p.to_string()))
            .collect();

        Ok(ListPage {
            objects,
            sub_prefixes,
            is_truncated: response.is_truncated() == Some(true),
            continuation_token: None,
            key_marker: response.next_key_marker().map(|s| s.to_string()),
            version_id_marker: response.next_version_id_marker().map(|s| s.to_string()),
        })
    }
}

#[async_trait]
impl PageFetcher for S3PageFetcher {
    async fn fetch_page(
        &self,
        mode: ListingMode,
        max_keys: i32,
        prefix: Option<&str>,
        delimiter: Option<&str>,
        continuation_token: Option<&str>,
        key_marker: Option<&str>,
        version_id_marker: Option<&str>,
    ) -> Result<ListPage> {
        match mode {
            ListingMode::Objects => {
                self.fetch_list_objects_page(max_keys, prefix, delimiter, continuation_token)
                    .await
            }
            ListingMode::Versions => {
                self.fetch_list_versions_page(
                    max_keys,
                    prefix,
                    delimiter,
                    key_marker,
                    version_id_marker,
                )
                .await
            }
        }
    }
}

// ---------------------------------------------------------------------------
// ListingEngine — the listing algorithm, parameterized over any PageFetcher
// ---------------------------------------------------------------------------

#[derive(Clone)]
pub(crate) struct ListingEngine<F: PageFetcher + Clone> {
    fetcher: F,
    bucket: String,
    prefix: Option<String>,
    delimiter: Option<String>,
    cancellation_token: PipelineCancellationToken,
    max_parallel_listings: u16,
    max_parallel_listing_max_depth: u16,
    allow_parallel_listings_in_express_one_zone: bool,
    listing_worker_semaphore: Arc<tokio::sync::Semaphore>,
    max_depth: Option<u16>,
    rate_limiter: Option<Arc<RateLimiter>>,
    api_call_counter: Arc<AtomicU64>,
}

impl<F: PageFetcher + Clone + 'static> ListingEngine<F> {
    /// Returns true if the bucket is a directory bucket or an access point
    /// for one: both list Express One Zone objects.
    fn is_express_onezone_storage(&self) -> bool {
        self.bucket.ends_with(EXPRESS_ONEZONE_STORAGE_SUFFIX)
            || self.bucket.ends_with(EXPRESS_ONEZONE_ACCESS_POINT_SUFFIX)
    }

    /// Acquire a rate limiter token before making an S3 API call.
    /// Returns `true` if cancelled while waiting.
    async fn acquire_rate_limit(&self) -> bool {
        if let Some(ref rate_limiter) = self.rate_limiter {
            tokio::select! {
                _ = rate_limiter.acquire_one() => false,
                _ = self.cancellation_token.cancelled() => true,
            }
        } else {
            false
        }
    }

    /// Fetch one page, giving up as soon as the pipeline is cancelled.
    ///
    /// Returns `Ok(None)` when cancellation arrives while the request is in
    /// flight. Without this race, Ctrl+C had no effect until the request
    /// returned: a stalled connection (the SDK sets no read or operation
    /// timeout by default) could not be interrupted at all, and a request in
    /// retry backoff delayed shutdown until every attempt was exhausted.
    /// Dropping the fetch future aborts the underlying HTTP request.
    ///
    /// The fetch is polled first (`biased`), so a page that is already
    /// available is never discarded in favor of a simultaneous cancellation.
    #[allow(clippy::too_many_arguments)]
    async fn fetch_page_unless_cancelled(
        &self,
        mode: ListingMode,
        max_keys: i32,
        prefix: Option<&str>,
        delimiter: Option<&str>,
        continuation_token: Option<&str>,
        key_marker: Option<&str>,
        version_id_marker: Option<&str>,
    ) -> Result<Option<ListPage>> {
        self.api_call_counter.fetch_add(1, Ordering::Relaxed);
        tokio::select! {
            biased;
            page = self.fetcher.fetch_page(
                mode,
                max_keys,
                prefix,
                delimiter,
                continuation_token,
                key_marker,
                version_id_marker,
            ) => page.map(Some),
            _ = self.cancellation_token.cancelled() => Ok(None),
        }
    }

    /// Send a batch of entries to the channel, returning `true` if sending
    /// should stop (cancellation or receiver dropped).
    /// When `max_depth` is set, entries beyond the depth limit are replaced
    /// by synthetic CommonPrefix entries at the boundary depth.
    async fn send_listed_entries(
        &self,
        entries: Vec<ListEntry>,
        sender: &Sender<ListEntry>,
        mut emitted_prefixes: Option<&mut std::collections::HashSet<String>>,
    ) -> Result<bool> {
        for entry in entries {
            if self.cancellation_token.is_cancelled() {
                return Ok(true);
            }
            if let Some(max_depth) = self.max_depth
                && let Some(depth) = self.key_depth(entry.key())
                && depth > max_depth
            {
                // Synthesize a CommonPrefix at the boundary depth
                if let (Some(prefix_at_boundary), Some(seen)) = (
                    self.prefix_at_depth(entry.key(), max_depth),
                    emitted_prefixes.as_deref_mut(),
                ) && seen.insert(prefix_at_boundary.clone())
                    && sender
                        .send(ListEntry::CommonPrefix(prefix_at_boundary))
                        .await
                        .is_err()
                {
                    return Ok(true);
                }
                continue;
            }
            if sender.send(entry).await.is_err() {
                return Ok(true); // receiver dropped
            }
        }
        Ok(false)
    }

    /// Calculate the depth of a key relative to the engine's prefix.
    /// Depth = (number of "/" in the relative part of the key) + 1.
    /// Returns None if the key doesn't start with the prefix.
    ///
    /// A trailing "/" on the key (directory-marker object) is stripped
    /// before counting, so "foo/bar/" under prefix "foo/" has the same
    /// depth (1) as "foo/bar.txt" — they're at the same hierarchical
    /// level.
    fn key_depth(&self, key: &str) -> Option<u16> {
        let prefix = self.prefix.as_deref().unwrap_or("");
        let relative = key.strip_prefix(prefix)?;
        if relative.is_empty() {
            return None; // key IS the prefix, not an object under it
        }
        // Strip a single trailing "/" so directory-marker objects are
        // counted at the same depth as regular objects in the same "folder".
        let counted = relative.strip_suffix('/').unwrap_or(relative);
        let slash_count = counted.matches('/').count();
        // "file.txt"      => 0 slashes => depth 1
        // "sub/"          => 0 slashes => depth 1 (directory marker, same level)
        // "a/file.txt"    => 1 slash  => depth 2
        Some(slash_count as u16 + 1)
    }

    /// Extract the prefix at a given depth boundary from a key.
    /// For key "p/a/b/file.txt" with engine prefix "p/" and max_depth=1,
    /// the boundary prefix is "p/a/" (the first directory component beyond
    /// the depth limit, ending with "/").
    fn prefix_at_depth(&self, key: &str, max_depth: u16) -> Option<String> {
        let prefix = self.prefix.as_deref().unwrap_or("");
        let relative = key.strip_prefix(prefix)?;
        // Find the (max_depth)th "/" in the relative part
        let mut slash_count = 0u16;
        for (i, ch) in relative.char_indices() {
            if ch == '/' {
                slash_count += 1;
                if slash_count == max_depth {
                    return Some(format!("{}{}", prefix, &relative[..=i]));
                }
            }
        }
        None
    }

    /// Decide whether to use parallel or sequential listing, then dispatch.
    pub(crate) async fn list_dispatch(
        &self,
        mode: ListingMode,
        sender: &Sender<ListEntry>,
        max_keys: i32,
    ) -> Result<()> {
        let use_parallel = self.max_parallel_listings > 1
            && self.delimiter.is_none() // recursive mode
            && (!self.is_express_onezone_storage()
                || self.allow_parallel_listings_in_express_one_zone);

        if use_parallel {
            debug!(
                bucket = %self.bucket,
                max_parallel = self.max_parallel_listings,
                max_depth = self.max_parallel_listing_max_depth,
                "Using parallel listing"
            );
            let permit = self
                .listing_worker_semaphore
                .clone()
                .acquire_owned()
                .await
                .expect("listing semaphore closed unexpectedly");
            self.list_with_parallel(mode, sender, max_keys, self.prefix.clone(), 0, permit)
                .await
        } else {
            debug!(bucket = %self.bucket, "Using sequential listing");
            self.list_sequential(
                mode,
                sender,
                max_keys,
                self.prefix.clone(),
                self.delimiter.clone(),
            )
            .await
        }
    }

    /// Sequential listing: paginate through all results for the given prefix/delimiter.
    async fn list_sequential(
        &self,
        mode: ListingMode,
        sender: &Sender<ListEntry>,
        max_keys: i32,
        prefix: Option<String>,
        delimiter: Option<String>,
    ) -> Result<()> {
        let mut continuation_token: Option<String> = None;
        let mut key_marker: Option<String> = None;
        let mut version_id_marker: Option<String> = None;
        let mut emitted_prefixes = std::collections::HashSet::new();

        loop {
            if self.cancellation_token.is_cancelled() {
                debug!("list_sequential cancelled");
                break;
            }

            if self.acquire_rate_limit().await {
                debug!("list_sequential rate-limit wait cancelled");
                break;
            }
            let Some(page) = self
                .fetch_page_unless_cancelled(
                    mode,
                    max_keys,
                    prefix.as_deref(),
                    delimiter.as_deref(),
                    continuation_token.as_deref(),
                    key_marker.as_deref(),
                    version_id_marker.as_deref(),
                )
                .await?
            else {
                debug!("list_sequential cancelled during an in-flight request");
                break;
            };

            // Send objects (with synthetic CommonPrefix for keys beyond max_depth)
            if self
                .send_listed_entries(page.objects, sender, Some(&mut emitted_prefixes))
                .await?
            {
                return Ok(());
            }

            // Send common prefixes
            let prefix_entries: Vec<ListEntry> = page
                .sub_prefixes
                .iter()
                .map(|p| ListEntry::CommonPrefix(p.clone()))
                .collect();
            if self
                .send_listed_entries(prefix_entries, sender, Some(&mut emitted_prefixes))
                .await?
            {
                return Ok(());
            }

            // Check for more pages
            if page.is_truncated {
                match mode {
                    ListingMode::Objects => {
                        let next_token = page.continuation_token;
                        if next_token.is_none() {
                            anyhow::bail!(
                                "S3 returned truncated response but no continuation token for s3://{}/{}",
                                self.bucket,
                                self.prefix.as_deref().unwrap_or("")
                            );
                        }
                        // A buggy S3-compatible endpoint that returns the same
                        // token forever would otherwise loop indefinitely.
                        if next_token == continuation_token {
                            anyhow::bail!(
                                "S3 returned the same continuation token twice for s3://{}/{}; \
                                 refusing to loop. This is likely a bug in the S3-compatible endpoint.",
                                self.bucket,
                                self.prefix.as_deref().unwrap_or("")
                            );
                        }
                        continuation_token = next_token;
                    }
                    ListingMode::Versions => {
                        let next_key_marker = page.key_marker;
                        let next_version_id_marker = page.version_id_marker;
                        if next_key_marker.is_none() {
                            anyhow::bail!(
                                "S3 returned truncated response but no next key marker for s3://{}/{}",
                                self.bucket,
                                self.prefix.as_deref().unwrap_or("")
                            );
                        }
                        if next_key_marker == key_marker
                            && next_version_id_marker == version_id_marker
                        {
                            anyhow::bail!(
                                "S3 returned the same key/version marker twice for s3://{}/{}; \
                                 refusing to loop. This is likely a bug in the S3-compatible endpoint.",
                                self.bucket,
                                self.prefix.as_deref().unwrap_or("")
                            );
                        }
                        key_marker = next_key_marker;
                        version_id_marker = next_version_id_marker;
                    }
                }
            } else {
                break;
            }
        }

        Ok(())
    }

    /// Parallel listing using recursive prefix discovery with JoinSet.
    fn list_with_parallel<'a>(
        &'a self,
        mode: ListingMode,
        sender: &'a Sender<ListEntry>,
        max_keys: i32,
        prefix: Option<String>,
        depth: u16,
        permit: tokio::sync::OwnedSemaphorePermit,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>> {
        Box::pin(async move {
            if self.cancellation_token.is_cancelled() {
                return Ok(());
            }

            // Content depth limit: at recursion depth D, objects have key-depth D+1.
            // Stop fetching when key-depth would exceed max_depth.
            if let Some(max_depth) = self.max_depth
                && depth >= max_depth
            {
                return Ok(());
            }

            // Beyond max parallel depth: switch to sequential with no
            // delimiter. Hold `permit` across the entire sequential scan so
            // this leaf listing counts against `max_parallel_listings`.
            // Releasing it before the scan (as this once did) let an unbounded
            // number of leaf scans run concurrently, ignoring the concurrency
            // limit. This cannot deadlock: `list_sequential` never acquires
            // another permit, and every parent task releases its own permit
            // before awaiting its children.
            if depth > self.max_parallel_listing_max_depth {
                let result = self
                    .list_sequential(mode, sender, max_keys, prefix, None)
                    .await;
                drop(permit);
                return result;
            }

            let mut current_permit = Some(permit);

            // Paginate at this level with "/" delimiter to discover sub-prefixes
            let mut continuation_token: Option<String> = None;
            let mut key_marker: Option<String> = None;
            let mut version_id_marker: Option<String> = None;
            let mut all_sub_prefixes: Vec<String> = Vec::new();

            loop {
                if self.cancellation_token.is_cancelled() {
                    return Ok(());
                }

                if self.acquire_rate_limit().await {
                    return Ok(());
                }
                let Some(page) = self
                    .fetch_page_unless_cancelled(
                        mode,
                        max_keys,
                        prefix.as_deref(),
                        Some("/"),
                        continuation_token.as_deref(),
                        key_marker.as_deref(),
                        version_id_marker.as_deref(),
                    )
                    .await?
                else {
                    return Ok(());
                };

                // Send objects at this level
                if self.send_listed_entries(page.objects, sender, None).await? {
                    return Ok(());
                }

                // Collect sub-prefixes
                all_sub_prefixes.extend(page.sub_prefixes);

                if page.is_truncated {
                    match mode {
                        ListingMode::Objects => {
                            let next_token = page.continuation_token;
                            if next_token.is_none() {
                                anyhow::bail!(
                                    "S3 returned truncated response but no continuation token for s3://{}/{}",
                                    self.bucket,
                                    self.prefix.as_deref().unwrap_or("")
                                );
                            }
                            if next_token == continuation_token {
                                anyhow::bail!(
                                    "S3 returned the same continuation token twice for s3://{}/{}; \
                                     refusing to loop. This is likely a bug in the S3-compatible endpoint.",
                                    self.bucket,
                                    self.prefix.as_deref().unwrap_or("")
                                );
                            }
                            continuation_token = next_token;
                        }
                        ListingMode::Versions => {
                            let next_key_marker = page.key_marker;
                            let next_version_id_marker = page.version_id_marker;
                            if next_key_marker.is_none() {
                                anyhow::bail!(
                                    "S3 returned truncated response but no next key marker for s3://{}/{}",
                                    self.bucket,
                                    self.prefix.as_deref().unwrap_or("")
                                );
                            }
                            if next_key_marker == key_marker
                                && next_version_id_marker == version_id_marker
                            {
                                anyhow::bail!(
                                    "S3 returned the same key/version marker twice for s3://{}/{}; \
                                     refusing to loop. This is likely a bug in the S3-compatible endpoint.",
                                    self.bucket,
                                    self.prefix.as_deref().unwrap_or("")
                                );
                            }
                            key_marker = next_key_marker;
                            version_id_marker = next_version_id_marker;
                        }
                    }
                } else {
                    break;
                }
            }

            // Release permit before spawning sub-tasks
            drop(current_permit.take());

            // At max_depth boundary: emit sub-prefixes as CommonPrefix entries
            // instead of recursing into them, mimicking non-recursive listing.
            // Send directly to avoid depth filtering in send_listed_entries.
            if let Some(max_depth) = self.max_depth
                && depth + 1 >= max_depth
                && !all_sub_prefixes.is_empty()
            {
                for sub_prefix in all_sub_prefixes {
                    if self.cancellation_token.is_cancelled() {
                        return Ok(());
                    }
                    if sender
                        .send(ListEntry::CommonPrefix(sub_prefix))
                        .await
                        .is_err()
                    {
                        return Ok(());
                    }
                }
                return Ok(());
            }

            // Spawn sub-tasks for each sub-prefix
            if !all_sub_prefixes.is_empty() {
                let mut join_set = JoinSet::new();

                for sub_prefix in all_sub_prefixes {
                    let engine = self.clone();
                    let sender = sender.clone();
                    let next_depth = depth + 1;
                    let sem = self.listing_worker_semaphore.clone();

                    join_set.spawn(async move {
                        let sub_permit = sem
                            .acquire_owned()
                            .await
                            .expect("listing semaphore closed unexpectedly");
                        engine
                            .list_with_parallel(
                                mode,
                                &sender,
                                max_keys,
                                Some(sub_prefix),
                                next_depth,
                                sub_permit,
                            )
                            .await
                    });
                }

                while let Some(result) = join_set.join_next().await {
                    match result {
                        Ok(Ok(())) => {}
                        Ok(Err(e)) => {
                            self.cancellation_token.cancel();
                            return Err(e);
                        }
                        Err(join_err) => {
                            self.cancellation_token.cancel();
                            return Err(anyhow::anyhow!("Listing sub-task panicked: {}", join_err));
                        }
                    }
                }
            }

            Ok(())
        })
    }
}

// ---------------------------------------------------------------------------
// S3Storage — public interface wrapping ListingEngine<S3PageFetcher>
// ---------------------------------------------------------------------------

/// S3-backed implementation of [`StorageTrait`].
#[derive(Clone)]
pub struct S3Storage {
    engine: ListingEngine<S3PageFetcher>,
}

impl S3Storage {
    /// Create a new `S3Storage`.
    ///
    /// When `recursive` is `false`, a delimiter of `"/"` is used so that S3
    /// returns common prefixes (virtual directories). When `recursive` is
    /// `true`, no delimiter is set and all objects under the prefix are
    /// returned.
    #[allow(clippy::too_many_arguments)]
    pub async fn new(
        client_config: &ClientConfig,
        bucket: String,
        prefix: Option<String>,
        recursive: bool,
        cancellation_token: PipelineCancellationToken,
        request_payer: Option<RequestPayer>,
        max_parallel_listings: u16,
        max_parallel_listing_max_depth: u16,
        max_depth: Option<u16>,
        allow_parallel_listings_in_express_one_zone: bool,
        fetch_owner: bool,
        fetch_restore_status: bool,
        rate_limit_api: Option<u32>,
    ) -> Self {
        let client = client_config.create_client_for_bucket(&bucket).await;
        let delimiter = if recursive {
            None
        } else {
            Some("/".to_string())
        };

        let semaphore_size = max_parallel_listings.max(1) as usize;

        let rate_limiter = rate_limit_api.map(|rate_limit_value| {
            let (interval_ms, refill) = rate_limiter_schedule(rate_limit_value);
            Arc::new(
                RateLimiter::builder()
                    .max(rate_limit_value as usize)
                    .initial(rate_limit_value as usize)
                    .interval(Duration::from_millis(interval_ms))
                    .refill(refill)
                    .fair(true)
                    .build(),
            )
        });

        let fetcher = S3PageFetcher {
            client,
            bucket: bucket.clone(),
            request_payer,
            fetch_owner,
            fetch_restore_status,
        };

        let engine = ListingEngine {
            fetcher,
            bucket,
            prefix,
            delimiter,
            cancellation_token,
            max_parallel_listings,
            max_parallel_listing_max_depth,
            allow_parallel_listings_in_express_one_zone,
            listing_worker_semaphore: Arc::new(tokio::sync::Semaphore::new(semaphore_size)),
            max_depth,
            rate_limiter,
            api_call_counter: Arc::new(AtomicU64::new(0)),
        };

        Self { engine }
    }
}

#[async_trait]
impl StorageTrait for S3Storage {
    async fn list_objects(&self, sender: &Sender<ListEntry>, max_keys: i32) -> Result<()> {
        self.engine
            .list_dispatch(ListingMode::Objects, sender, max_keys)
            .await
    }

    async fn list_object_versions(&self, sender: &Sender<ListEntry>, max_keys: i32) -> Result<()> {
        self.engine
            .list_dispatch(ListingMode::Versions, sender, max_keys)
            .await
    }

    fn api_call_count(&self) -> u64 {
        self.engine.api_call_counter.load(Ordering::Relaxed)
    }
}

// ---------------------------------------------------------------------------
// Helper functions
// ---------------------------------------------------------------------------

/// Choose a `(interval_ms, refill)` pair for a leaky-bucket rate limiter that
/// sustains *exactly* `rate` tokens per second.
///
/// `leaky-bucket` adds `refill` tokens every `interval`, so the sustained rate
/// is `refill * 1000 / interval_ms`. To hit `rate` exactly we pick the smallest
/// interval that divides 1000ms and yields a whole-number refill. This keeps
/// common rates smooth (many small refills spread across the second) while
/// awkward rates — e.g. primes coprime to 1000 like 19 — fall back to a single
/// `rate`-token refill once per second. The previous implementation used a
/// fixed `rate / 10` refill, which floored the effective rate to a multiple of
/// 10 (e.g. `--rate-limit-api 19` throttled to 10/s).
///
/// The returned interval is always >= 1ms and the refill always >= 1, so the
/// builder's non-zero invariants hold for every `rate` in the CLI's `10..`
/// range.
fn rate_limiter_schedule(rate: u32) -> (u64, usize) {
    // Divisors of 1000, smallest (smoothest) first. 1000 itself always
    // divides `rate * interval_ms`, so the loop always returns.
    const INTERVALS_MS: [u64; 16] = [
        1, 2, 4, 5, 8, 10, 20, 25, 40, 50, 100, 125, 200, 250, 500, 1000,
    ];
    let rate = rate as u64;
    for &interval_ms in &INTERVALS_MS {
        let tokens = rate * interval_ms;
        if tokens.is_multiple_of(1000) {
            return (interval_ms, (tokens / 1000) as usize);
        }
    }
    // Unreachable (interval_ms == 1000 always satisfies the check above), but
    // fall back to an exact one-second refill rather than panic.
    (1000, rate as usize)
}

/// Extract error code and message from an AWS SDK error.
fn extract_sdk_error_details<
    E: std::fmt::Display + std::error::Error + ProvideErrorMetadata + 'static,
>(
    e: &SdkError<E>,
) -> (String, String) {
    if let Some(service_err) = e.as_service_error() {
        (
            service_err.code().unwrap_or("unknown").to_string(),
            service_err.message().unwrap_or("no message").to_string(),
        )
    } else {
        ("N/A".to_string(), DisplayErrorContext(e).to_string())
    }
}

/// Converts an entry's `LastModified` to [`OffsetDateTime`], warning when the
/// value is outside the supported range (years -9999 to 9999). The entry is
/// then skipped by the caller, so the warning is the only trace of it.
fn entry_last_modified(
    last_modified: Option<&aws_smithy_types::DateTime>,
    key: &str,
    version_id: Option<&str>,
) -> Option<time::OffsetDateTime> {
    let dt = last_modified?;
    let converted = crate::types::datetime::from_aws_datetime(dt);
    if converted.is_none() {
        match version_id {
            Some(version_id) => tracing::warn!(
                key,
                version_id,
                last_modified_secs = dt.secs(),
                "skipping entry: LastModified is outside the supported range (years -9999 to 9999)"
            ),
            None => tracing::warn!(
                key,
                last_modified_secs = dt.secs(),
                "skipping entry: LastModified is outside the supported range (years -9999 to 9999)"
            ),
        }
    }
    converted
}

/// Converts an entry's `RestoreStatus.RestoreExpiryDate` to its listing
/// string, warning when the value is outside the supported range (years
/// -9999 to 9999). The field is then omitted, so the warning is the only
/// trace of it.
fn entry_restore_expiry_date(
    restore_expiry_date: Option<&aws_smithy_types::DateTime>,
    key: &str,
    version_id: Option<&str>,
) -> Option<String> {
    let dt = restore_expiry_date?;
    let Some(converted) = crate::types::datetime::from_aws_datetime(dt) else {
        match version_id {
            Some(version_id) => tracing::warn!(
                key,
                version_id,
                restore_expiry_date_secs = dt.secs(),
                "omitting RestoreExpiryDate: outside the supported range (years -9999 to 9999)"
            ),
            None => tracing::warn!(
                key,
                restore_expiry_date_secs = dt.secs(),
                "omitting RestoreExpiryDate: outside the supported range (years -9999 to 9999)"
            ),
        }
        return None;
    };
    Some(crate::types::datetime::format_rfc3339_secs(
        &converted, false,
    ))
}

/// Convert an AWS SDK `Object` into a [`ListEntry`].
fn convert_object(object: &aws_sdk_s3::types::Object) -> Option<ListEntry> {
    let key = object.key()?.to_string();
    let size = object.size().unwrap_or(0).max(0) as u64;
    let last_modified = entry_last_modified(object.last_modified(), &key, None)?;
    let e_tag = object.e_tag().unwrap_or_default().to_string();
    let storage_class = object.storage_class().map(|sc| sc.as_str().to_string());
    let checksum_algorithm: Vec<String> = object
        .checksum_algorithm()
        .iter()
        .map(|a| a.as_str().to_string())
        .collect();
    let checksum_type = object.checksum_type().map(|ct| ct.as_str().to_string());
    let owner_display_name = object
        .owner()
        .and_then(|o| o.display_name())
        .map(|s| s.to_string());
    let owner_id = object.owner().and_then(|o| o.id()).map(|s| s.to_string());
    let is_restore_in_progress = object
        .restore_status()
        .and_then(|rs| rs.is_restore_in_progress());
    let restore_expiry_date = entry_restore_expiry_date(
        object
            .restore_status()
            .and_then(|rs| rs.restore_expiry_date()),
        &key,
        None,
    );

    Some(ListEntry::Object(S3Object {
        key,
        size,
        last_modified,
        e_tag,
        storage_class,
        checksum_algorithm,
        checksum_type,
        owner_display_name,
        owner_id,
        is_restore_in_progress,
        restore_expiry_date,
        version_info: None,
    }))
}

/// Convert an AWS SDK `ObjectVersion` into a [`ListEntry`].
fn convert_object_version(version: &aws_sdk_s3::types::ObjectVersion) -> Option<ListEntry> {
    let key = version.key()?.to_string();
    let version_id = version.version_id().unwrap_or("null").to_string();
    let size = version.size().unwrap_or(0).max(0) as u64;
    let last_modified = entry_last_modified(version.last_modified(), &key, Some(&version_id))?;
    let e_tag = version.e_tag().unwrap_or_default().to_string();
    let is_latest = version.is_latest().unwrap_or(false);
    let storage_class = version.storage_class().map(|sc| sc.as_str().to_string());
    let checksum_algorithm: Vec<String> = version
        .checksum_algorithm()
        .iter()
        .map(|a| a.as_str().to_string())
        .collect();
    let checksum_type = version.checksum_type().map(|ct| ct.as_str().to_string());
    let owner_display_name = version
        .owner()
        .and_then(|o| o.display_name())
        .map(|s| s.to_string());
    let owner_id = version.owner().and_then(|o| o.id()).map(|s| s.to_string());
    let is_restore_in_progress = version
        .restore_status()
        .and_then(|rs| rs.is_restore_in_progress());
    let restore_expiry_date = entry_restore_expiry_date(
        version
            .restore_status()
            .and_then(|rs| rs.restore_expiry_date()),
        &key,
        Some(&version_id),
    );

    Some(ListEntry::Object(S3Object {
        key,
        size,
        last_modified,
        e_tag,
        storage_class,
        checksum_algorithm,
        checksum_type,
        owner_display_name,
        owner_id,
        is_restore_in_progress,
        restore_expiry_date,
        version_info: Some(VersionInfo {
            version_id,
            is_latest,
        }),
    }))
}

/// Convert an AWS SDK `DeleteMarkerEntry` into a [`ListEntry`].
fn convert_delete_marker(marker: &aws_sdk_s3::types::DeleteMarkerEntry) -> Option<ListEntry> {
    let key = marker.key()?.to_string();
    let version_id = marker.version_id().unwrap_or("null").to_string();
    let last_modified = entry_last_modified(marker.last_modified(), &key, Some(&version_id))?;
    let is_latest = marker.is_latest().unwrap_or(false);
    let owner_display_name = marker
        .owner()
        .and_then(|o| o.display_name())
        .map(str::to_string);
    let owner_id = marker.owner().and_then(|o| o.id()).map(str::to_string);

    Some(ListEntry::DeleteMarker {
        key,
        version_info: VersionInfo {
            version_id,
            is_latest,
        },
        last_modified,
        owner_display_name,
        owner_id,
    })
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::token::create_pipeline_cancellation_token;
    use std::collections::HashMap;
    use std::sync::Mutex;

    // -----------------------------------------------------------------------
    // MockPageFetcher
    // -----------------------------------------------------------------------

    type PageMap = HashMap<(Option<String>, Option<String>), Vec<ListPage>>;

    /// A mock page fetcher that returns pre-configured pages keyed by
    /// (prefix, delimiter) so parallel listing can get different results
    /// for different sub-prefixes.
    #[derive(Clone)]
    struct MockPageFetcher {
        /// Key: (prefix, delimiter) -> queue of pages to return in order.
        pages: Arc<Mutex<PageMap>>,
    }

    impl MockPageFetcher {
        /// Create a mock that returns the given pages for the default prefix.
        fn from_pages(prefix: Option<&str>, delimiter: Option<&str>, pages: Vec<ListPage>) -> Self {
            let mut map = HashMap::new();
            map.insert(
                (
                    prefix.map(|s| s.to_string()),
                    delimiter.map(|s| s.to_string()),
                ),
                pages,
            );
            Self {
                pages: Arc::new(Mutex::new(map)),
            }
        }

        /// Create a mock with a full map of (prefix, delimiter) -> pages.
        fn from_map(map: PageMap) -> Self {
            Self {
                pages: Arc::new(Mutex::new(map)),
            }
        }
    }

    #[async_trait]
    impl PageFetcher for MockPageFetcher {
        async fn fetch_page(
            &self,
            _mode: ListingMode,
            _max_keys: i32,
            prefix: Option<&str>,
            delimiter: Option<&str>,
            _continuation_token: Option<&str>,
            _key_marker: Option<&str>,
            _version_id_marker: Option<&str>,
        ) -> Result<ListPage> {
            let key = (
                prefix.map(|s| s.to_string()),
                delimiter.map(|s| s.to_string()),
            );
            let mut map = self.pages.lock().unwrap();
            if let Some(queue) = map.get_mut(&key)
                && !queue.is_empty()
            {
                return Ok(queue.remove(0));
            }
            // Default: empty non-truncated page
            Ok(ListPage {
                objects: vec![],
                sub_prefixes: vec![],
                is_truncated: false,
                continuation_token: None,
                key_marker: None,
                version_id_marker: None,
            })
        }
    }

    /// A mock that always returns an error (used for error-propagation tests).
    #[derive(Clone)]
    struct ErrorPageFetcher {
        /// Which prefix triggers the error. None means all prefixes error.
        error_prefix: Option<String>,
        /// Fallback fetcher for non-error prefixes.
        fallback: MockPageFetcher,
    }

    #[async_trait]
    impl PageFetcher for ErrorPageFetcher {
        async fn fetch_page(
            &self,
            mode: ListingMode,
            max_keys: i32,
            prefix: Option<&str>,
            delimiter: Option<&str>,
            continuation_token: Option<&str>,
            key_marker: Option<&str>,
            version_id_marker: Option<&str>,
        ) -> Result<ListPage> {
            if let Some(ref err_prefix) = self.error_prefix {
                if prefix == Some(err_prefix.as_str()) {
                    anyhow::bail!("simulated S3 error for prefix {}", err_prefix);
                }
            } else {
                anyhow::bail!("simulated S3 error");
            }
            self.fallback
                .fetch_page(
                    mode,
                    max_keys,
                    prefix,
                    delimiter,
                    continuation_token,
                    key_marker,
                    version_id_marker,
                )
                .await
        }
    }

    // -----------------------------------------------------------------------
    // Helpers
    // -----------------------------------------------------------------------

    fn make_entry(key: &str) -> ListEntry {
        ListEntry::Object(S3Object {
            key: key.to_string(),
            size: 100,
            last_modified: time::OffsetDateTime::now_utc(),
            e_tag: "\"e\"".to_string(),
            storage_class: None,
            checksum_algorithm: vec![],
            checksum_type: None,
            owner_display_name: None,
            owner_id: None,
            is_restore_in_progress: None,
            restore_expiry_date: None,
            version_info: None,
        })
    }

    fn make_engine<F: PageFetcher + Clone + 'static>(
        fetcher: F,
        bucket: &str,
        prefix: Option<&str>,
        delimiter: Option<&str>,
        max_parallel: u16,
        max_depth: u16,
        allow_express: bool,
    ) -> ListingEngine<F> {
        let token = create_pipeline_cancellation_token();
        make_engine_with_token(
            fetcher,
            bucket,
            prefix,
            delimiter,
            max_parallel,
            max_depth,
            allow_express,
            token,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn make_engine_with_token<F: PageFetcher + Clone + 'static>(
        fetcher: F,
        bucket: &str,
        prefix: Option<&str>,
        delimiter: Option<&str>,
        max_parallel: u16,
        max_depth: u16,
        allow_express: bool,
        token: PipelineCancellationToken,
    ) -> ListingEngine<F> {
        ListingEngine {
            fetcher,
            bucket: bucket.to_string(),
            prefix: prefix.map(|s| s.to_string()),
            delimiter: delimiter.map(|s| s.to_string()),
            cancellation_token: token,
            max_parallel_listings: max_parallel,
            max_parallel_listing_max_depth: max_depth,
            allow_parallel_listings_in_express_one_zone: allow_express,
            listing_worker_semaphore: Arc::new(tokio::sync::Semaphore::new(
                max_parallel.max(1) as usize
            )),
            max_depth: None,
            rate_limiter: None,
            api_call_counter: Arc::new(AtomicU64::new(0)),
        }
    }

    async fn collect_entries(
        engine: &ListingEngine<impl PageFetcher + Clone + 'static>,
        mode: ListingMode,
        max_keys: i32,
    ) -> Result<Vec<ListEntry>> {
        let (tx, mut rx) = tokio::sync::mpsc::channel(100);
        let result = engine.list_dispatch(mode, &tx, max_keys).await;
        drop(tx);
        let mut entries = Vec::new();
        while let Some(e) = rx.recv().await {
            entries.push(e);
        }
        result.map(|()| entries)
    }

    // -----------------------------------------------------------------------
    // Tests
    // -----------------------------------------------------------------------

    // 1. dispatch_uses_sequential_when_non_recursive
    #[tokio::test]
    async fn dispatch_uses_sequential_when_non_recursive() {
        // delimiter is set -> sequential, even with max_parallel > 1
        let fetcher = MockPageFetcher::from_pages(
            Some("prefix/"),
            Some("/"),
            vec![ListPage {
                objects: vec![make_entry("prefix/file.txt")],
                sub_prefixes: vec!["prefix/sub/".to_string()],
                is_truncated: false,
                continuation_token: None,
                key_marker: None,
                version_id_marker: None,
            }],
        );
        let engine = make_engine(fetcher, "bucket", Some("prefix/"), Some("/"), 4, 3, false);

        let entries = collect_entries(&engine, ListingMode::Objects, 1000)
            .await
            .unwrap();
        // Should get the object + the common prefix
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].key(), "prefix/file.txt");
        assert_eq!(entries[1].key(), "prefix/sub/");
    }

    // 2. dispatch_uses_sequential_when_max_parallel_is_1
    #[tokio::test]
    async fn dispatch_uses_sequential_when_max_parallel_is_1() {
        let fetcher = MockPageFetcher::from_pages(
            Some("prefix/"),
            None, // no delimiter in sequential call when recursive
            vec![ListPage {
                objects: vec![make_entry("prefix/a.txt")],
                sub_prefixes: vec![],
                is_truncated: false,
                continuation_token: None,
                key_marker: None,
                version_id_marker: None,
            }],
        );
        // recursive (no delimiter) + max_parallel=1 => sequential
        let engine = make_engine(fetcher, "bucket", Some("prefix/"), None, 1, 3, false);
        let entries = collect_entries(&engine, ListingMode::Objects, 1000)
            .await
            .unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].key(), "prefix/a.txt");
    }

    // 3. dispatch_uses_parallel_when_recursive_and_multiple_workers
    #[tokio::test]
    async fn dispatch_uses_parallel_when_recursive_and_multiple_workers() {
        // Parallel listing first fetches with delimiter "/" at the top level,
        // then recurses into sub-prefixes.
        let mut map: HashMap<(Option<String>, Option<String>), Vec<ListPage>> = HashMap::new();

        // Top-level: returns sub-prefixes a/ and b/, plus one object at root
        map.insert(
            (Some("prefix/".to_string()), Some("/".to_string())),
            vec![ListPage {
                objects: vec![make_entry("prefix/root.txt")],
                sub_prefixes: vec!["prefix/a/".to_string(), "prefix/b/".to_string()],
                is_truncated: false,
                continuation_token: None,
                key_marker: None,
                version_id_marker: None,
            }],
        );

        // Sub-prefix a/
        map.insert(
            (Some("prefix/a/".to_string()), Some("/".to_string())),
            vec![ListPage {
                objects: vec![make_entry("prefix/a/1.txt")],
                sub_prefixes: vec![],
                is_truncated: false,
                continuation_token: None,
                key_marker: None,
                version_id_marker: None,
            }],
        );

        // Sub-prefix b/
        map.insert(
            (Some("prefix/b/".to_string()), Some("/".to_string())),
            vec![ListPage {
                objects: vec![make_entry("prefix/b/2.txt")],
                sub_prefixes: vec![],
                is_truncated: false,
                continuation_token: None,
                key_marker: None,
                version_id_marker: None,
            }],
        );

        let fetcher = MockPageFetcher::from_map(map);
        // recursive (no delimiter) + max_parallel=4 => parallel
        let engine = make_engine(fetcher, "bucket", Some("prefix/"), None, 4, 3, false);
        let entries = collect_entries(&engine, ListingMode::Objects, 1000)
            .await
            .unwrap();

        let mut keys: Vec<String> = entries.iter().map(|e| e.key().to_string()).collect();
        keys.sort();
        assert_eq!(
            keys,
            vec!["prefix/a/1.txt", "prefix/b/2.txt", "prefix/root.txt"]
        );
    }

    // 4. dispatch_uses_sequential_for_express_one_zone
    #[tokio::test]
    async fn dispatch_uses_sequential_for_express_one_zone() {
        // Bucket ends with --x-s3, allow_express=false => sequential
        let fetcher = MockPageFetcher::from_pages(
            Some("prefix/"),
            None,
            vec![ListPage {
                objects: vec![make_entry("prefix/express.txt")],
                sub_prefixes: vec![],
                is_truncated: false,
                continuation_token: None,
                key_marker: None,
                version_id_marker: None,
            }],
        );
        // Note: sequential with recursive (no delimiter in engine) will call with delimiter=None
        let engine = make_engine(
            fetcher,
            "my-bucket--x-s3",
            Some("prefix/"),
            None,
            4,
            3,
            false,
        );
        let entries = collect_entries(&engine, ListingMode::Objects, 1000)
            .await
            .unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].key(), "prefix/express.txt");
    }

    // 4b. dispatch_uses_sequential_for_express_one_zone_access_point
    #[tokio::test]
    async fn dispatch_uses_sequential_for_express_one_zone_access_point() {
        // An access point for directory buckets ends with --xa-s3, allow_express=false => sequential.
        // The fetcher only answers a request without a delimiter (sequential recursive listing).
        let fetcher = MockPageFetcher::from_pages(
            Some("prefix/"),
            None,
            vec![ListPage {
                objects: vec![make_entry("prefix/express.txt")],
                sub_prefixes: vec![],
                is_truncated: false,
                continuation_token: None,
                key_marker: None,
                version_id_marker: None,
            }],
        );
        let engine = make_engine(
            fetcher,
            "my-ap--use1-az4--xa-s3",
            Some("prefix/"),
            None,
            4,
            3,
            false,
        );
        assert!(engine.is_express_onezone_storage());
        let entries = collect_entries(&engine, ListingMode::Objects, 1000)
            .await
            .unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].key(), "prefix/express.txt");
    }

    #[test]
    fn is_express_onezone_storage_test() {
        for (bucket, expected) in [
            ("bucket--x-s3", true),
            ("bucket--xa-s3", true),
            ("bucket-x-s3", false),
            ("bucket--x-s3s", false),
            ("bucket-xa-s3", false),
            ("bucket--xa-s3s", false),
            ("bucket", false),
            ("arn:aws:s3:us-east-1:111111111111:accesspoint/my-ap", false),
        ] {
            let engine = make_engine(
                MockPageFetcher::from_pages(None, None, vec![]),
                bucket,
                None,
                None,
                4,
                3,
                false,
            );
            assert_eq!(engine.is_express_onezone_storage(), expected, "{bucket}");
        }
    }

    // 5. dispatch_uses_parallel_for_express_one_zone_when_allowed
    #[tokio::test]
    async fn dispatch_uses_parallel_for_express_one_zone_when_allowed() {
        let mut map: HashMap<(Option<String>, Option<String>), Vec<ListPage>> = HashMap::new();
        map.insert(
            (Some("prefix/".to_string()), Some("/".to_string())),
            vec![ListPage {
                objects: vec![make_entry("prefix/express.txt")],
                sub_prefixes: vec![],
                is_truncated: false,
                continuation_token: None,
                key_marker: None,
                version_id_marker: None,
            }],
        );
        let fetcher = MockPageFetcher::from_map(map);
        // Express bucket + allow=true + recursive + parallel>1 => parallel
        let engine = make_engine(
            fetcher,
            "my-bucket--x-s3",
            Some("prefix/"),
            None,
            4,
            3,
            true,
        );
        let entries = collect_entries(&engine, ListingMode::Objects, 1000)
            .await
            .unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].key(), "prefix/express.txt");
    }

    // 6. sequential_paginates_through_multiple_pages
    #[tokio::test]
    async fn sequential_paginates_through_multiple_pages() {
        let fetcher = MockPageFetcher::from_pages(
            Some("prefix/"),
            None,
            vec![
                ListPage {
                    objects: vec![make_entry("prefix/1.txt")],
                    sub_prefixes: vec![],
                    is_truncated: true,
                    continuation_token: Some("token1".to_string()),
                    key_marker: None,
                    version_id_marker: None,
                },
                ListPage {
                    objects: vec![make_entry("prefix/2.txt")],
                    sub_prefixes: vec![],
                    is_truncated: true,
                    continuation_token: Some("token2".to_string()),
                    key_marker: None,
                    version_id_marker: None,
                },
                ListPage {
                    objects: vec![make_entry("prefix/3.txt")],
                    sub_prefixes: vec![],
                    is_truncated: false,
                    continuation_token: None,
                    key_marker: None,
                    version_id_marker: None,
                },
            ],
        );
        // max_parallel=1 => sequential
        let engine = make_engine(fetcher, "bucket", Some("prefix/"), None, 1, 3, false);
        let entries = collect_entries(&engine, ListingMode::Objects, 1000)
            .await
            .unwrap();
        let keys: Vec<&str> = entries.iter().map(|e| e.key()).collect();
        assert_eq!(keys, vec!["prefix/1.txt", "prefix/2.txt", "prefix/3.txt"]);
    }

    // 7. sequential_stops_on_cancellation
    #[tokio::test]
    async fn sequential_stops_on_cancellation() {
        // Cancel the token before listing starts => no pages should be fetched at all
        let token = create_pipeline_cancellation_token();
        token.cancel();

        let fetcher = MockPageFetcher::from_pages(
            Some("prefix/"),
            None,
            vec![ListPage {
                objects: vec![make_entry("prefix/1.txt")],
                sub_prefixes: vec![],
                is_truncated: false,
                continuation_token: None,
                key_marker: None,
                version_id_marker: None,
            }],
        );

        let engine =
            make_engine_with_token(fetcher, "bucket", Some("prefix/"), None, 1, 3, false, token);

        let entries = collect_entries(&engine, ListingMode::Objects, 1000)
            .await
            .unwrap();
        // Should have received no entries because token was already cancelled
        assert!(entries.is_empty());
    }

    // 8. sequential_errors_on_truncated_without_token
    #[tokio::test]
    async fn sequential_errors_on_truncated_without_token() {
        let fetcher = MockPageFetcher::from_pages(
            Some("prefix/"),
            None,
            vec![ListPage {
                objects: vec![make_entry("prefix/1.txt")],
                sub_prefixes: vec![],
                is_truncated: true,
                continuation_token: None, // missing!
                key_marker: None,
                version_id_marker: None,
            }],
        );
        let engine = make_engine(fetcher, "bucket", Some("prefix/"), None, 1, 3, false);
        let result = collect_entries(&engine, ListingMode::Objects, 1000).await;
        assert!(result.is_err());
        let err_msg = result.unwrap_err().to_string();
        assert!(
            err_msg.contains("truncated") && err_msg.contains("continuation token"),
            "unexpected error: {}",
            err_msg
        );
    }

    // 8b. sequential_errors_on_duplicate_continuation_token
    #[tokio::test]
    async fn sequential_errors_on_duplicate_continuation_token() {
        // A buggy S3-compatible endpoint that returns the same continuation
        // token twice should be detected and aborted, not looped on forever.
        let fetcher = MockPageFetcher::from_pages(
            Some("prefix/"),
            None,
            vec![
                ListPage {
                    objects: vec![make_entry("prefix/1.txt")],
                    sub_prefixes: vec![],
                    is_truncated: true,
                    continuation_token: Some("stuck-token".to_string()),
                    key_marker: None,
                    version_id_marker: None,
                },
                ListPage {
                    objects: vec![make_entry("prefix/2.txt")],
                    sub_prefixes: vec![],
                    is_truncated: true,
                    continuation_token: Some("stuck-token".to_string()),
                    key_marker: None,
                    version_id_marker: None,
                },
            ],
        );
        let engine = make_engine(fetcher, "bucket", Some("prefix/"), None, 1, 3, false);
        let result = collect_entries(&engine, ListingMode::Objects, 1000).await;
        assert!(result.is_err());
        let err_msg = result.unwrap_err().to_string();
        assert!(
            err_msg.contains("same continuation token"),
            "unexpected error: {}",
            err_msg
        );
    }

    // 8d. parallel_errors_on_duplicate_continuation_token
    #[tokio::test]
    async fn parallel_errors_on_duplicate_continuation_token() {
        // Same defense as 8b but for the parallel prefix-discovery loop in
        // list_with_parallel. Parallel pagination is at (prefix, Some("/")).
        let mut map: HashMap<(Option<String>, Option<String>), Vec<ListPage>> = HashMap::new();
        map.insert(
            (Some("p/".to_string()), Some("/".to_string())),
            vec![
                ListPage {
                    objects: vec![],
                    sub_prefixes: vec!["p/a/".to_string()],
                    is_truncated: true,
                    continuation_token: Some("stuck-token".to_string()),
                    key_marker: None,
                    version_id_marker: None,
                },
                ListPage {
                    objects: vec![],
                    sub_prefixes: vec!["p/b/".to_string()],
                    is_truncated: true,
                    continuation_token: Some("stuck-token".to_string()),
                    key_marker: None,
                    version_id_marker: None,
                },
            ],
        );
        let fetcher = MockPageFetcher::from_map(map);
        // recursive (no delimiter) + max_parallel > 1 => parallel
        let engine = make_engine(fetcher, "bucket", Some("p/"), None, 4, 3, false);
        let result = collect_entries(&engine, ListingMode::Objects, 1000).await;
        assert!(result.is_err());
        let err_msg = result.unwrap_err().to_string();
        assert!(
            err_msg.contains("same continuation token"),
            "unexpected error: {}",
            err_msg
        );
    }

    // 8e. parallel_errors_on_duplicate_versions_marker
    #[tokio::test]
    async fn parallel_errors_on_duplicate_versions_marker() {
        let mut map: HashMap<(Option<String>, Option<String>), Vec<ListPage>> = HashMap::new();
        map.insert(
            (Some("p/".to_string()), Some("/".to_string())),
            vec![
                ListPage {
                    objects: vec![],
                    sub_prefixes: vec!["p/a/".to_string()],
                    is_truncated: true,
                    continuation_token: None,
                    key_marker: Some("k".to_string()),
                    version_id_marker: Some("v".to_string()),
                },
                ListPage {
                    objects: vec![],
                    sub_prefixes: vec!["p/b/".to_string()],
                    is_truncated: true,
                    continuation_token: None,
                    key_marker: Some("k".to_string()),
                    version_id_marker: Some("v".to_string()),
                },
            ],
        );
        let fetcher = MockPageFetcher::from_map(map);
        let engine = make_engine(fetcher, "bucket", Some("p/"), None, 4, 3, false);
        let result = collect_entries(&engine, ListingMode::Versions, 1000).await;
        assert!(result.is_err());
        let err_msg = result.unwrap_err().to_string();
        assert!(
            err_msg.contains("same key/version marker"),
            "unexpected error: {}",
            err_msg
        );
    }

    // 8c. sequential_errors_on_duplicate_versions_marker
    #[tokio::test]
    async fn sequential_errors_on_duplicate_versions_marker() {
        let fetcher = MockPageFetcher::from_pages(
            Some("prefix/"),
            None,
            vec![
                ListPage {
                    objects: vec![make_entry("prefix/1.txt")],
                    sub_prefixes: vec![],
                    is_truncated: true,
                    continuation_token: None,
                    key_marker: Some("k".to_string()),
                    version_id_marker: Some("v".to_string()),
                },
                ListPage {
                    objects: vec![make_entry("prefix/2.txt")],
                    sub_prefixes: vec![],
                    is_truncated: true,
                    continuation_token: None,
                    key_marker: Some("k".to_string()),
                    version_id_marker: Some("v".to_string()),
                },
            ],
        );
        let engine = make_engine(fetcher, "bucket", Some("prefix/"), None, 1, 3, false);
        let result = collect_entries(&engine, ListingMode::Versions, 1000).await;
        assert!(result.is_err());
        let err_msg = result.unwrap_err().to_string();
        assert!(
            err_msg.contains("same key/version marker"),
            "unexpected error: {}",
            err_msg
        );
    }

    // 9. parallel_discovers_sub_prefixes_and_lists_them
    #[tokio::test]
    async fn parallel_discovers_sub_prefixes_and_lists_them() {
        let mut map: HashMap<(Option<String>, Option<String>), Vec<ListPage>> = HashMap::new();

        // Top level with delimiter
        map.insert(
            (Some("p/".to_string()), Some("/".to_string())),
            vec![ListPage {
                objects: vec![],
                sub_prefixes: vec!["p/a/".to_string(), "p/b/".to_string()],
                is_truncated: false,
                continuation_token: None,
                key_marker: None,
                version_id_marker: None,
            }],
        );

        // Sub-prefix a/ with delimiter
        map.insert(
            (Some("p/a/".to_string()), Some("/".to_string())),
            vec![ListPage {
                objects: vec![make_entry("p/a/file1.txt"), make_entry("p/a/file2.txt")],
                sub_prefixes: vec![],
                is_truncated: false,
                continuation_token: None,
                key_marker: None,
                version_id_marker: None,
            }],
        );

        // Sub-prefix b/ with delimiter
        map.insert(
            (Some("p/b/".to_string()), Some("/".to_string())),
            vec![ListPage {
                objects: vec![make_entry("p/b/file3.txt")],
                sub_prefixes: vec![],
                is_truncated: false,
                continuation_token: None,
                key_marker: None,
                version_id_marker: None,
            }],
        );

        let fetcher = MockPageFetcher::from_map(map);
        let engine = make_engine(fetcher, "bucket", Some("p/"), None, 4, 5, false);
        let entries = collect_entries(&engine, ListingMode::Objects, 1000)
            .await
            .unwrap();

        let mut keys: Vec<String> = entries.iter().map(|e| e.key().to_string()).collect();
        keys.sort();
        assert_eq!(
            keys,
            vec!["p/a/file1.txt", "p/a/file2.txt", "p/b/file3.txt"]
        );
    }

    // 10. parallel_falls_back_to_sequential_beyond_max_depth
    #[tokio::test]
    async fn parallel_falls_back_to_sequential_beyond_max_depth() {
        let mut map: HashMap<(Option<String>, Option<String>), Vec<ListPage>> = HashMap::new();

        // Top level (depth 0) with delimiter
        map.insert(
            (Some("p/".to_string()), Some("/".to_string())),
            vec![ListPage {
                objects: vec![],
                sub_prefixes: vec!["p/deep/".to_string()],
                is_truncated: false,
                continuation_token: None,
                key_marker: None,
                version_id_marker: None,
            }],
        );

        // depth 1 with delimiter
        map.insert(
            (Some("p/deep/".to_string()), Some("/".to_string())),
            vec![ListPage {
                objects: vec![],
                sub_prefixes: vec!["p/deep/deeper/".to_string()],
                is_truncated: false,
                continuation_token: None,
                key_marker: None,
                version_id_marker: None,
            }],
        );

        // depth 2 > max_depth(1) => falls back to sequential with NO delimiter
        // So the call will be (prefix="p/deep/deeper/", delimiter=None)
        map.insert(
            (Some("p/deep/deeper/".to_string()), None),
            vec![ListPage {
                objects: vec![
                    make_entry("p/deep/deeper/file.txt"),
                    make_entry("p/deep/deeper/sub/file2.txt"),
                ],
                sub_prefixes: vec![],
                is_truncated: false,
                continuation_token: None,
                key_marker: None,
                version_id_marker: None,
            }],
        );

        let fetcher = MockPageFetcher::from_map(map);
        // max_depth = 1, so depth 2 (> 1) falls back to sequential
        let engine = make_engine(fetcher, "bucket", Some("p/"), None, 4, 1, false);
        let entries = collect_entries(&engine, ListingMode::Objects, 1000)
            .await
            .unwrap();

        let mut keys: Vec<String> = entries.iter().map(|e| e.key().to_string()).collect();
        keys.sort();
        assert_eq!(
            keys,
            vec!["p/deep/deeper/file.txt", "p/deep/deeper/sub/file2.txt"]
        );
    }

    // 11. parallel_cancels_on_sub_task_error
    #[tokio::test]
    async fn parallel_cancels_on_sub_task_error() {
        let mut map: HashMap<(Option<String>, Option<String>), Vec<ListPage>> = HashMap::new();

        // Top level discovers two sub-prefixes
        map.insert(
            (Some("p/".to_string()), Some("/".to_string())),
            vec![ListPage {
                objects: vec![],
                sub_prefixes: vec!["p/ok/".to_string(), "p/fail/".to_string()],
                is_truncated: false,
                continuation_token: None,
                key_marker: None,
                version_id_marker: None,
            }],
        );

        // p/ok/ succeeds
        map.insert(
            (Some("p/ok/".to_string()), Some("/".to_string())),
            vec![ListPage {
                objects: vec![make_entry("p/ok/file.txt")],
                sub_prefixes: vec![],
                is_truncated: false,
                continuation_token: None,
                key_marker: None,
                version_id_marker: None,
            }],
        );

        let fallback = MockPageFetcher::from_map(map);
        let fetcher = ErrorPageFetcher {
            error_prefix: Some("p/fail/".to_string()),
            fallback,
        };

        let token = create_pipeline_cancellation_token();
        let token_check = token.clone();
        let engine =
            make_engine_with_token(fetcher, "bucket", Some("p/"), None, 4, 5, false, token);

        let (tx, mut rx) = tokio::sync::mpsc::channel(100);
        let result = engine.list_dispatch(ListingMode::Objects, &tx, 1000).await;
        drop(tx);

        // Drain channel
        let mut entries = Vec::new();
        while let Some(e) = rx.recv().await {
            entries.push(e);
        }

        assert!(result.is_err());
        let err_msg = result.unwrap_err().to_string();
        assert!(
            err_msg.contains("simulated S3 error"),
            "unexpected error: {}",
            err_msg
        );
        // Token should have been cancelled
        assert!(token_check.is_cancelled());
    }

    // Helper: make_engine_with_max_depth — allows setting content max_depth
    #[allow(clippy::too_many_arguments)]
    fn make_engine_with_max_depth<F: PageFetcher + Clone + 'static>(
        fetcher: F,
        bucket: &str,
        prefix: Option<&str>,
        delimiter: Option<&str>,
        max_parallel: u16,
        max_depth: u16,
        allow_express: bool,
        content_max_depth: Option<u16>,
    ) -> ListingEngine<F> {
        let token = create_pipeline_cancellation_token();
        ListingEngine {
            fetcher,
            bucket: bucket.to_string(),
            prefix: prefix.map(|s| s.to_string()),
            delimiter: delimiter.map(|s| s.to_string()),
            cancellation_token: token,
            max_parallel_listings: max_parallel,
            max_parallel_listing_max_depth: max_depth,
            allow_parallel_listings_in_express_one_zone: allow_express,
            listing_worker_semaphore: Arc::new(tokio::sync::Semaphore::new(
                max_parallel.max(1) as usize
            )),
            max_depth: content_max_depth,
            rate_limiter: None,
            api_call_counter: Arc::new(AtomicU64::new(0)),
        }
    }

    // 12. parallel_respects_max_depth
    #[tokio::test]
    async fn parallel_respects_max_depth() {
        // Structure: p/ -> p/a/ -> p/a/deep/ -> p/a/deep/file.txt
        // With max_depth=2, objects at key-depth 1 and 2 appear.
        // p/a/deep/ (key-depth 3) should NOT be fetched.
        let mut map: HashMap<(Option<String>, Option<String>), Vec<ListPage>> = HashMap::new();

        // Top level (depth 0): discovers sub-prefix a/
        map.insert(
            (Some("p/".to_string()), Some("/".to_string())),
            vec![ListPage {
                objects: vec![make_entry("p/root.txt")],
                sub_prefixes: vec!["p/a/".to_string()],
                is_truncated: false,
                continuation_token: None,
                key_marker: None,
                version_id_marker: None,
            }],
        );

        // Depth 1 (a/): discovers sub-prefix deep/, has direct objects
        map.insert(
            (Some("p/a/".to_string()), Some("/".to_string())),
            vec![ListPage {
                objects: vec![make_entry("p/a/file.txt")],
                sub_prefixes: vec!["p/a/deep/".to_string()],
                is_truncated: false,
                continuation_token: None,
                key_marker: None,
                version_id_marker: None,
            }],
        );

        // Depth 2 (deep/) — should NOT be reached with max_depth=2
        map.insert(
            (Some("p/a/deep/".to_string()), Some("/".to_string())),
            vec![ListPage {
                objects: vec![make_entry("p/a/deep/should_not_appear.txt")],
                sub_prefixes: vec![],
                is_truncated: false,
                continuation_token: None,
                key_marker: None,
                version_id_marker: None,
            }],
        );

        let fetcher = MockPageFetcher::from_map(map);
        // max_depth=2: include key-depth 1 (p/root.txt) and 2 (p/a/file.txt)
        let engine =
            make_engine_with_max_depth(fetcher, "bucket", Some("p/"), None, 4, 5, false, Some(2));
        let entries = collect_entries(&engine, ListingMode::Objects, 1000)
            .await
            .unwrap();

        let mut keys: Vec<String> = entries.iter().map(|e| e.key().to_string()).collect();
        keys.sort();
        // p/a/deep/ emitted as CommonPrefix at the max_depth boundary
        assert_eq!(keys, vec!["p/a/deep/", "p/a/file.txt", "p/root.txt"]);
        assert!(
            entries
                .iter()
                .any(|e| matches!(e, ListEntry::CommonPrefix(p) if p == "p/a/deep/"))
        );
    }

    // 13. sequential_emits_common_prefix_at_max_depth_boundary
    #[tokio::test]
    async fn sequential_emits_common_prefix_at_max_depth_boundary() {
        // Sequential listing with max_depth filtering.
        // Prefix is "p/", max_depth=1. Objects beyond depth 1 become CommonPrefix entries.
        let fetcher = MockPageFetcher::from_pages(
            Some("p/"),
            None,
            vec![ListPage {
                objects: vec![
                    make_entry("p/file1.txt"),     // depth 1 — include as object
                    make_entry("p/a/file2.txt"),   // depth 2 — becomes CommonPrefix "p/a/"
                    make_entry("p/a/b/file3.txt"), // depth 3 — same CommonPrefix "p/a/" (deduped)
                ],
                sub_prefixes: vec![],
                is_truncated: false,
                continuation_token: None,
                key_marker: None,
                version_id_marker: None,
            }],
        );
        let engine =
            make_engine_with_max_depth(fetcher, "bucket", Some("p/"), None, 1, 3, false, Some(1));
        let entries = collect_entries(&engine, ListingMode::Objects, 1000)
            .await
            .unwrap();

        let mut keys: Vec<String> = entries.iter().map(|e| e.key().to_string()).collect();
        keys.sort();
        // p/a/file2.txt and p/a/b/file3.txt both collapse into one "p/a/" prefix
        assert_eq!(keys, vec!["p/a/", "p/file1.txt"]);
        // Verify the CommonPrefix entry type
        assert!(
            entries
                .iter()
                .any(|e| matches!(e, ListEntry::CommonPrefix(p) if p == "p/a/"))
        );
    }

    // 14. sequential_max_depth_with_no_prefix
    #[tokio::test]
    async fn sequential_max_depth_with_no_prefix() {
        let fetcher = MockPageFetcher::from_pages(
            None,
            None,
            vec![ListPage {
                objects: vec![
                    make_entry("file.txt"),     // depth 1 — include
                    make_entry("a/file.txt"),   // depth 2 — becomes CommonPrefix "a/"
                    make_entry("a/b/file.txt"), // depth 3 — same CommonPrefix "a/" (deduped)
                ],
                sub_prefixes: vec![],
                is_truncated: false,
                continuation_token: None,
                key_marker: None,
                version_id_marker: None,
            }],
        );
        let engine =
            make_engine_with_max_depth(fetcher, "bucket", None, None, 1, 3, false, Some(1));
        let entries = collect_entries(&engine, ListingMode::Objects, 1000)
            .await
            .unwrap();

        let mut keys: Vec<String> = entries.iter().map(|e| e.key().to_string()).collect();
        keys.sort();
        assert_eq!(keys, vec!["a/", "file.txt"]);
    }

    // 15. parallel_fallback_to_sequential_respects_max_depth
    #[tokio::test]
    async fn parallel_fallback_to_sequential_respects_max_depth() {
        // max_parallel_listing_max_depth=0, so depth 1 immediately falls back to sequential.
        // max_depth=2, so sequential must filter objects beyond depth 2.
        let mut map: HashMap<(Option<String>, Option<String>), Vec<ListPage>> = HashMap::new();

        // Top level (depth 0): discovers sub-prefix a/
        map.insert(
            (Some("p/".to_string()), Some("/".to_string())),
            vec![ListPage {
                objects: vec![make_entry("p/root.txt")],
                sub_prefixes: vec!["p/a/".to_string()],
                is_truncated: false,
                continuation_token: None,
                key_marker: None,
                version_id_marker: None,
            }],
        );

        // Depth 1 > max_parallel_listing_max_depth(0) => sequential with delimiter=None
        // Sequential returns everything under p/a/ including deep objects
        map.insert(
            (Some("p/a/".to_string()), None),
            vec![ListPage {
                objects: vec![
                    make_entry("p/a/file.txt"),     // depth 2 — include
                    make_entry("p/a/b/file.txt"),   // depth 3 — exclude
                    make_entry("p/a/b/c/file.txt"), // depth 4 — exclude
                ],
                sub_prefixes: vec![],
                is_truncated: false,
                continuation_token: None,
                key_marker: None,
                version_id_marker: None,
            }],
        );

        let fetcher = MockPageFetcher::from_map(map);
        let token = create_pipeline_cancellation_token();
        let engine = ListingEngine {
            fetcher,
            bucket: "bucket".to_string(),
            prefix: Some("p/".to_string()),
            delimiter: None,
            cancellation_token: token,
            max_parallel_listings: 4,
            max_parallel_listing_max_depth: 0,
            max_depth: Some(2),
            allow_parallel_listings_in_express_one_zone: false,
            listing_worker_semaphore: Arc::new(tokio::sync::Semaphore::new(4)),
            rate_limiter: None,
            api_call_counter: Arc::new(AtomicU64::new(0)),
        };
        let entries = collect_entries(&engine, ListingMode::Objects, 1000)
            .await
            .unwrap();

        let mut keys: Vec<String> = entries.iter().map(|e| e.key().to_string()).collect();
        keys.sort();
        // p/a/b/file.txt and p/a/b/c/file.txt collapse into CommonPrefix "p/a/b/"
        assert_eq!(keys, vec!["p/a/b/", "p/a/file.txt", "p/root.txt"]);
    }

    // ========================================================================
    // key_depth unit tests (including directory-marker edge case)
    // ========================================================================

    fn engine_with_prefix(prefix: Option<&str>) -> ListingEngine<MockPageFetcher> {
        let fetcher = MockPageFetcher::from_pages(prefix, None, vec![]);
        make_engine(fetcher, "bucket", prefix, None, 1, 3, false)
    }

    #[test]
    fn key_depth_regular_objects() {
        let engine = engine_with_prefix(Some("p/"));
        assert_eq!(engine.key_depth("p/file.txt"), Some(1));
        assert_eq!(engine.key_depth("p/a/file.txt"), Some(2));
        assert_eq!(engine.key_depth("p/a/b/file.txt"), Some(3));
    }

    #[test]
    fn key_depth_directory_markers_match_regular_objects() {
        // Regression: directory-marker objects (keys ending in "/") should
        // be counted at the same depth as regular objects in the same
        // "folder", not one level deeper.
        let engine = engine_with_prefix(Some("p/"));
        // "p/sub/" is at the top level under "p/" — same depth as
        // "p/file.txt"
        assert_eq!(engine.key_depth("p/sub/"), Some(1));
        // "p/a/sub/" is one level down — same depth as "p/a/file.txt"
        assert_eq!(engine.key_depth("p/a/sub/"), Some(2));
    }

    #[test]
    fn key_depth_key_equals_prefix_returns_none() {
        let engine = engine_with_prefix(Some("p/"));
        assert_eq!(engine.key_depth("p/"), None);
    }

    #[test]
    fn key_depth_key_not_under_prefix_returns_none() {
        let engine = engine_with_prefix(Some("p/"));
        assert_eq!(engine.key_depth("q/file.txt"), None);
    }

    #[test]
    fn key_depth_empty_prefix() {
        let engine = engine_with_prefix(None);
        assert_eq!(engine.key_depth("file.txt"), Some(1));
        assert_eq!(engine.key_depth("a/file.txt"), Some(2));
        assert_eq!(engine.key_depth("sub/"), Some(1)); // directory marker at top
    }

    // -----------------------------------------------------------------------
    // rate_limiter_schedule: exact sustained rate
    // -----------------------------------------------------------------------

    #[test]
    fn rate_limiter_schedule_is_exact_for_all_valid_rates() {
        // The CLI accepts --rate-limit-api values of 10 and up. For every one,
        // the sustained rate refill * (1000 / interval_ms) must equal the
        // requested rate exactly, i.e. refill * 1000 == rate * interval_ms.
        for rate in 10u32..=65_535 {
            let (interval_ms, refill) = rate_limiter_schedule(rate);
            assert!(interval_ms >= 1, "interval must be non-zero (rate {rate})");
            assert!(interval_ms <= 1000, "interval must be <= 1s (rate {rate})");
            assert!(refill >= 1, "refill must be non-zero (rate {rate})");
            assert_eq!(
                refill as u64 * 1000,
                rate as u64 * interval_ms,
                "schedule not exact for rate {rate}: refill={refill}, interval_ms={interval_ms}"
            );
        }
    }

    #[test]
    fn rate_limiter_schedule_prefers_smooth_intervals_for_round_rates() {
        // "Round" rates get a sub-second interval with a small refill, so
        // tokens spread across the second instead of arriving in one burst.
        assert_eq!(rate_limiter_schedule(10), (100, 1));
        assert_eq!(rate_limiter_schedule(50), (20, 1));
        assert_eq!(rate_limiter_schedule(100), (10, 1));
        assert_eq!(rate_limiter_schedule(1000), (1, 1));
    }

    #[test]
    fn rate_limiter_schedule_falls_back_to_one_second_for_awkward_rates() {
        // A rate coprime to 1000 (e.g. 19) can only be hit exactly with a
        // full-second interval refilling `rate` tokens at once. The old
        // `rate / 10` refill floored 19 to an effective 10/s; now it is 19/s.
        assert_eq!(rate_limiter_schedule(19), (1000, 19));
        assert_eq!(rate_limiter_schedule(23), (1000, 23));
    }

    // -----------------------------------------------------------------------
    // Parallel concurrency limit
    // -----------------------------------------------------------------------

    /// A fetcher that records the peak number of concurrent `fetch_page`
    /// calls, sleeping on each call to force overlap. Used to verify the
    /// listing semaphore actually bounds concurrency during leaf (sequential)
    /// scans, not just during prefix discovery.
    #[derive(Clone)]
    struct ConcurrencyTrackingFetcher {
        inner: MockPageFetcher,
        in_flight: Arc<std::sync::atomic::AtomicUsize>,
        max_in_flight: Arc<std::sync::atomic::AtomicUsize>,
    }

    #[async_trait]
    impl PageFetcher for ConcurrencyTrackingFetcher {
        async fn fetch_page(
            &self,
            mode: ListingMode,
            max_keys: i32,
            prefix: Option<&str>,
            delimiter: Option<&str>,
            continuation_token: Option<&str>,
            key_marker: Option<&str>,
            version_id_marker: Option<&str>,
        ) -> Result<ListPage> {
            let now = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
            self.max_in_flight.fetch_max(now, Ordering::SeqCst);
            // Sleep while "in flight" so concurrent scans actually overlap.
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            let result = self
                .inner
                .fetch_page(
                    mode,
                    max_keys,
                    prefix,
                    delimiter,
                    continuation_token,
                    key_marker,
                    version_id_marker,
                )
                .await;
            self.in_flight.fetch_sub(1, Ordering::SeqCst);
            result
        }
    }

    // Regression: leaf sequential scans must respect max_parallel_listings.
    // Previously list_with_parallel dropped its semaphore permit *before* the
    // leaf sequential scan, letting an unbounded number of leaf listings run
    // at once. With max_parallel_listings = 2, no more than 2 fetch_page
    // calls may be in flight simultaneously.
    #[tokio::test]
    async fn parallel_leaf_scans_respect_concurrency_limit() {
        let mut map: PageMap = HashMap::new();
        // Root discovery (delimiter "/") reveals 6 leaf prefixes, no objects.
        let leaves = ["p/a/", "p/b/", "p/c/", "p/d/", "p/e/", "p/f/"];
        map.insert(
            (Some("p/".to_string()), Some("/".to_string())),
            vec![ListPage {
                objects: vec![],
                sub_prefixes: leaves.iter().map(|s| s.to_string()).collect(),
                is_truncated: false,
                continuation_token: None,
                key_marker: None,
                version_id_marker: None,
            }],
        );
        // Each leaf is scanned sequentially (delimiter None) — one object each.
        for leaf in leaves {
            map.insert(
                (Some(leaf.to_string()), None),
                vec![ListPage {
                    objects: vec![make_entry(&format!("{leaf}obj.txt"))],
                    sub_prefixes: vec![],
                    is_truncated: false,
                    continuation_token: None,
                    key_marker: None,
                    version_id_marker: None,
                }],
            );
        }

        let in_flight = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let max_in_flight = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let fetcher = ConcurrencyTrackingFetcher {
            inner: MockPageFetcher::from_map(map),
            in_flight,
            max_in_flight: max_in_flight.clone(),
        };

        // max_parallel_listing_max_depth = 0 makes the depth-1 children leaf
        // sequential scans; the semaphore of size 2 must cap them at 2.
        let token = create_pipeline_cancellation_token();
        let engine = ListingEngine {
            fetcher,
            bucket: "bucket".to_string(),
            prefix: Some("p/".to_string()),
            delimiter: None,
            cancellation_token: token,
            max_parallel_listings: 2,
            max_parallel_listing_max_depth: 0,
            allow_parallel_listings_in_express_one_zone: false,
            listing_worker_semaphore: Arc::new(tokio::sync::Semaphore::new(2)),
            max_depth: None,
            rate_limiter: None,
            api_call_counter: Arc::new(AtomicU64::new(0)),
        };

        let entries = collect_entries(&engine, ListingMode::Objects, 1000)
            .await
            .unwrap();

        assert_eq!(entries.len(), 6, "expected all leaf objects: {entries:?}");
        let peak = max_in_flight.load(Ordering::SeqCst);
        assert!(
            peak <= 2,
            "peak concurrent fetch_page was {peak}, expected <= 2"
        );
    }

    // -----------------------------------------------------------------------
    // Rate limiter tests
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn rate_limiter_still_lists_objects() {
        // Verify that rate-limited listing still returns all objects correctly.
        let fetcher = MockPageFetcher::from_pages(
            Some("prefix/"),
            None,
            vec![ListPage {
                objects: vec![
                    ListEntry::Object(S3Object {
                        key: "prefix/a.txt".to_string(),
                        size: 10,
                        last_modified: time::OffsetDateTime::now_utc(),
                        e_tag: "\"e\"".to_string(),
                        storage_class: Some("STANDARD".to_string()),
                        checksum_algorithm: vec![],
                        checksum_type: None,
                        owner_display_name: None,
                        owner_id: None,
                        is_restore_in_progress: None,
                        restore_expiry_date: None,
                        version_info: None,
                    }),
                    ListEntry::Object(S3Object {
                        key: "prefix/b.txt".to_string(),
                        size: 20,
                        last_modified: time::OffsetDateTime::now_utc(),
                        e_tag: "\"e\"".to_string(),
                        storage_class: Some("STANDARD".to_string()),
                        checksum_algorithm: vec![],
                        checksum_type: None,
                        owner_display_name: None,
                        owner_id: None,
                        is_restore_in_progress: None,
                        restore_expiry_date: None,
                        version_info: None,
                    }),
                ],
                sub_prefixes: vec![],
                is_truncated: false,
                continuation_token: None,
                key_marker: None,
                version_id_marker: None,
            }],
        );

        let token = create_pipeline_cancellation_token();
        let rate_limiter = Arc::new(
            RateLimiter::builder()
                .max(100)
                .initial(100)
                .refill(10)
                .fair(true)
                .build(),
        );
        let engine = ListingEngine {
            fetcher,
            bucket: "bucket".to_string(),
            prefix: Some("prefix/".to_string()),
            delimiter: None,
            cancellation_token: token,
            max_parallel_listings: 1,
            max_parallel_listing_max_depth: 2,
            allow_parallel_listings_in_express_one_zone: false,
            listing_worker_semaphore: Arc::new(tokio::sync::Semaphore::new(1)),
            max_depth: None,
            rate_limiter: Some(rate_limiter),
            api_call_counter: Arc::new(AtomicU64::new(0)),
        };

        let entries = collect_entries(&engine, ListingMode::Objects, 1000)
            .await
            .unwrap();
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].key(), "prefix/a.txt");
        assert_eq!(entries[1].key(), "prefix/b.txt");
    }

    #[tokio::test]
    async fn no_rate_limiter_lists_objects() {
        // Verify that listing without rate limiter (None) works identically.
        let fetcher = MockPageFetcher::from_pages(
            Some("prefix/"),
            None,
            vec![ListPage {
                objects: vec![ListEntry::Object(S3Object {
                    key: "prefix/file.txt".to_string(),
                    size: 10,
                    last_modified: time::OffsetDateTime::now_utc(),
                    e_tag: "\"e\"".to_string(),
                    storage_class: Some("STANDARD".to_string()),
                    checksum_algorithm: vec![],
                    checksum_type: None,
                    owner_display_name: None,
                    owner_id: None,
                    is_restore_in_progress: None,
                    restore_expiry_date: None,
                    version_info: None,
                })],
                sub_prefixes: vec![],
                is_truncated: false,
                continuation_token: None,
                key_marker: None,
                version_id_marker: None,
            }],
        );

        let engine = make_engine_with_token(
            fetcher,
            "bucket",
            Some("prefix/"),
            None,
            1,
            2,
            false,
            create_pipeline_cancellation_token(),
        );

        let entries = collect_entries(&engine, ListingMode::Objects, 1000)
            .await
            .unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].key(), "prefix/file.txt");
    }

    #[tokio::test]
    async fn api_call_counter_increments_per_page() {
        // Two pages: first is truncated, second is final.
        let fetcher = MockPageFetcher::from_pages(
            Some("p/"),
            None,
            vec![
                ListPage {
                    objects: vec![ListEntry::Object(S3Object {
                        key: "p/a.txt".to_string(),
                        size: 10,
                        last_modified: time::OffsetDateTime::now_utc(),
                        e_tag: "\"e\"".to_string(),
                        storage_class: Some("STANDARD".to_string()),
                        checksum_algorithm: vec![],
                        checksum_type: None,
                        owner_display_name: None,
                        owner_id: None,
                        is_restore_in_progress: None,
                        restore_expiry_date: None,
                        version_info: None,
                    })],
                    sub_prefixes: vec![],
                    is_truncated: true,
                    continuation_token: Some("token1".to_string()),
                    key_marker: None,
                    version_id_marker: None,
                },
                ListPage {
                    objects: vec![ListEntry::Object(S3Object {
                        key: "p/b.txt".to_string(),
                        size: 20,
                        last_modified: time::OffsetDateTime::now_utc(),
                        e_tag: "\"e\"".to_string(),
                        storage_class: Some("STANDARD".to_string()),
                        checksum_algorithm: vec![],
                        checksum_type: None,
                        owner_display_name: None,
                        owner_id: None,
                        is_restore_in_progress: None,
                        restore_expiry_date: None,
                        version_info: None,
                    })],
                    sub_prefixes: vec![],
                    is_truncated: false,
                    continuation_token: None,
                    key_marker: None,
                    version_id_marker: None,
                },
            ],
        );

        let token = create_pipeline_cancellation_token();
        let counter = Arc::new(AtomicU64::new(0));
        let engine = ListingEngine {
            fetcher,
            bucket: "bucket".to_string(),
            prefix: Some("p/".to_string()),
            delimiter: None,
            cancellation_token: token,
            max_parallel_listings: 1,
            max_parallel_listing_max_depth: 2,
            allow_parallel_listings_in_express_one_zone: false,
            listing_worker_semaphore: Arc::new(tokio::sync::Semaphore::new(1)),
            max_depth: None,
            rate_limiter: None,
            api_call_counter: counter.clone(),
        };

        let entries = collect_entries(&engine, ListingMode::Objects, 1000)
            .await
            .unwrap();
        assert_eq!(entries.len(), 2);
        assert_eq!(
            counter.load(Ordering::Relaxed),
            2,
            "expected 2 API calls for 2 pages"
        );
    }

    #[tokio::test]
    async fn api_call_counter_single_page() {
        let fetcher = MockPageFetcher::from_pages(
            Some("p/"),
            None,
            vec![ListPage {
                objects: vec![ListEntry::Object(S3Object {
                    key: "p/file.txt".to_string(),
                    size: 10,
                    last_modified: time::OffsetDateTime::now_utc(),
                    e_tag: "\"e\"".to_string(),
                    storage_class: Some("STANDARD".to_string()),
                    checksum_algorithm: vec![],
                    checksum_type: None,
                    owner_display_name: None,
                    owner_id: None,
                    is_restore_in_progress: None,
                    restore_expiry_date: None,
                    version_info: None,
                })],
                sub_prefixes: vec![],
                is_truncated: false,
                continuation_token: None,
                key_marker: None,
                version_id_marker: None,
            }],
        );

        let token = create_pipeline_cancellation_token();
        let counter = Arc::new(AtomicU64::new(0));
        let engine = ListingEngine {
            fetcher,
            bucket: "bucket".to_string(),
            prefix: Some("p/".to_string()),
            delimiter: None,
            cancellation_token: token,
            max_parallel_listings: 1,
            max_parallel_listing_max_depth: 2,
            allow_parallel_listings_in_express_one_zone: false,
            listing_worker_semaphore: Arc::new(tokio::sync::Semaphore::new(1)),
            max_depth: None,
            rate_limiter: None,
            api_call_counter: counter.clone(),
        };

        let entries = collect_entries(&engine, ListingMode::Objects, 1000)
            .await
            .unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(
            counter.load(Ordering::Relaxed),
            1,
            "expected 1 API call for single page"
        );
    }

    // =======================================================================
    // send_listed_entries: cancellation and receiver-dropped signals
    // =======================================================================

    #[tokio::test]
    async fn send_listed_entries_stops_on_cancel() {
        let token = create_pipeline_cancellation_token();
        token.cancel();
        let engine = make_engine_with_token(
            MockPageFetcher::from_map(HashMap::new()),
            "bucket",
            None,
            None,
            1,
            5,
            false,
            token,
        );
        let (tx, _rx) = tokio::sync::mpsc::channel(10);
        let stop = engine
            .send_listed_entries(vec![make_entry("a.txt")], &tx, None)
            .await
            .unwrap();
        assert!(stop, "cancelled token must signal stop");
    }

    #[tokio::test]
    async fn send_listed_entries_stops_when_receiver_dropped() {
        let engine = make_engine(
            MockPageFetcher::from_map(HashMap::new()),
            "bucket",
            None,
            None,
            1,
            5,
            false,
        );
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        drop(rx);
        let stop = engine
            .send_listed_entries(vec![make_entry("a.txt")], &tx, None)
            .await
            .unwrap();
        assert!(stop, "dropped receiver must signal stop");
    }

    #[tokio::test]
    async fn send_listed_entries_boundary_stops_when_receiver_dropped() {
        // max_depth=1 with a deeper key synthesizes a CommonPrefix at the
        // boundary; the dropped receiver makes that send fail, signalling stop.
        let engine = make_engine_with_max_depth(
            MockPageFetcher::from_map(HashMap::new()),
            "bucket",
            Some("p/"),
            None,
            1,
            5,
            false,
            Some(1),
        );
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        drop(rx);
        let mut seen = std::collections::HashSet::new();
        let stop = engine
            .send_listed_entries(vec![make_entry("p/a/b/c.txt")], &tx, Some(&mut seen))
            .await
            .unwrap();
        assert!(stop, "boundary CommonPrefix send failure must signal stop");
    }

    // =======================================================================
    // Sequential: receiver-dropped mid-page returns gracefully
    // =======================================================================

    #[tokio::test]
    async fn sequential_stops_when_receiver_dropped_on_objects() {
        let mut map: PageMap = HashMap::new();
        map.insert(
            (Some("p/".to_string()), Some("/".to_string())),
            vec![ListPage {
                objects: vec![make_entry("p/a.txt")],
                sub_prefixes: vec!["p/sub/".to_string()],
                is_truncated: false,
                continuation_token: None,
                key_marker: None,
                version_id_marker: None,
            }],
        );
        let engine = make_engine(
            MockPageFetcher::from_map(map),
            "bucket",
            Some("p/"),
            Some("/"),
            1,
            5,
            false,
        );
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        drop(rx);
        let r = engine.list_dispatch(ListingMode::Objects, &tx, 1000).await;
        assert!(r.is_ok(), "dropped receiver is graceful: {r:?}");
    }

    #[tokio::test]
    async fn sequential_stops_when_receiver_dropped_on_prefixes() {
        // No objects, only sub-prefixes: the object send is a no-op and the
        // CommonPrefix send fails on the dropped receiver.
        let mut map: PageMap = HashMap::new();
        map.insert(
            (Some("p/".to_string()), Some("/".to_string())),
            vec![ListPage {
                objects: vec![],
                sub_prefixes: vec!["p/sub/".to_string()],
                is_truncated: false,
                continuation_token: None,
                key_marker: None,
                version_id_marker: None,
            }],
        );
        let engine = make_engine(
            MockPageFetcher::from_map(map),
            "bucket",
            Some("p/"),
            Some("/"),
            1,
            5,
            false,
        );
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        drop(rx);
        let r = engine.list_dispatch(ListingMode::Objects, &tx, 1000).await;
        assert!(r.is_ok(), "dropped receiver is graceful: {r:?}");
    }

    // =======================================================================
    // Version-listing pagination guards (sequential)
    // =======================================================================

    async fn drain(rx: &mut tokio::sync::mpsc::Receiver<ListEntry>) {
        while rx.recv().await.is_some() {}
    }

    #[tokio::test]
    async fn sequential_versions_truncated_without_marker_errors() {
        let mut map: PageMap = HashMap::new();
        map.insert(
            (Some("p/".to_string()), Some("/".to_string())),
            vec![ListPage {
                objects: vec![],
                sub_prefixes: vec![],
                is_truncated: true,
                continuation_token: None,
                key_marker: None,
                version_id_marker: None,
            }],
        );
        let engine = make_engine(
            MockPageFetcher::from_map(map),
            "bucket",
            Some("p/"),
            Some("/"),
            1,
            5,
            false,
        );
        let (tx, mut rx) = tokio::sync::mpsc::channel(10);
        let r = engine.list_dispatch(ListingMode::Versions, &tx, 1000).await;
        drop(tx);
        drain(&mut rx).await;
        let err = r.unwrap_err();
        assert!(err.to_string().contains("no next key marker"), "got: {err}");
    }

    #[tokio::test]
    async fn sequential_versions_repeated_marker_errors() {
        let page = || ListPage {
            objects: vec![],
            sub_prefixes: vec![],
            is_truncated: true,
            continuation_token: None,
            key_marker: Some("m1".to_string()),
            version_id_marker: Some("v1".to_string()),
        };
        let mut map: PageMap = HashMap::new();
        map.insert(
            (Some("p/".to_string()), Some("/".to_string())),
            vec![page(), page()],
        );
        let engine = make_engine(
            MockPageFetcher::from_map(map),
            "bucket",
            Some("p/"),
            Some("/"),
            1,
            5,
            false,
        );
        let (tx, mut rx) = tokio::sync::mpsc::channel(10);
        let r = engine.list_dispatch(ListingMode::Versions, &tx, 1000).await;
        drop(tx);
        drain(&mut rx).await;
        let err = r.unwrap_err();
        assert!(
            err.to_string().contains("same key/version marker twice"),
            "got: {err}"
        );
    }

    // =======================================================================
    // Pagination guards (parallel discovery loop)
    // =======================================================================

    fn truncated_objects_no_token() -> PageMap {
        let mut map: PageMap = HashMap::new();
        map.insert(
            (Some("p/".to_string()), Some("/".to_string())),
            vec![ListPage {
                objects: vec![],
                sub_prefixes: vec![],
                is_truncated: true,
                continuation_token: None,
                key_marker: None,
                version_id_marker: None,
            }],
        );
        map
    }

    #[tokio::test]
    async fn parallel_objects_truncated_without_token_errors() {
        let engine = make_engine(
            MockPageFetcher::from_map(truncated_objects_no_token()),
            "bucket",
            Some("p/"),
            None, // no delimiter -> parallel path
            4,
            5,
            false,
        );
        let (tx, mut rx) = tokio::sync::mpsc::channel(10);
        let r = engine.list_dispatch(ListingMode::Objects, &tx, 1000).await;
        drop(tx);
        drain(&mut rx).await;
        let err = r.unwrap_err();
        assert!(
            err.to_string().contains("no continuation token"),
            "got: {err}"
        );
    }

    #[tokio::test]
    async fn parallel_objects_repeated_token_errors() {
        let page = || ListPage {
            objects: vec![],
            sub_prefixes: vec![],
            is_truncated: true,
            continuation_token: Some("tok".to_string()),
            key_marker: None,
            version_id_marker: None,
        };
        let mut map: PageMap = HashMap::new();
        map.insert(
            (Some("p/".to_string()), Some("/".to_string())),
            vec![page(), page()],
        );
        let engine = make_engine(
            MockPageFetcher::from_map(map),
            "bucket",
            Some("p/"),
            None,
            4,
            5,
            false,
        );
        let (tx, mut rx) = tokio::sync::mpsc::channel(10);
        let r = engine.list_dispatch(ListingMode::Objects, &tx, 1000).await;
        drop(tx);
        drain(&mut rx).await;
        let err = r.unwrap_err();
        assert!(
            err.to_string().contains("same continuation token twice"),
            "got: {err}"
        );
    }

    #[tokio::test]
    async fn parallel_versions_truncated_without_marker_errors() {
        let mut map: PageMap = HashMap::new();
        map.insert(
            (Some("p/".to_string()), Some("/".to_string())),
            vec![ListPage {
                objects: vec![],
                sub_prefixes: vec![],
                is_truncated: true,
                continuation_token: None,
                key_marker: None,
                version_id_marker: None,
            }],
        );
        let engine = make_engine(
            MockPageFetcher::from_map(map),
            "bucket",
            Some("p/"),
            None,
            4,
            5,
            false,
        );
        let (tx, mut rx) = tokio::sync::mpsc::channel(10);
        let r = engine.list_dispatch(ListingMode::Versions, &tx, 1000).await;
        drop(tx);
        drain(&mut rx).await;
        let err = r.unwrap_err();
        assert!(err.to_string().contains("no next key marker"), "got: {err}");
    }

    #[tokio::test]
    async fn parallel_versions_repeated_marker_errors() {
        let page = || ListPage {
            objects: vec![],
            sub_prefixes: vec![],
            is_truncated: true,
            continuation_token: None,
            key_marker: Some("m1".to_string()),
            version_id_marker: Some("v1".to_string()),
        };
        let mut map: PageMap = HashMap::new();
        map.insert(
            (Some("p/".to_string()), Some("/".to_string())),
            vec![page(), page()],
        );
        let engine = make_engine(
            MockPageFetcher::from_map(map),
            "bucket",
            Some("p/"),
            None,
            4,
            5,
            false,
        );
        let (tx, mut rx) = tokio::sync::mpsc::channel(10);
        let r = engine.list_dispatch(ListingMode::Versions, &tx, 1000).await;
        drop(tx);
        drain(&mut rx).await;
        let err = r.unwrap_err();
        assert!(
            err.to_string().contains("same key/version marker twice"),
            "got: {err}"
        );
    }

    // =======================================================================
    // Parallel: pre-cancellation, send-cancel, boundary emit, sub-task panic
    // =======================================================================

    #[tokio::test]
    async fn parallel_returns_immediately_when_pre_cancelled() {
        let token = create_pipeline_cancellation_token();
        token.cancel();
        let engine = make_engine_with_token(
            MockPageFetcher::from_map(HashMap::new()),
            "bucket",
            Some("p/"),
            None,
            4,
            5,
            false,
            token,
        );
        let (tx, mut rx) = tokio::sync::mpsc::channel(10);
        let r = engine.list_dispatch(ListingMode::Objects, &tx, 1000).await;
        drop(tx);
        let mut n = 0;
        while rx.recv().await.is_some() {
            n += 1;
        }
        assert!(r.is_ok());
        assert_eq!(n, 0, "cancelled before fetching: no entries");
    }

    #[tokio::test]
    async fn parallel_stops_when_receiver_dropped_on_objects() {
        let mut map: PageMap = HashMap::new();
        map.insert(
            (Some("p/".to_string()), Some("/".to_string())),
            vec![ListPage {
                objects: vec![make_entry("p/a.txt")],
                sub_prefixes: vec![],
                is_truncated: false,
                continuation_token: None,
                key_marker: None,
                version_id_marker: None,
            }],
        );
        let engine = make_engine(
            MockPageFetcher::from_map(map),
            "bucket",
            Some("p/"),
            None,
            4,
            5,
            false,
        );
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        drop(rx);
        let r = engine.list_dispatch(ListingMode::Objects, &tx, 1000).await;
        assert!(r.is_ok(), "dropped receiver is graceful: {r:?}");
    }

    #[tokio::test]
    async fn parallel_emits_boundary_prefixes_at_max_depth() {
        // content max_depth = 1: the depth-0 discovery emits its sub-prefixes
        // as CommonPrefix entries instead of recursing into them.
        let mut map: PageMap = HashMap::new();
        map.insert(
            (Some("p/".to_string()), Some("/".to_string())),
            vec![ListPage {
                objects: vec![],
                sub_prefixes: vec!["p/a/".to_string(), "p/b/".to_string()],
                is_truncated: false,
                continuation_token: None,
                key_marker: None,
                version_id_marker: None,
            }],
        );
        let engine = make_engine_with_max_depth(
            MockPageFetcher::from_map(map),
            "bucket",
            Some("p/"),
            None,
            4,
            5,
            false,
            Some(1),
        );
        let entries = collect_entries(&engine, ListingMode::Objects, 1000)
            .await
            .unwrap();
        let mut keys: Vec<String> = entries.iter().map(|e| e.key().to_string()).collect();
        keys.sort();
        assert_eq!(keys, vec!["p/a/".to_string(), "p/b/".to_string()]);
        assert!(
            entries
                .iter()
                .all(|e| matches!(e, ListEntry::CommonPrefix(_))),
            "boundary sub-prefixes must be emitted as CommonPrefix"
        );
    }

    /// Fetcher that panics for one sub-prefix, to exercise sub-task join errors.
    #[derive(Clone)]
    struct PanicFetcher {
        panic_prefix: String,
        fallback: MockPageFetcher,
    }

    #[async_trait]
    impl PageFetcher for PanicFetcher {
        async fn fetch_page(
            &self,
            mode: ListingMode,
            max_keys: i32,
            prefix: Option<&str>,
            delimiter: Option<&str>,
            continuation_token: Option<&str>,
            key_marker: Option<&str>,
            version_id_marker: Option<&str>,
        ) -> Result<ListPage> {
            if prefix == Some(self.panic_prefix.as_str()) {
                panic!("fetch boom");
            }
            self.fallback
                .fetch_page(
                    mode,
                    max_keys,
                    prefix,
                    delimiter,
                    continuation_token,
                    key_marker,
                    version_id_marker,
                )
                .await
        }
    }

    #[tokio::test]
    async fn parallel_sub_task_panic_is_reported() {
        let mut map: PageMap = HashMap::new();
        map.insert(
            (Some("p/".to_string()), Some("/".to_string())),
            vec![ListPage {
                objects: vec![],
                sub_prefixes: vec!["p/boom/".to_string()],
                is_truncated: false,
                continuation_token: None,
                key_marker: None,
                version_id_marker: None,
            }],
        );
        let fetcher = PanicFetcher {
            panic_prefix: "p/boom/".to_string(),
            fallback: MockPageFetcher::from_map(map),
        };
        let engine = make_engine(fetcher, "bucket", Some("p/"), None, 4, 5, false);
        let (tx, mut rx) = tokio::sync::mpsc::channel(10);
        let r = engine.list_dispatch(ListingMode::Objects, &tx, 1000).await;
        drop(tx);
        drain(&mut rx).await;
        let err = r.unwrap_err();
        assert!(
            err.to_string().contains("Listing sub-task panicked"),
            "got: {err}"
        );
    }

    #[test]
    fn prefix_at_depth_returns_none_when_key_lacks_enough_slashes() {
        let engine = make_engine(
            MockPageFetcher::from_map(HashMap::new()),
            "bucket",
            Some("p/"),
            None,
            1,
            5,
            false,
        );
        // relative part "nofile" has no slash, so the 2nd-slash boundary
        // doesn't exist and prefix_at_depth returns None.
        assert_eq!(engine.prefix_at_depth("p/nofile", 2), None);
        // A key not under the prefix also yields None.
        assert_eq!(engine.prefix_at_depth("other/x", 1), None);
    }

    #[tokio::test]
    async fn parallel_boundary_emit_stops_when_receiver_dropped() {
        // Boundary emit at max_depth sends CommonPrefix entries directly; a
        // dropped receiver makes that send fail and the task returns gracefully.
        let mut map: PageMap = HashMap::new();
        map.insert(
            (Some("p/".to_string()), Some("/".to_string())),
            vec![ListPage {
                objects: vec![],
                sub_prefixes: vec!["p/a/".to_string(), "p/b/".to_string()],
                is_truncated: false,
                continuation_token: None,
                key_marker: None,
                version_id_marker: None,
            }],
        );
        let engine = make_engine_with_max_depth(
            MockPageFetcher::from_map(map),
            "bucket",
            Some("p/"),
            None,
            4,
            5,
            false,
            Some(1),
        );
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        drop(rx);
        let r = engine.list_dispatch(ListingMode::Objects, &tx, 1000).await;
        assert!(r.is_ok(), "dropped receiver is graceful: {r:?}");
    }

    // =======================================================================
    // convert_object / convert_object_version: restore-status mapping
    // =======================================================================

    #[test]
    fn convert_skips_entries_with_out_of_range_last_modified() {
        use aws_sdk_s3::types::{DeleteMarkerEntry, Object, ObjectVersion};
        use aws_smithy_types::DateTime as SmithyDateTime;

        // 10000-01-01T00:00:00Z: one second past what `time` can represent.
        let too_late = SmithyDateTime::from_secs(253_402_300_800);

        let obj = Object::builder()
            .key("k.txt")
            .last_modified(too_late)
            .build();
        assert!(convert_object(&obj).is_none());

        let version = ObjectVersion::builder()
            .key("k.txt")
            .version_id("v1")
            .last_modified(too_late)
            .build();
        assert!(convert_object_version(&version).is_none());

        let marker = DeleteMarkerEntry::builder()
            .key("k.txt")
            .version_id("v1")
            .last_modified(too_late)
            .build();
        assert!(convert_delete_marker(&marker).is_none());

        // The last representable second still converts.
        let max = SmithyDateTime::from_secs(253_402_300_799);
        assert!(entry_last_modified(Some(&max), "k.txt", None).is_some());
    }

    #[test]
    fn convert_object_omits_out_of_range_restore_expiry_date() {
        use aws_sdk_s3::types::{Object, RestoreStatus};
        use aws_smithy_types::DateTime as SmithyDateTime;

        // 10000-01-01T00:00:00Z, one past the supported range.
        let obj = Object::builder()
            .key("k.txt")
            .size(10)
            .last_modified(SmithyDateTime::from_secs(1_700_000_000))
            .restore_status(
                RestoreStatus::builder()
                    .is_restore_in_progress(false)
                    .restore_expiry_date(SmithyDateTime::from_secs(253_402_300_800))
                    .build(),
            )
            .build();

        match convert_object(&obj).expect("object should still convert") {
            ListEntry::Object(o) => {
                assert_eq!(o.is_restore_in_progress, Some(false));
                assert_eq!(o.restore_expiry_date, None);
            }
            other => panic!("expected Object, got {other:?}"),
        }
    }

    #[test]
    fn convert_object_maps_restore_status() {
        use aws_sdk_s3::types::{Object, RestoreStatus};
        use aws_smithy_types::DateTime as SmithyDateTime;

        let obj = Object::builder()
            .key("k.txt")
            .size(10)
            .last_modified(SmithyDateTime::from_secs(1_700_000_000))
            .restore_status(
                RestoreStatus::builder()
                    .is_restore_in_progress(false)
                    .restore_expiry_date(SmithyDateTime::from_secs(1_700_100_000))
                    .build(),
            )
            .build();

        match convert_object(&obj).expect("object should convert") {
            ListEntry::Object(o) => {
                assert_eq!(o.is_restore_in_progress, Some(false));
                assert!(
                    o.restore_expiry_date.is_some(),
                    "restore expiry should be mapped"
                );
            }
            other => panic!("expected Object, got {other:?}"),
        }
    }

    #[test]
    fn convert_object_version_maps_restore_status() {
        use aws_sdk_s3::types::{ObjectVersion, RestoreStatus};
        use aws_smithy_types::DateTime as SmithyDateTime;

        let version = ObjectVersion::builder()
            .key("k.txt")
            .version_id("v1")
            .is_latest(true)
            .size(20)
            .last_modified(SmithyDateTime::from_secs(1_700_000_000))
            .restore_status(
                RestoreStatus::builder()
                    .is_restore_in_progress(true)
                    .build(),
            )
            .build();

        match convert_object_version(&version).expect("version should convert") {
            ListEntry::Object(o) => {
                assert_eq!(o.is_restore_in_progress, Some(true));
                assert_eq!(o.version_id(), Some("v1"));
            }
            other => panic!("expected Object, got {other:?}"),
        }
    }

    // =======================================================================
    // Owner mapping
    // =======================================================================

    #[test]
    fn convert_object_maps_owner() {
        use aws_sdk_s3::types::{Object, Owner};
        use aws_smithy_types::DateTime as SmithyDateTime;

        let obj = Object::builder()
            .key("k.txt")
            .size(10)
            .last_modified(SmithyDateTime::from_secs(1_700_000_000))
            .owner(
                Owner::builder()
                    .display_name("alice")
                    .id("id-alice")
                    .build(),
            )
            .build();

        let entry = convert_object(&obj).expect("object should convert");
        assert!(matches!(
            entry,
            ListEntry::Object(ref o)
                if o.owner_display_name.as_deref() == Some("alice")
                    && o.owner_id.as_deref() == Some("id-alice")
        ));
    }

    #[test]
    fn convert_object_version_maps_owner() {
        use aws_sdk_s3::types::{ObjectVersion, Owner};
        use aws_smithy_types::DateTime as SmithyDateTime;

        let version = ObjectVersion::builder()
            .key("k.txt")
            .version_id("v1")
            .size(10)
            .last_modified(SmithyDateTime::from_secs(1_700_000_000))
            .owner(
                Owner::builder()
                    .display_name("alice")
                    .id("id-alice")
                    .build(),
            )
            .build();

        let entry = convert_object_version(&version).expect("version should convert");
        assert!(matches!(
            entry,
            ListEntry::Object(ref o)
                if o.owner_display_name.as_deref() == Some("alice")
                    && o.owner_id.as_deref() == Some("id-alice")
        ));
    }

    // =======================================================================
    // extract_sdk_error_details
    // =======================================================================

    #[test]
    fn extract_sdk_error_details_for_non_service_error() {
        use aws_sdk_s3::operation::list_objects_v2::ListObjectsV2Error;

        let err: SdkError<ListObjectsV2Error> = SdkError::timeout_error("request timed out");
        let (code, msg) = extract_sdk_error_details(&err);
        assert_eq!(code, "N/A");
        assert!(msg.contains("request timed out"), "got: {msg}");
    }

    // =======================================================================
    // S3PageFetcher against canned HTTP responses
    // =======================================================================

    fn replay_fetcher(http: &crate::test_util::ReplayHttpClient) -> S3PageFetcher {
        S3PageFetcher {
            client: http.s3_client(),
            bucket: "test-bucket".to_string(),
            request_payer: None,
            fetch_owner: false,
            fetch_restore_status: false,
        }
    }

    const ACCESS_DENIED_BODY: &str = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\
        <Error><Code>AccessDenied</Code><Message>Access Denied</Message></Error>";

    #[tokio::test]
    async fn list_object_versions_failure_names_bucket_and_prefix() {
        let http = crate::test_util::ReplayHttpClient::new(vec![(403, ACCESS_DENIED_BODY)]);
        let fetcher = replay_fetcher(&http);

        let err = fetcher
            .fetch_page(
                ListingMode::Versions,
                1000,
                Some("logs/"),
                None,
                None,
                None,
                None,
            )
            .await
            .err()
            .expect("403 must surface as an error");

        assert_eq!(
            err.to_string(),
            "S3 ListObjectVersions failed for s3://test-bucket/logs/"
        );
        let (code, msg) = extract_sdk_error_details(
            err.downcast_ref::<SdkError<
                aws_sdk_s3::operation::list_object_versions::ListObjectVersionsError,
            >>()
            .expect("the SDK error is preserved as the source"),
        );
        assert_eq!(code, "AccessDenied");
        assert_eq!(msg, "Access Denied");
    }

    #[tokio::test]
    async fn list_object_versions_failure_without_prefix() {
        let http = crate::test_util::ReplayHttpClient::new(vec![(403, ACCESS_DENIED_BODY)]);
        let fetcher = replay_fetcher(&http);

        let err = fetcher
            .fetch_page(ListingMode::Versions, 1000, None, None, None, None, None)
            .await
            .err()
            .expect("403 must surface as an error");

        assert_eq!(
            err.to_string(),
            "S3 ListObjectVersions failed for s3://test-bucket/"
        );
    }

    #[tokio::test]
    async fn list_objects_v2_failure_names_bucket_and_prefix() {
        let http = crate::test_util::ReplayHttpClient::new(vec![(403, ACCESS_DENIED_BODY)]);
        let fetcher = replay_fetcher(&http);

        let err = fetcher
            .fetch_page(
                ListingMode::Objects,
                1000,
                Some("logs/"),
                None,
                None,
                None,
                None,
            )
            .await
            .err()
            .expect("403 must surface as an error");

        assert_eq!(
            err.to_string(),
            "S3 ListObjectsV2 failed for s3://test-bucket/logs/"
        );
    }

    #[tokio::test]
    async fn list_object_versions_page_maps_versions_markers_and_prefixes() {
        // One valid version and delete marker, plus one of each without
        // LastModified, which must be skipped rather than fail the page.
        let body = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\
            <ListVersionsResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\
            <Name>test-bucket</Name><Prefix>p/</Prefix><Delimiter>/</Delimiter>\
            <IsTruncated>true</IsTruncated>\
            <NextKeyMarker>p/b.txt</NextKeyMarker>\
            <NextVersionIdMarker>v9</NextVersionIdMarker>\
            <Version><Key>p/a.txt</Key><VersionId>v1</VersionId><IsLatest>true</IsLatest>\
            <LastModified>2024-01-01T00:00:00.000Z</LastModified><ETag>\"e\"</ETag>\
            <Size>10</Size><StorageClass>STANDARD</StorageClass></Version>\
            <Version><Key>p/no-date.txt</Key><VersionId>v2</VersionId>\
            <IsLatest>true</IsLatest><Size>10</Size></Version>\
            <DeleteMarker><Key>p/b.txt</Key><VersionId>v3</VersionId><IsLatest>true</IsLatest>\
            <LastModified>2024-01-02T00:00:00.000Z</LastModified></DeleteMarker>\
            <DeleteMarker><Key>p/no-date-marker.txt</Key><VersionId>v4</VersionId>\
            <IsLatest>true</IsLatest></DeleteMarker>\
            <CommonPrefixes><Prefix>p/sub/</Prefix></CommonPrefixes>\
            </ListVersionsResult>";
        let http = crate::test_util::ReplayHttpClient::new(vec![(200, body)]);
        let fetcher = replay_fetcher(&http);

        let page = fetcher
            .fetch_page(
                ListingMode::Versions,
                500,
                Some("p/"),
                Some("/"),
                None,
                Some("p/0"),
                Some("v0"),
            )
            .await
            .unwrap();

        let keys: Vec<&str> = page.objects.iter().map(|e| e.key()).collect();
        assert_eq!(keys, vec!["p/a.txt", "p/b.txt"]);
        assert!(!page.objects[0].is_delete_marker());
        assert_eq!(page.objects[0].version_id(), Some("v1"));
        assert!(page.objects[1].is_delete_marker());
        assert_eq!(page.objects[1].version_id(), Some("v3"));
        assert_eq!(page.sub_prefixes, vec!["p/sub/".to_string()]);
        assert!(page.is_truncated);
        assert_eq!(page.continuation_token, None);
        assert_eq!(page.key_marker.as_deref(), Some("p/b.txt"));
        assert_eq!(page.version_id_marker.as_deref(), Some("v9"));

        let uris = http.request_uris();
        assert_eq!(uris.len(), 1);
        for expected in [
            "versions",
            "max-keys=500",
            "prefix=p%2F",
            "delimiter=%2F",
            "key-marker=p%2F0",
            "version-id-marker=v0",
        ] {
            assert!(
                uris[0].contains(expected),
                "missing {expected}: {}",
                uris[0]
            );
        }
    }

    // =======================================================================
    // Cancellation while waiting / between pages, and max_depth = 0
    // =======================================================================

    /// A rate limiter with no tokens that will not refill during a test, so
    /// `acquire_rate_limit` blocks until the pipeline is cancelled.
    fn exhausted_rate_limiter() -> Arc<RateLimiter> {
        Arc::new(
            RateLimiter::builder()
                .max(1)
                .initial(0)
                .interval(Duration::from_secs(3600))
                .refill(1)
                .build(),
        )
    }

    /// Runs a listing whose rate limiter never yields a token and cancels it
    /// shortly after it starts. Returns the number of API calls made.
    async fn cancel_during_rate_limit_wait(delimiter: Option<&str>, max_parallel: u16) -> u64 {
        let token = create_pipeline_cancellation_token();
        let mut engine = make_engine_with_token(
            MockPageFetcher::from_map(HashMap::new()),
            "bucket",
            Some("p/"),
            delimiter,
            max_parallel,
            5,
            false,
            token.clone(),
        );
        engine.rate_limiter = Some(exhausted_rate_limiter());

        let canceller = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(50)).await;
            token.cancel();
        });

        let (tx, mut rx) = tokio::sync::mpsc::channel(10);
        let result = tokio::time::timeout(
            Duration::from_secs(30),
            engine.list_dispatch(ListingMode::Objects, &tx, 1000),
        )
        .await
        .expect("cancellation must interrupt the rate-limit wait");
        drop(tx);
        canceller.await.unwrap();

        assert!(result.is_ok(), "cancellation is graceful: {result:?}");
        assert!(rx.recv().await.is_none(), "no entries are emitted");
        engine.api_call_counter.load(Ordering::Relaxed)
    }

    #[tokio::test]
    async fn sequential_cancelled_while_waiting_for_rate_limit() {
        let fetched = cancel_during_rate_limit_wait(Some("/"), 1).await;
        assert_eq!(fetched, 0, "no API call is made without a rate-limit token");
    }

    #[tokio::test]
    async fn parallel_cancelled_while_waiting_for_rate_limit() {
        let fetched = cancel_during_rate_limit_wait(None, 4).await;
        assert_eq!(fetched, 0, "no API call is made without a rate-limit token");
    }

    /// Fetcher that cancels the pipeline while serving its page, simulating
    /// Ctrl+C arriving during an in-flight API call.
    #[derive(Clone)]
    struct CancelOnFetch {
        token: PipelineCancellationToken,
        calls: Arc<AtomicU64>,
        sub_prefixes: Vec<String>,
        is_truncated: bool,
    }

    #[async_trait]
    impl PageFetcher for CancelOnFetch {
        async fn fetch_page(
            &self,
            _mode: ListingMode,
            _max_keys: i32,
            _prefix: Option<&str>,
            _delimiter: Option<&str>,
            _continuation_token: Option<&str>,
            _key_marker: Option<&str>,
            _version_id_marker: Option<&str>,
        ) -> Result<ListPage> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            self.token.cancel();
            Ok(ListPage {
                objects: vec![],
                sub_prefixes: self.sub_prefixes.clone(),
                is_truncated: self.is_truncated,
                continuation_token: self.is_truncated.then(|| "next".to_string()),
                key_marker: None,
                version_id_marker: None,
            })
        }
    }

    #[tokio::test]
    async fn parallel_stops_paginating_when_cancelled_between_pages() {
        let token = create_pipeline_cancellation_token();
        let calls = Arc::new(AtomicU64::new(0));
        let engine = make_engine_with_token(
            CancelOnFetch {
                token: token.clone(),
                calls: calls.clone(),
                sub_prefixes: vec![],
                is_truncated: true,
            },
            "bucket",
            Some("p/"),
            None,
            4,
            5,
            false,
            token,
        );

        let entries = collect_entries(&engine, ListingMode::Objects, 1000)
            .await
            .unwrap();

        assert!(entries.is_empty());
        assert_eq!(
            calls.load(Ordering::Relaxed),
            1,
            "the truncated page must not be followed after cancellation"
        );
    }

    #[tokio::test]
    async fn parallel_skips_boundary_prefixes_when_cancelled() {
        // content max_depth = 1 would emit the sub-prefixes as CommonPrefix
        // entries; cancellation during the fetch must suppress them.
        let token = create_pipeline_cancellation_token();
        let calls = Arc::new(AtomicU64::new(0));
        let mut engine = make_engine_with_token(
            CancelOnFetch {
                token: token.clone(),
                calls: calls.clone(),
                sub_prefixes: vec!["p/a/".to_string(), "p/b/".to_string()],
                is_truncated: false,
            },
            "bucket",
            Some("p/"),
            None,
            4,
            5,
            false,
            token,
        );
        engine.max_depth = Some(1);

        let entries = collect_entries(&engine, ListingMode::Objects, 1000)
            .await
            .unwrap();

        assert!(entries.is_empty(), "got: {entries:?}");
        assert_eq!(calls.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn parallel_with_zero_max_depth_fetches_nothing() {
        let engine = make_engine_with_max_depth(
            MockPageFetcher::from_map(HashMap::new()),
            "bucket",
            Some("p/"),
            None,
            4,
            5,
            false,
            Some(0),
        );

        let entries = collect_entries(&engine, ListingMode::Objects, 1000)
            .await
            .unwrap();

        assert!(entries.is_empty());
        assert_eq!(engine.api_call_counter.load(Ordering::Relaxed), 0);
    }

    /// Fetcher whose request never completes, simulating a stalled
    /// connection. It signals once the request is in flight.
    #[derive(Clone)]
    struct StalledFetcher {
        in_flight: Arc<tokio::sync::Notify>,
    }

    #[async_trait]
    impl PageFetcher for StalledFetcher {
        async fn fetch_page(
            &self,
            _mode: ListingMode,
            _max_keys: i32,
            _prefix: Option<&str>,
            _delimiter: Option<&str>,
            _continuation_token: Option<&str>,
            _key_marker: Option<&str>,
            _version_id_marker: Option<&str>,
        ) -> Result<ListPage> {
            self.in_flight.notify_one();
            std::future::pending().await
        }
    }

    /// Cancel while a request is stalled and assert the listing returns.
    /// Regression test: the fetch was once awaited without racing the
    /// cancellation token, so Ctrl+C could not interrupt a stalled request.
    async fn cancel_during_stalled_fetch(delimiter: Option<&str>, max_parallel: u16) {
        let token = create_pipeline_cancellation_token();
        let in_flight = Arc::new(tokio::sync::Notify::new());
        let engine = make_engine_with_token(
            StalledFetcher {
                in_flight: in_flight.clone(),
            },
            "bucket",
            Some("p/"),
            delimiter,
            max_parallel,
            5,
            false,
            token.clone(),
        );

        let (tx, mut rx) = tokio::sync::mpsc::channel(10);
        let listing =
            tokio::spawn(
                async move { engine.list_dispatch(ListingMode::Objects, &tx, 1000).await },
            );

        in_flight.notified().await;
        token.cancel();

        let result = tokio::time::timeout(Duration::from_secs(5), listing)
            .await
            .expect("listing must stop when cancelled during a stalled request")
            .unwrap();
        assert!(
            result.is_ok(),
            "cancellation is a graceful stop: {result:?}"
        );
        assert!(rx.recv().await.is_none());
    }

    #[tokio::test]
    async fn sequential_cancelled_during_stalled_fetch() {
        cancel_during_stalled_fetch(Some("/"), 1).await;
    }

    #[tokio::test]
    async fn parallel_cancelled_during_stalled_fetch() {
        cancel_during_stalled_fetch(None, 4).await;
    }
}
