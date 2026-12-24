use clap::builder::NonEmptyStringValueParser;
use clap::{Parser, ValueEnum};
use clap_verbosity_flag::{Verbosity, WarnLevel};
use std::ffi::OsString;
use std::path::PathBuf;
use time::OffsetDateTime;

#[cfg(feature = "version")]
use shadow_rs::shadow;

#[cfg(feature = "version")]
shadow!(build);

mod removed_env;
mod value_parser;

#[cfg(test)]
mod tests;

// ---------------------------------------------------------------------------
// Default constants
// ---------------------------------------------------------------------------

const DEFAULT_MAX_PARALLEL_LISTINGS: u16 = 64;
const DEFAULT_PARALLEL_LISTING_MAX_DEPTH: u16 = 2;
const DEFAULT_OBJECT_LISTING_QUEUE_SIZE: u32 = 200000;
const DEFAULT_PARALLEL_SORT_THRESHOLD: u32 = 1_000_000;
const DEFAULT_AWS_MAX_ATTEMPTS: u32 = 10;
const DEFAULT_INITIAL_BACKOFF_MILLISECONDS: u64 = 100;
const DEFAULT_MAX_KEYS: i32 = 1000;

const ERROR_MESSAGE_INVALID_TARGET: &str =
    "target must be an S3 path (e.g. s3://bucket or s3://bucket/prefix)";

const ERROR_MESSAGE_QUERY_OR_FRAGMENT_AFTER_BUCKET: &str = "'?' or '#' directly after the bucket name is not allowed (e.g. use s3://bucket/?prefix for a prefix that starts with '?')";

const ERROR_MESSAGE_UNSUPPORTED_ARN: &str = "unsupported ARN: only access point ARNs are supported (e.g. s3://arn:aws:s3:us-east-1:111111111111:accesspoint/name[/prefix] or s3://arn:aws:s3express:us-east-1:111111111111:accesspoint/name--use1-az4--xa-s3[/prefix])";

fn check_s3_target(s: &str) -> Result<String, String> {
    if s.is_empty() {
        return Ok(s.to_string());
    }

    let bucket_and_prefix = match s.strip_prefix("s3://") {
        Some(rest) if !rest.is_empty() => rest,
        _ => return Err(ERROR_MESSAGE_INVALID_TARGET.to_string()),
    };

    // An access point ARN may contain '/' ("...:accesspoint/<name>"), so it is checked separately.
    if let Some(result) = crate::types::parse_arn_target(bucket_and_prefix) {
        return match result {
            Ok(_) => Ok(s.to_string()),
            Err(()) => Err(ERROR_MESSAGE_UNSUPPORTED_ARN.to_string()),
        };
    }

    // '?' and '#' are part of the prefix only after the '/' that ends the bucket name.
    // e.g. "s3://bucket?x": '?' or '#' directly after the bucket name is not a prefix.
    let bucket = bucket_and_prefix
        .split_once('/')
        .map_or(bucket_and_prefix, |(bucket, _)| bucket);
    if bucket.contains(['?', '#']) {
        return Err(ERROR_MESSAGE_QUERY_OR_FRAGMENT_AFTER_BUCKET.to_string());
    }

    Ok(s.to_string())
}

fn parse_human_bytes(s: &str) -> Result<u64, String> {
    value_parser::human_bytes::parse_human_bytes(s)
}

/// Field to sort listing results by.
#[derive(Clone, Debug, PartialEq, ValueEnum)]
pub enum SortField {
    Key,
    Size,
    Date,
    Bucket,
    Region,
}

impl std::fmt::Display for SortField {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SortField::Key => write!(f, "key"),
            SortField::Size => write!(f, "size"),
            SortField::Date => write!(f, "date"),
            SortField::Bucket => write!(f, "bucket"),
            SortField::Region => write!(f, "region"),
        }
    }
}

/// s3ls - Fast S3 object listing tool.
///
/// List objects in S3 buckets with filtering, sorting, and multiple output formats.
///
/// Example:
///   s3ls s3://my-bucket/logs/
///   s3ls s3://my-bucket/ --recursive --human-readable --summarize
///   s3ls s3://my-bucket/data/ --sort size --reverse --json
#[derive(Parser, Clone, Debug)]
#[cfg_attr(
    feature = "version",
    command(version = format!(
        "{} ({} {}), {}",
        build::PKG_VERSION,
        build::SHORT_COMMIT,
        build::BUILD_TARGET,
        build::RUST_VERSION
    ))
)]
#[cfg_attr(not(feature = "version"), command(version))]
#[command(name = "s3ls", about, long_about = None)]
pub struct CLIArgs {
    /// S3 target path: s3://<BUCKET_NAME>[/prefix] (omit to list buckets)
    #[arg(
        help = "S3 target path: s3://<BUCKET_NAME>[/prefix] (omit to list buckets)",
        value_parser = check_s3_target,
        required = false,
        default_value = "",
    )]
    pub target: String,

    // -----------------------------------------------------------------------
    // General options
    // -----------------------------------------------------------------------
    /// List all objects recursively (enables parallel listing)
    #[arg(short = 'r', long, default_value_t = false, help_heading = "General")]
    pub recursive: bool,

    /// List all versions including delete markers
    #[arg(long, default_value_t = false, help_heading = "General")]
    pub all_versions: bool,

    /// Hide delete markers from version listing (requires --all-versions)
    #[arg(
        long,
        default_value_t = false,
        requires = "all_versions",
        help_heading = "General"
    )]
    pub hide_delete_markers: bool,

    /// Maximum depth for recursive listing (requires --recursive)
    #[arg(long, requires = "recursive", value_parser = clap::value_parser!(u16).range(1..), help_heading = "General")]
    pub max_depth: Option<u16>,

    /// Filter buckets by name prefix (bucket listing only)
    #[arg(long, help_heading = "Bucket Listing")]
    pub bucket_name_prefix: Option<String>,

    /// List only Express One Zone directory buckets (bucket listing only)
    #[arg(long, default_value_t = false, help_heading = "Bucket Listing")]
    pub list_express_one_zone_buckets: bool,

    // -----------------------------------------------------------------------
    // Filtering options
    // -----------------------------------------------------------------------
    /// List only objects whose key matches this regex
    #[arg(
        long,
        value_parser = value_parser::regex::parse_regex,
        help_heading = "Filtering",
        long_help = "List only objects whose key matches the given regular expression.\n\nExample: --filter-include-regex '\\.csv$'"
    )]
    pub filter_include_regex: Option<String>,

    /// Skip objects whose key matches this regex
    #[arg(
        long,
        value_parser = value_parser::regex::parse_regex,
        help_heading = "Filtering",
        long_help = "Skip objects whose key matches the given regular expression.\n\nExample: --filter-exclude-regex '^temp/'"
    )]
    pub filter_exclude_regex: Option<String>,

    /// List only objects modified before this time
    #[arg(
        long,
        value_parser = crate::types::datetime::parse_rfc3339_utc,
        help_heading = "Filtering",
        long_help = "List only objects modified before the given time (RFC 3339 format).\nExample: 2023-02-19T12:00:00Z"
    )]
    pub filter_mtime_before: Option<OffsetDateTime>,

    /// List only objects modified at or after this time
    #[arg(
        long,
        value_parser = crate::types::datetime::parse_rfc3339_utc,
        help_heading = "Filtering",
        long_help = "List only objects modified at or after the given time (RFC 3339 format).\nExample: 2023-02-19T12:00:00Z"
    )]
    pub filter_mtime_after: Option<OffsetDateTime>,

    /// List only objects smaller than this size
    #[arg(
        long,
        value_parser = value_parser::human_bytes::check_human_bytes,
        help_heading = "Filtering",
        long_help = "List only objects smaller than the given size.\nSupported suffixes: KB, KiB, MB, MiB, GB, GiB, TB, TiB\nA suffix ending in a lowercase b means bits, not bytes (e.g. 8Mb = 1MB)."
    )]
    pub filter_smaller_size: Option<String>,

    /// List only objects larger than or equal to this size
    #[arg(
        long,
        value_parser = value_parser::human_bytes::check_human_bytes,
        help_heading = "Filtering",
        long_help = "List only objects larger than or equal to the given size.\nSupported suffixes: KB, KiB, MB, MiB, GB, GiB, TB, TiB\nA suffix ending in a lowercase b means bits, not bytes (e.g. 8Mb = 1MB)."
    )]
    pub filter_larger_size: Option<String>,

    /// Comma-separated list of storage classes to include
    #[arg(
        long,
        value_delimiter = ',',
        value_parser = value_parser::storage_class::parse_storage_class,
        help_heading = "Filtering",
        long_help = "List only objects whose storage class is in the given list.\nMultiple classes can be separated by commas.\n\nExample: --storage-class STANDARD,GLACIER,DEEP_ARCHIVE"
    )]
    pub storage_class: Option<Vec<String>>,

    // -----------------------------------------------------------------------
    // Sort options
    // -----------------------------------------------------------------------
    /// Sort results by field(s), comma-separated (default: key for objects, bucket for bucket listing)
    #[arg(long, value_delimiter = ',', ignore_case = true, help_heading = "Sort")]
    pub sort: Vec<SortField>,

    /// Reverse the sort order
    #[arg(long, default_value_t = false, help_heading = "Sort")]
    pub reverse: bool,

    /// Disable sorting and stream results directly in arbitrary order (reduces memory usage)
    #[arg(long, default_value_t = false, conflicts_with_all = ["sort", "reverse"], help_heading = "Sort")]
    pub no_sort: bool,

    // -----------------------------------------------------------------------
    // Display options
    // -----------------------------------------------------------------------
    /// Append summary line (total count, total size)
    #[arg(long = "summarize", default_value_t = false, help_heading = "Display")]
    pub summary: bool,

    /// Human-readable sizes (e.g. 1.2KiB)
    #[arg(
        long = "human-readable",
        default_value_t = false,
        conflicts_with = "json",
        help_heading = "Display"
    )]
    pub human: bool,

    /// Show key relative to prefix instead of full path
    #[arg(long, default_value_t = false, help_heading = "Display")]
    pub show_relative_path: bool,

    /// Show ETAG column
    #[arg(
        long,
        default_value_t = false,
        conflicts_with = "json",
        help_heading = "Display"
    )]
    pub show_etag: bool,

    /// Show STORAGE_CLASS column
    #[arg(
        long,
        default_value_t = false,
        conflicts_with = "json",
        help_heading = "Display"
    )]
    pub show_storage_class: bool,

    /// Show CHECKSUM_ALGORITHM column
    #[arg(
        long,
        default_value_t = false,
        conflicts_with = "json",
        help_heading = "Display"
    )]
    pub show_checksum_algorithm: bool,

    /// Show CHECKSUM_TYPE column
    #[arg(
        long,
        default_value_t = false,
        conflicts_with = "json",
        help_heading = "Display"
    )]
    pub show_checksum_type: bool,

    /// Show IS_LATEST column (requires --all-versions)
    #[arg(
        long,
        default_value_t = false,
        requires = "all_versions",
        conflicts_with = "json",
        help_heading = "Display"
    )]
    pub show_is_latest: bool,

    /// Show OWNER_DISPLAY_NAME and OWNER_ID columns
    #[arg(long, default_value_t = false, help_heading = "Display")]
    pub show_owner: bool,

    /// Show IS_RESTORE_IN_PROGRESS and RESTORE_EXPIRY_DATE columns
    #[arg(long, default_value_t = false, help_heading = "Display")]
    pub show_restore_status: bool,

    /// Show bucket ARN column (bucket listing only)
    #[arg(long, default_value_t = false, help_heading = "Bucket Listing")]
    pub show_bucket_arn: bool,

    /// Display timestamps in local time instead of UTC
    #[arg(long, default_value_t = false, help_heading = "Display")]
    pub show_local_time: bool,

    /// Add a header row to each column
    #[arg(
        long,
        default_value_t = false,
        conflicts_with = "json",
        help_heading = "Display"
    )]
    pub header: bool,

    /// Output as NDJSON (one JSON object per line)
    #[arg(long, default_value_t = false, help_heading = "Display")]
    pub json: bool,

    /// Show only objects, hiding common prefixes (directory markers) from output
    #[arg(long, default_value_t = false, help_heading = "Display")]
    pub show_objects_only: bool,

    /// Emit raw S3 key/prefix bytes without escaping control characters.
    ///
    /// By default, text-mode output replaces control characters
    /// (\x00-\x1f, \x7f) in keys, prefixes, and owner fields with
    /// `\xNN` hex escapes. This prevents a maliciously-named S3 object
    /// from injecting newlines, tabs, or ANSI terminal escape sequences
    /// into the output. Use this flag to disable escaping when you
    /// trust the bucket contents and need byte-exact keys for piping.
    #[arg(
        long,
        default_value_t = false,
        conflicts_with = "json",
        help_heading = "Display"
    )]
    pub raw_output: bool,

    /// Emit tab-separated text (TSV) instead of the default
    /// whitespace-aligned columns.
    ///
    /// By default, s3ls pads each non-KEY column to a fixed width and
    /// uses two spaces as the column separator, producing output that
    /// lines up on screen and is easy for a human to scan.
    ///
    /// `--tsv` switches to tab-separated output, which is
    /// machine-friendly: `cut`, `awk`, `sort`, and other Unix tools
    /// can process it directly without custom delimiters or quoting
    /// rules. Columns won't line up visually in a terminal because
    /// tabs align to tab stops, not to content.
    ///
    /// Independent of `--human-readable`:
    ///   - `--human-readable` makes individual values human-friendly
    ///     (e.g., `1.2KiB` rather than raw bytes).
    ///   - `--tsv` changes the layout (tab-separated columns instead
    ///     of fixed-width columns).
    ///
    /// `--tsv` cannot be combined with `--json`.
    #[arg(
        long,
        default_value_t = false,
        conflicts_with = "json",
        help_heading = "Display"
    )]
    pub tsv: bool,

    /// Display only the key (or bucket name), one per line, with no
    /// other columns. All `--show-*` options are ignored. For object
    /// listings, common prefixes are emitted unless `--show-objects-only`
    /// is set.
    #[arg(
        short = '1',
        long = "one",
        default_value_t = false,
        conflicts_with = "json",
        help_heading = "Display"
    )]
    pub one_line: bool,

    // -----------------------------------------------------------------------
    // Tracing/Logging options (reused from s3rm-rs)
    // -----------------------------------------------------------------------
    /// Verbosity level (-qq silent, -q quiet, default normal, -v, -vv, -vvv)
    #[command(flatten)]
    pub verbosity: Verbosity<WarnLevel>,

    /// Output structured logs in JSON format
    #[arg(long, env, default_value_t = false, help_heading = "Tracing/Logging")]
    pub json_tracing: bool,

    /// Include AWS SDK internal traces in log output
    #[arg(long, env, default_value_t = false, help_heading = "Tracing/Logging")]
    pub aws_sdk_tracing: bool,

    /// Include span open/close events in log output
    #[arg(long, env, default_value_t = false, help_heading = "Tracing/Logging")]
    pub span_events_tracing: bool,

    /// Disable colored output in logs
    #[arg(long, env, default_value_t = false, help_heading = "Tracing/Logging")]
    pub disable_color_tracing: bool,

    // -----------------------------------------------------------------------
    // AWS configuration (reused from s3rm-rs)
    // -----------------------------------------------------------------------
    // Not read from AWS_CONFIG_FILE / AWS_SHARED_CREDENTIALS_FILE: the SDK reads them itself, with
    // `~` expanded and a missing file treated as empty. A path given here is read as is and must exist.
    /// Path to the AWS config file
    #[arg(long, help_heading = "AWS Configuration")]
    pub aws_config_file: Option<PathBuf>,

    /// Path to the AWS shared credentials file
    #[arg(long, help_heading = "AWS Configuration")]
    pub aws_shared_credentials_file: Option<PathBuf>,

    /// Target AWS CLI profile
    #[arg(long, env, conflicts_with_all = ["target_access_key", "target_secret_access_key", "target_session_token"], value_parser = NonEmptyStringValueParser::new(), help_heading = "AWS Configuration")]
    pub target_profile: Option<String>,

    /// Target access key
    #[arg(long, env, hide_env_values = true, conflicts_with_all = ["target_profile"], requires = "target_secret_access_key", value_parser = NonEmptyStringValueParser::new(), help_heading = "AWS Configuration")]
    pub target_access_key: Option<String>,

    /// Target secret access key
    #[arg(long, env, hide_env_values = true, conflicts_with_all = ["target_profile"], requires = "target_access_key", value_parser = NonEmptyStringValueParser::new(), help_heading = "AWS Configuration")]
    pub target_secret_access_key: Option<String>,

    /// Target session token
    #[arg(long, env, hide_env_values = true, conflicts_with_all = ["target_profile"], requires = "target_access_key", value_parser = NonEmptyStringValueParser::new(), help_heading = "AWS Configuration")]
    pub target_session_token: Option<String>,

    /// AWS region for the target
    #[arg(long, env, value_parser = NonEmptyStringValueParser::new(), help_heading = "AWS Configuration")]
    pub target_region: Option<String>,

    /// Custom S3-compatible endpoint URL (e.g. MinIO, Wasabi)
    #[arg(long, env, value_parser = value_parser::url::check_scheme, help_heading = "AWS Configuration")]
    pub target_endpoint_url: Option<String>,

    /// Use path-style access (required by some S3-compatible services)
    #[arg(long, env, default_value_t = false, help_heading = "AWS Configuration")]
    pub target_force_path_style: bool,

    /// Enable S3 Transfer Acceleration
    #[arg(long, env, default_value_t = false, help_heading = "AWS Configuration")]
    pub target_accelerate: bool,

    /// Enable requester-pays for the target bucket
    #[arg(long, env, default_value_t = false, help_heading = "AWS Configuration")]
    pub target_request_payer: bool,

    /// Do not sign the request. If this argument is specified,
    /// credentials will not be loaded.
    #[arg(
        long,
        env,
        default_value_t = false,
        conflicts_with_all = [
            "target_profile",
            "target_access_key",
            "target_secret_access_key",
            "target_session_token",
        ],
        help_heading = "AWS Configuration"
    )]
    pub target_no_sign_request: bool,

    /// Disable stalled stream protection
    #[arg(long, env, default_value_t = false, help_heading = "AWS Configuration")]
    pub disable_stalled_stream_protection: bool,

    // -----------------------------------------------------------------------
    // Performance options (reused from s3rm-rs)
    // -----------------------------------------------------------------------
    /// Number of concurrent listing operations (1-65535)
    #[arg(long, env, default_value_t = DEFAULT_MAX_PARALLEL_LISTINGS, value_parser = clap::value_parser!(u16).range(1..), help_heading = "Performance")]
    pub max_parallel_listings: u16,

    /// Maximum depth for parallel listing operations
    #[arg(long, env, default_value_t = DEFAULT_PARALLEL_LISTING_MAX_DEPTH, value_parser = clap::value_parser!(u16).range(1..), help_heading = "Performance")]
    pub max_parallel_listing_max_depth: u16,

    /// Internal queue size for object listing
    #[arg(long, env, default_value_t = DEFAULT_OBJECT_LISTING_QUEUE_SIZE, value_parser = clap::value_parser!(u32).range(1..), help_heading = "Performance")]
    pub object_listing_queue_size: u32,

    /// Allow parallel listings in Express One Zone storage
    #[arg(long, env, default_value_t = false, help_heading = "Performance")]
    pub allow_parallel_listings_in_express_one_zone: bool,

    /// Maximum S3 API requests per second for object listing operations
    #[arg(long, env, value_parser = clap::value_parser!(u32).range(10..), help_heading = "Performance")]
    pub rate_limit_api: Option<u32>,

    /// Minimum number of entries to trigger parallel sorting
    #[arg(long, env, default_value_t = DEFAULT_PARALLEL_SORT_THRESHOLD, value_parser = clap::value_parser!(u32).range(1..), help_heading = "Performance")]
    pub parallel_sort_threshold: u32,

    // -----------------------------------------------------------------------
    // Retry options (reused from s3rm-rs)
    // -----------------------------------------------------------------------
    /// Maximum retry attempts for AWS SDK operations
    #[arg(long, env, default_value_t = DEFAULT_AWS_MAX_ATTEMPTS, help_heading = "Retry Options")]
    pub aws_max_attempts: u32,

    /// Initial backoff in milliseconds for retries
    #[arg(long, env, default_value_t = DEFAULT_INITIAL_BACKOFF_MILLISECONDS, help_heading = "Retry Options")]
    pub initial_backoff_milliseconds: u64,

    // -----------------------------------------------------------------------
    // Timeout options (reused from s3rm-rs)
    // -----------------------------------------------------------------------
    /// Overall operation timeout in milliseconds
    #[arg(long, env, help_heading = "Timeout Options")]
    pub operation_timeout_milliseconds: Option<u64>,

    /// Per-attempt operation timeout in milliseconds
    #[arg(long, env, help_heading = "Timeout Options")]
    pub operation_attempt_timeout_milliseconds: Option<u64>,

    /// Connection timeout in milliseconds
    #[arg(long, env, help_heading = "Timeout Options")]
    pub connect_timeout_milliseconds: Option<u64>,

    /// Read timeout in milliseconds
    #[arg(long, env, help_heading = "Timeout Options")]
    pub read_timeout_milliseconds: Option<u64>,

    // -----------------------------------------------------------------------
    // Advanced options
    // -----------------------------------------------------------------------
    /// Maximum number of objects returned in a single list object request (1-1000)
    #[arg(long, default_value_t = DEFAULT_MAX_KEYS, value_parser = clap::value_parser!(i32).range(1..=1000), help_heading = "Advanced")]
    pub max_keys: i32,

    /// Generate shell completions for the given shell
    #[arg(long, help_heading = "Advanced")]
    pub auto_complete_shell: Option<clap_complete::shells::Shell>,
}

/// Parse command-line arguments into a `CLIArgs` struct.
pub fn parse_from_args<I, T>(args: I) -> Result<CLIArgs, clap::Error>
where
    I: IntoIterator<Item = T>,
    T: Into<OsString> + Clone,
{
    CLIArgs::try_parse_from(args)
}

/// Parse arguments and build a Config in one step.
pub fn build_config_from_args<I, T>(args: I) -> Result<crate::config::Config, String>
where
    I: IntoIterator<Item = T>,
    T: Into<OsString> + Clone,
{
    let cli_args = parse_from_args(args).map_err(|e| e.to_string())?;
    crate::config::Config::try_from(cli_args)
}

impl CLIArgs {
    fn parse_target(&self) -> Result<crate::types::S3Target, String> {
        if self.target.is_empty() {
            // No target — bucket listing mode
            Ok(crate::types::S3Target {
                bucket: String::new(),
                prefix: None,
            })
        } else {
            crate::types::S3Target::parse(&self.target).map_err(|e| e.to_string())
        }
    }

    fn build_filter_config(&self) -> Result<crate::config::FilterConfig, String> {
        let compile_regex = |pattern: &Option<String>| -> Option<fancy_regex::Regex> {
            pattern.as_ref().map(|p| {
                fancy_regex::Regex::new(p).expect("regex was already validated by value_parser")
            })
        };

        let larger_size = self
            .filter_larger_size
            .as_deref()
            .map(parse_human_bytes)
            .transpose()
            .map_err(|e| format!("Invalid filter-larger-size: {e}"))?;
        let smaller_size = self
            .filter_smaller_size
            .as_deref()
            .map(parse_human_bytes)
            .transpose()
            .map_err(|e| format!("Invalid filter-smaller-size: {e}"))?;

        Ok(crate::config::FilterConfig {
            include_regex: compile_regex(&self.filter_include_regex),
            exclude_regex: compile_regex(&self.filter_exclude_regex),
            mtime_before: self.filter_mtime_before,
            mtime_after: self.filter_mtime_after,
            smaller_size,
            larger_size,
            storage_class: self.storage_class.clone(),
        })
    }

    /// The region of the target, when it is given as an ARN that is not passed to the AWS SDK
    /// (an access point for directory buckets).
    fn target_arn_region(&self) -> Option<&str> {
        let without_scheme = self.target.strip_prefix("s3://")?;
        crate::types::parse_arn_target(without_scheme)?.ok()?.region
    }

    /// The region for the client: `--target-region`, or else the region of the target ARN.
    fn resolve_target_region(&self) -> Result<Option<String>, String> {
        match (self.target_region.as_deref(), self.target_arn_region()) {
            (Some(target_region), Some(arn_region)) if target_region != arn_region => Err(format!(
                "--target-region '{target_region}' does not match the region '{arn_region}' of the access point ARN"
            )),
            (target_region, arn_region) => Ok(target_region.or(arn_region).map(str::to_string)),
        }
    }

    fn build_client_config(&self, region: Option<String>) -> Option<crate::config::ClientConfig> {
        let credential = if self.target_no_sign_request {
            crate::types::S3Credentials::NoSign
        } else if let Some(ref profile) = self.target_profile {
            crate::types::S3Credentials::Profile(profile.clone())
        } else if let Some(ref access_key) = self.target_access_key {
            crate::types::S3Credentials::Credentials {
                access_keys: crate::types::AccessKeys {
                    access_key: access_key.clone(),
                    secret_access_key: self.target_secret_access_key.clone().unwrap_or_default(),
                    session_token: self.target_session_token.clone(),
                },
            }
        } else {
            crate::types::S3Credentials::FromEnvironment
        };

        Some(crate::config::ClientConfig {
            client_config_location: crate::types::ClientConfigLocation {
                aws_config_file: self.aws_config_file.clone(),
                aws_shared_credentials_file: self.aws_shared_credentials_file.clone(),
            },
            credential,
            region,
            endpoint_url: self.target_endpoint_url.clone(),
            force_path_style: self.target_force_path_style,
            accelerate: self.target_accelerate,
            request_payer: if self.target_request_payer {
                Some(aws_sdk_s3::types::RequestPayer::Requester)
            } else {
                None
            },
            request_checksum_calculation:
                aws_smithy_types::checksum_config::RequestChecksumCalculation::WhenRequired,
            retry_config: crate::config::RetryConfig {
                aws_max_attempts: self.aws_max_attempts,
                initial_backoff_milliseconds: self.initial_backoff_milliseconds,
            },
            cli_timeout_config: crate::config::CLITimeoutConfig {
                operation_timeout_milliseconds: self.operation_timeout_milliseconds,
                operation_attempt_timeout_milliseconds: self.operation_attempt_timeout_milliseconds,
                connect_timeout_milliseconds: self.connect_timeout_milliseconds,
                read_timeout_milliseconds: self.read_timeout_milliseconds,
            },
            disable_stalled_stream_protection: self.disable_stalled_stream_protection,
        })
    }

    fn build_tracing_config(&self) -> Option<crate::config::TracingConfig> {
        self.verbosity
            .log_level()
            .map(|log_level| crate::config::TracingConfig {
                tracing_level: log_level,
                json_tracing: self.json_tracing,
                aws_sdk_tracing: self.aws_sdk_tracing,
                span_events_tracing: self.span_events_tracing,
                disable_color_tracing: self.disable_color_tracing,
            })
    }
}

impl TryFrom<CLIArgs> for crate::config::Config {
    type Error = String;

    fn try_from(args: CLIArgs) -> Result<Self, Self::Error> {
        // Generating a completion script lists nothing, and shell profiles may run it.
        if args.auto_complete_shell.is_none() {
            removed_env::check_removed_env_vars(|name| std::env::var_os(name))?;
        }

        for i in 0..args.sort.len() {
            for j in (i + 1)..args.sort.len() {
                if args.sort[i] == args.sort[j] {
                    return Err(format!("duplicate sort field '{}'", args.sort[i]));
                }
            }
        }

        let target = args.parse_target()?;
        let filter_config = args.build_filter_config()?;
        let target_client_config = args.build_client_config(args.resolve_target_region()?);
        let tracing_config = args.build_tracing_config();

        let is_bucket_listing = target.bucket.is_empty();

        // Reject object-only options in bucket listing mode.
        if is_bucket_listing {
            if args.recursive {
                return Err("--recursive is not valid for bucket listing".to_string());
            }
            if args.all_versions {
                return Err("--all-versions is not valid for bucket listing".to_string());
            }
            if args.max_depth.is_some() {
                return Err("--max-depth is not valid for bucket listing".to_string());
            }
            if args.filter_include_regex.is_some() {
                return Err("--filter-include-regex is not valid for bucket listing".to_string());
            }
            if args.filter_exclude_regex.is_some() {
                return Err("--filter-exclude-regex is not valid for bucket listing".to_string());
            }
            if args.filter_mtime_before.is_some() {
                return Err("--filter-mtime-before is not valid for bucket listing".to_string());
            }
            if args.filter_mtime_after.is_some() {
                return Err("--filter-mtime-after is not valid for bucket listing".to_string());
            }
            if args.filter_smaller_size.is_some() {
                return Err("--filter-smaller-size is not valid for bucket listing".to_string());
            }
            if args.filter_larger_size.is_some() {
                return Err("--filter-larger-size is not valid for bucket listing".to_string());
            }
            if args.storage_class.is_some() {
                return Err("--storage-class is not valid for bucket listing".to_string());
            }
            // Display flags that have no meaning for bucket listing rows
            // (which only have name, creation date, region, ARN, owner).
            // Rejecting them surfaces user mistakes rather than silently
            // ignoring the flag.
            if args.summary {
                return Err("--summarize is not valid for bucket listing".to_string());
            }
            if args.human {
                return Err("--human-readable is not valid for bucket listing".to_string());
            }
            if args.show_relative_path {
                return Err("--show-relative-path is not valid for bucket listing".to_string());
            }
            if args.show_etag {
                return Err("--show-etag is not valid for bucket listing".to_string());
            }
            if args.show_storage_class {
                return Err("--show-storage-class is not valid for bucket listing".to_string());
            }
            if args.show_checksum_algorithm {
                return Err("--show-checksum-algorithm is not valid for bucket listing".to_string());
            }
            if args.show_checksum_type {
                return Err("--show-checksum-type is not valid for bucket listing".to_string());
            }
            if args.show_restore_status {
                return Err("--show-restore-status is not valid for bucket listing".to_string());
            }
            if args.show_objects_only {
                return Err("--show-objects-only is not valid for bucket listing".to_string());
            }
        }

        // Reject bucket-only options in object listing mode.
        if !is_bucket_listing {
            if args.bucket_name_prefix.is_some() {
                return Err("--bucket-name-prefix is not valid for object listing".to_string());
            }
            if args.list_express_one_zone_buckets {
                return Err(
                    "--list-express-one-zone-buckets is not valid for object listing".to_string(),
                );
            }
            if args.show_bucket_arn {
                return Err("--show-bucket-arn is not valid for object listing".to_string());
            }
        }

        // Apply default sort when --sort is not specified.
        let sort = if args.sort.is_empty() {
            if is_bucket_listing {
                vec![SortField::Bucket]
            } else {
                vec![SortField::Key]
            }
        } else {
            args.sort
        };

        // Validate sort fields for the listing mode.
        if is_bucket_listing {
            for field in &sort {
                match field {
                    SortField::Key | SortField::Size => {
                        return Err(format!(
                            "sort field '{}' is not valid for bucket listing (use bucket, region, or date)",
                            field
                        ));
                    }
                    _ => {}
                }
            }
        } else {
            for field in &sort {
                match field {
                    SortField::Bucket | SortField::Region => {
                        return Err(format!(
                            "sort field '{}' is not valid for object listing (use key, size, or date)",
                            field
                        ));
                    }
                    _ => {}
                }
            }
        }
        if sort.len() > 2 {
            return Err("at most 2 sort fields allowed".to_string());
        }

        // When --all-versions is set and the user specified only one sort field,
        // append Date as a secondary sort so versions of the same key appear in
        // chronological order.
        let mut sort = sort;
        if args.all_versions && sort.len() == 1 && !sort.contains(&SortField::Date) {
            sort.push(SortField::Date);
        }

        Ok(crate::config::Config {
            target,
            recursive: args.recursive,
            all_versions: args.all_versions,
            hide_delete_markers: args.hide_delete_markers,
            show_objects_only: args.show_objects_only,
            max_depth: args.max_depth,
            bucket_name_prefix: args.bucket_name_prefix,
            list_express_one_zone_buckets: args.list_express_one_zone_buckets,
            filter_config,
            sort,
            reverse: args.reverse,
            no_sort: args.no_sort,
            display_config: crate::config::DisplayConfig {
                summary: args.summary,
                human: args.human,
                show_relative_path: args.show_relative_path,
                show_etag: args.show_etag,
                show_storage_class: args.show_storage_class,
                show_checksum_algorithm: args.show_checksum_algorithm,
                show_checksum_type: args.show_checksum_type,
                show_is_latest: args.show_is_latest,
                show_owner: args.show_owner,
                show_restore_status: args.show_restore_status,
                show_bucket_arn: args.show_bucket_arn,
                show_local_time: args.show_local_time,
                header: args.header,
                json: args.json,
                raw_output: args.raw_output,
                tsv: args.tsv,
                one_line: args.one_line,
            },
            max_parallel_listings: args.max_parallel_listings,
            max_parallel_listing_max_depth: args.max_parallel_listing_max_depth,
            object_listing_queue_size: args.object_listing_queue_size,
            allow_parallel_listings_in_express_one_zone: args
                .allow_parallel_listings_in_express_one_zone,
            rate_limit_api: args.rate_limit_api,
            parallel_sort_threshold: args.parallel_sort_threshold,
            target_client_config,
            max_keys: args.max_keys,
            auto_complete_shell: args.auto_complete_shell,
            tracing_config,
        })
    }
}
