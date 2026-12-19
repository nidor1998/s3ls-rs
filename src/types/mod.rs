pub mod datetime;
pub mod error;
pub mod token;

use std::fmt;
use std::fmt::{Display, Formatter};
use std::path::PathBuf;
use time::OffsetDateTime;

// ---------------------------------------------------------------------------
// S3Credentials / AccessKeys
// ---------------------------------------------------------------------------

/// S3 credential types.
#[derive(Clone)]
pub enum S3Credentials {
    Profile(String),
    Credentials {
        access_keys: AccessKeys,
    },
    FromEnvironment,
    /// Disable request signing entirely and do not attempt to load
    /// credentials from any source. Used for public (anonymous) S3
    /// buckets and similar read-only public endpoints.
    NoSign,
}

impl std::fmt::Debug for S3Credentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            S3Credentials::Profile(p) => f.debug_tuple("Profile").field(p).finish(),
            S3Credentials::Credentials { access_keys } => f
                .debug_struct("Credentials")
                .field("access_keys", access_keys)
                .finish(),
            S3Credentials::FromEnvironment => write!(f, "FromEnvironment"),
            S3Credentials::NoSign => write!(f, "NoSign"),
        }
    }
}

/// AWS access key pair with secure zeroization.
///
/// The secret_access_key and session_token are securely cleared from memory
/// when this struct is dropped, using the zeroize crate.
#[derive(Clone, zeroize_derive::Zeroize, zeroize_derive::ZeroizeOnDrop)]
pub struct AccessKeys {
    pub access_key: String,
    pub secret_access_key: String,
    pub session_token: Option<String>,
}

impl AccessKeys {
    /// Return a masked form of the access key ID safe to log.
    ///
    /// For a 20-character AWS access key ID (e.g. `AKIAIOSFODNN7EXAMPLE`),
    /// returns `AKIA************MPLE` — the first 4 characters (which
    /// identify the credential type: `AKIA` for long-term IAM user keys,
    /// `ASIA` for STS temporary credentials, `AROA` for role credentials,
    /// etc.) and the last 4 characters, with the middle replaced by
    /// asterisks. Keys shorter than 8 characters are fully redacted to
    /// avoid accidentally revealing short secrets.
    pub fn masked_access_key(&self) -> String {
        mask_access_key(&self.access_key)
    }
}

fn mask_access_key(key: &str) -> String {
    let len = key.chars().count();
    if len < 8 {
        return "** redacted **".to_string();
    }
    let prefix: String = key.chars().take(4).collect();
    let suffix: String = key.chars().skip(len - 4).collect();
    let masked_middle = "*".repeat(len - 8);
    format!("{prefix}{masked_middle}{suffix}")
}

impl std::fmt::Debug for AccessKeys {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let session_token = self
            .session_token
            .as_ref()
            .map_or("None", |_| "** redacted **");
        f.debug_struct("AccessKeys")
            .field("access_key", &self.masked_access_key())
            .field("secret_access_key", &"** redacted **")
            .field("session_token", &session_token)
            .finish()
    }
}

// ---------------------------------------------------------------------------
// ClientConfigLocation
// ---------------------------------------------------------------------------

/// AWS configuration file locations.
#[derive(Debug, Clone)]
pub struct ClientConfigLocation {
    pub aws_config_file: Option<PathBuf>,
    pub aws_shared_credentials_file: Option<PathBuf>,
}

// ---------------------------------------------------------------------------
// S3Target
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq)]
pub struct S3Target {
    pub bucket: String,
    pub prefix: Option<String>,
}

impl S3Target {
    pub fn parse(s3_uri: &str) -> Result<Self, error::S3lsError> {
        if !s3_uri.starts_with("s3://") {
            return Err(error::S3lsError::InvalidUri(format!(
                "Target URI must start with 's3://': {s3_uri}"
            )));
        }

        let without_scheme = &s3_uri[5..];

        if without_scheme.is_empty() {
            return Err(error::S3lsError::InvalidUri(format!(
                "Bucket name cannot be empty: {s3_uri}"
            )));
        }

        // An access point ARN may contain '/' ("...:accesspoint/<name>"), so it is split separately.
        if let Some(result) = parse_arn_target(without_scheme) {
            let arn_target = result.map_err(|()| {
                error::S3lsError::InvalidUri(format!(
                    "Unsupported ARN (only access point ARNs are supported): {s3_uri}"
                ))
            })?;
            let prefix = arn_target
                .rest
                .strip_prefix('/')
                .filter(|prefix| !prefix.is_empty())
                .map(str::to_string);
            return Ok(S3Target {
                bucket: arn_target.bucket,
                prefix,
            });
        }

        // Any UTF-8 string is a valid S3 key, so everything after the first '/' is the prefix,
        // exactly as given. '?' or '#' directly after the bucket name (e.g. "s3://bucket?x") is
        // neither part of a bucket name nor a prefix, so it is rejected instead of being guessed.
        let (bucket, prefix) = match without_scheme.find(['/', '?', '#']) {
            Some(idx) if !without_scheme[idx..].starts_with('/') => {
                return Err(error::S3lsError::InvalidUri(format!(
                    "'?' or '#' directly after the bucket name is not allowed: {s3_uri}"
                )));
            }
            Some(idx) => {
                let bucket = &without_scheme[..idx];
                let prefix = &without_scheme[idx + 1..];
                (
                    bucket.to_string(),
                    if prefix.is_empty() {
                        None
                    } else {
                        Some(prefix.to_string())
                    },
                )
            }
            None => (without_scheme.to_string(), None),
        };

        if bucket.is_empty() {
            return Err(error::S3lsError::InvalidUri(format!(
                "Bucket name cannot be empty: {s3_uri}"
            )));
        }

        Ok(S3Target { bucket, prefix })
    }
}

/// Name suffix of an access point for directory buckets (S3 Express One Zone).
pub(crate) const EXPRESS_ONEZONE_ACCESS_POINT_SUFFIX: &str = "--xa-s3";

/// A target that is given as an access point ARN.
#[derive(Debug, PartialEq)]
pub(crate) struct ArnTarget<'a> {
    /// The bucket to pass to the AWS SDK.
    pub bucket: String,
    /// The rest of the target after the access point name ("" or "/<prefix>").
    pub rest: &'a str,
    /// The region of the ARN, when the AWS SDK does not get it from `bucket`
    /// (an access point for directory buckets), so that the client has to be configured with it.
    pub region: Option<&'a str>,
}

/// Parses a target (without the "s3://" scheme) that is given as an ARN.
///
/// Returns `None` when the target is not an ARN, and `Some(Err(()))` when it is an ARN that is
/// not a supported access point ARN.
///
/// The resource of an ARN is delimited by ':' or '/' ("accesspoint/<name>" or
/// "accesspoint:<name>"), as the AWS SDK accepts both.
///
/// - General purpose bucket access point, including a Multi-Region Access Point
///   ("arn:aws:s3:<region>:<account>:accesspoint/<name>", "arn:aws:s3::<account>:accesspoint/<alias>"),
///   S3 Object Lambda access point
///   ("arn:aws:s3-object-lambda:<region>:<account>:accesspoint/<name>") and
///   S3 on Outposts access point
///   ("arn:aws:s3-outposts:<region>:<account>:outpost/<outpost-id>/accesspoint/<name>"):
///   the AWS SDK accepts the ARN as a bucket name, so the bucket is the whole ARN.
/// - Access point for directory buckets
///   ("arn:aws:s3express:<region>:<account>:accesspoint/<name>--<zone>--xa-s3"):
///   the AWS SDK does not accept this ARN as a bucket name, so the bucket is the access point
///   name and the region of the ARN is returned separately.
pub(crate) fn parse_arn_target(without_scheme: &str) -> Option<Result<ArnTarget<'_>, ()>> {
    if !without_scheme.starts_with("arn:") {
        return None;
    }
    Some(try_parse_arn_target(without_scheme).ok_or(()))
}

fn try_parse_arn_target(without_scheme: &str) -> Option<ArnTarget<'_>> {
    let mut fields = without_scheme.splitn(6, ':');
    let _arn = fields.next()?;
    let partition = fields.next()?;
    let service = fields.next()?;
    let region = fields.next()?;
    let account = fields.next()?;
    let resource_and_rest = fields.next()?;

    let is_partition = partition
        .strip_prefix("aws")
        .is_some_and(|rest| rest.chars().all(|c| c.is_ascii_lowercase() || c == '-'));
    let is_region = region
        .chars()
        .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-');
    let is_account = !account.is_empty() && account.chars().all(|c| c.is_ascii_digit());
    if !is_partition || !is_region || !is_account {
        return None;
    }

    // Only a Multi-Region Access Point ARN has no region.
    if region.is_empty() && service != "s3" {
        return None;
    }

    // The resource segments that precede the access point name.
    let mut remaining = resource_and_rest;
    let mut next_segment = || {
        let (segment, after) = remaining.split_once([':', '/'])?;
        remaining = after;
        Some(segment)
    };
    match service {
        "s3" | "s3-object-lambda" | "s3express" => {
            if next_segment()? != "accesspoint" {
                return None;
            }
        }
        "s3-outposts" => {
            if next_segment()? != "outpost" {
                return None;
            }
            let outpost_id = next_segment()?;
            if outpost_id.is_empty() || outpost_id.contains(['?', '#']) {
                return None;
            }
            if next_segment()? != "accesspoint" {
                return None;
            }
        }
        _ => return None,
    }

    // The access point name ends at the '/' that starts the prefix.
    let (name, rest) = match remaining.find('/') {
        Some(idx) => (&remaining[..idx], &remaining[idx..]),
        None => (remaining, ""),
    };
    if name.is_empty() || name.contains([':', '?', '#']) {
        return None;
    }

    if service == "s3express" {
        if !name.ends_with(EXPRESS_ONEZONE_ACCESS_POINT_SUFFIX) {
            return None;
        }
        return Some(ArnTarget {
            bucket: name.to_string(),
            rest,
            region: Some(region),
        });
    }

    let arn = &without_scheme[..without_scheme.len() - rest.len()];
    Some(ArnTarget {
        bucket: arn.to_string(),
        rest,
        region: None,
    })
}

impl Display for S3Target {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match &self.prefix {
            Some(prefix) => write!(f, "s3://{}/{}", self.bucket, prefix),
            None => write!(f, "s3://{}", self.bucket),
        }
    }
}

// ---------------------------------------------------------------------------
// ListEntry
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub enum ListEntry {
    Object(S3Object),
    CommonPrefix(String),
    DeleteMarker {
        key: String,
        version_info: VersionInfo,
        last_modified: OffsetDateTime,
        owner_display_name: Option<String>,
        owner_id: Option<String>,
    },
}

// ---------------------------------------------------------------------------
// VersionInfo
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct VersionInfo {
    pub version_id: String,
    pub is_latest: bool,
}

// ---------------------------------------------------------------------------
// S3Object
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct S3Object {
    pub key: String,
    pub size: u64,
    pub last_modified: OffsetDateTime,
    pub e_tag: String,
    pub storage_class: Option<String>,
    pub checksum_algorithm: Vec<String>,
    pub checksum_type: Option<String>,
    pub owner_display_name: Option<String>,
    pub owner_id: Option<String>,
    pub is_restore_in_progress: Option<bool>,
    pub restore_expiry_date: Option<String>,
    pub version_info: Option<VersionInfo>,
}

impl S3Object {
    pub fn version_id(&self) -> Option<&str> {
        self.version_info.as_ref().map(|v| v.version_id.as_str())
    }

    pub fn is_latest(&self) -> bool {
        self.version_info.as_ref().is_none_or(|v| v.is_latest)
    }
}

impl ListEntry {
    pub fn key(&self) -> &str {
        match self {
            Self::Object(obj) => &obj.key,
            Self::CommonPrefix(prefix) => prefix,
            Self::DeleteMarker { key, .. } => key,
        }
    }

    pub fn size(&self) -> u64 {
        match self {
            Self::Object(obj) => obj.size,
            Self::CommonPrefix(_) => 0,
            Self::DeleteMarker { .. } => 0,
        }
    }

    pub fn last_modified(&self) -> Option<&OffsetDateTime> {
        match self {
            Self::Object(obj) => Some(&obj.last_modified),
            Self::CommonPrefix(_) => None,
            Self::DeleteMarker { last_modified, .. } => Some(last_modified),
        }
    }

    pub fn version_id(&self) -> Option<&str> {
        match self {
            Self::Object(obj) => obj.version_id(),
            Self::DeleteMarker { version_info, .. } => Some(&version_info.version_id),
            Self::CommonPrefix(_) => None,
        }
    }

    pub fn is_delete_marker(&self) -> bool {
        matches!(self, Self::DeleteMarker { .. })
    }
}

// ---------------------------------------------------------------------------
// ListingStatistics
// ---------------------------------------------------------------------------

pub struct ListingStatistics {
    pub total_objects: u64,
    pub total_size: u64,
    pub total_delete_markers: u64,
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn masked_access_key_preserves_prefix_and_suffix() {
        // Typical 20-char AWS access key ID
        assert_eq!(
            mask_access_key("AKIAIOSFODNN7EXAMPLE"),
            "AKIA************MPLE"
        );
    }

    #[test]
    fn masked_access_key_preserves_sts_prefix() {
        // STS temporary credentials start with ASIA
        assert_eq!(
            mask_access_key("ASIAIOSFODNN7EXAMPLE"),
            "ASIA************MPLE"
        );
    }

    #[test]
    fn masked_access_key_fully_redacts_short_values() {
        assert_eq!(mask_access_key(""), "** redacted **");
        assert_eq!(mask_access_key("AKIA"), "** redacted **");
        assert_eq!(mask_access_key("AKIA123"), "** redacted **");
    }

    #[test]
    fn masked_access_key_handles_exact_minimum_length() {
        // 8 characters: 4 prefix + 0 middle + 4 suffix, no asterisks
        assert_eq!(mask_access_key("ABCD1234"), "ABCD1234");
    }

    #[test]
    fn access_keys_debug_masks_access_key() {
        let keys = AccessKeys {
            access_key: "AKIAIOSFODNN7EXAMPLE".to_string(),
            secret_access_key: "supersecret".to_string(),
            session_token: Some("XYZZY-secret-token".to_string()),
        };
        let rendered = format!("{keys:?}");
        // Masked access key appears, raw form does not
        assert!(rendered.contains("AKIA************MPLE"));
        assert!(!rendered.contains("AKIAIOSFODNN7EXAMPLE"));
        // Secret is still fully redacted
        assert!(rendered.contains("** redacted **"));
        assert!(!rendered.contains("supersecret"));
        assert!(!rendered.contains("XYZZY-secret-token"));
    }

    #[test]
    fn s3_target_parse_bucket_only() {
        let target = S3Target::parse("s3://my-bucket").unwrap();
        assert_eq!(target.bucket, "my-bucket");
        assert!(target.prefix.is_none());
    }

    #[test]
    fn s3_target_parse_bucket_with_trailing_slash() {
        let target = S3Target::parse("s3://my-bucket/").unwrap();
        assert_eq!(target.bucket, "my-bucket");
        assert!(target.prefix.is_none());
    }

    #[test]
    fn s3_target_parse_bucket_with_prefix() {
        let target = S3Target::parse("s3://my-bucket/logs/2023/").unwrap();
        assert_eq!(target.bucket, "my-bucket");
        assert_eq!(target.prefix.as_deref(), Some("logs/2023/"));
    }

    #[test]
    fn s3_target_parse_prefix_with_question_mark_and_hash() {
        // '?' and '#' are valid in S3 keys and must not be treated as URL query/fragment delimiters.
        let cases = [
            ("s3://test-bucket/data#old/", "data#old/"),
            ("s3://test-bucket/data?old/", "data?old/"),
            ("s3://test-bucket/data#", "data#"),
            ("s3://test-bucket/data?", "data?"),
            ("s3://test-bucket/a?b#c?d#e/", "a?b#c?d#e/"),
            ("s3://test-bucket/a#b?c/", "a#b?c/"),
            ("s3://test-bucket/#top", "#top"),
            ("s3://test-bucket/?top", "?top"),
            (
                "s3://test-bucket/dir/こんにちは#☃?x y/",
                "dir/こんにちは#☃?x y/",
            ),
        ];

        for (s3_uri, expected_prefix) in cases {
            let target = S3Target::parse(s3_uri).unwrap();
            assert_eq!(target.bucket, "test-bucket", "uri: {s3_uri}");
            assert_eq!(
                target.prefix.as_deref(),
                Some(expected_prefix),
                "uri: {s3_uri}"
            );
            assert_eq!(target.to_string(), s3_uri, "uri: {s3_uri}");
        }
    }

    #[test]
    fn s3_target_parse_prefix_is_literal() {
        // Any UTF-8 string is a valid S3 key, so the prefix is used as given:
        // no percent-decoding and no "." / ".." normalization.
        let cases = [
            ("s3://test-bucket/a%23b%3Fc#d", "a%23b%3Fc#d"),
            ("s3://test-bucket/%FF", "%FF"),
            ("s3://test-bucket/100%", "100%"),
            ("s3://test-bucket/a%20b c", "a%20b c"),
            ("s3://test-bucket/a/../b", "a/../b"),
            ("s3://test-bucket/./a/./b/", "./a/./b/"),
            ("s3://test-bucket/a?x/../y#%2e%2e/z", "a?x/../y#%2e%2e/z"),
            ("s3://test-bucket/dir\\file", "dir\\file"),
            ("s3://test-bucket//", "/"),
        ];

        for (s3_uri, expected_prefix) in cases {
            let target = S3Target::parse(s3_uri).unwrap();
            assert_eq!(target.bucket, "test-bucket", "uri: {s3_uri}");
            assert_eq!(
                target.prefix.as_deref(),
                Some(expected_prefix),
                "uri: {s3_uri}"
            );
            assert_eq!(target.to_string(), s3_uri, "uri: {s3_uri}");
        }
    }

    #[test]
    fn s3_target_parse_rejects_question_mark_or_hash_after_bucket() {
        // Without '/' after the bucket name, there is no prefix to attach '?' or '#' to.
        for s3_uri in [
            "s3://my-bucket?old",
            "s3://my-bucket#old",
            "s3://my-bucket?",
            "s3://my-bucket#",
            "s3://my-bucket?old/",
            "s3://my-bucket#old/",
            "s3://my-bucket?a/b#c",
            "s3://my-bucket#a/b?c",
            "s3://my-bucket?#",
            "s3://my-bucket#?",
            "s3://?",
            "s3://#",
            "s3://?old",
            "s3://#old/",
        ] {
            let error = S3Target::parse(s3_uri).unwrap_err();
            assert!(
                matches!(error, error::S3lsError::InvalidUri(_)),
                "uri: {s3_uri}"
            );
            assert_eq!(error.exit_code(), 2, "uri: {s3_uri}");
            assert_eq!(
                error.to_string(),
                format!(
                    "Invalid URI: '?' or '#' directly after the bucket name is not allowed: {s3_uri}"
                ),
                "uri: {s3_uri}"
            );
        }
    }

    #[test]
    fn s3_target_parse_accepts_question_mark_or_hash_after_slash() {
        // The same characters right after the '/' are the first characters of the prefix.
        for (s3_uri, expected_prefix) in [
            ("s3://my-bucket/?old", "?old"),
            ("s3://my-bucket/#old", "#old"),
            ("s3://my-bucket/?", "?"),
            ("s3://my-bucket/#", "#"),
        ] {
            let target = S3Target::parse(s3_uri).unwrap();
            assert_eq!(target.bucket, "my-bucket", "uri: {s3_uri}");
            assert_eq!(
                target.prefix.as_deref(),
                Some(expected_prefix),
                "uri: {s3_uri}"
            );
        }
    }

    #[test]
    fn s3_target_parse_access_point_arn() {
        const ARN: &str = "arn:aws:s3:us-east-1:111111111111:accesspoint/my-ap";

        for (suffix, expected_prefix) in [
            ("", None),
            ("/", None),
            ("//", Some("/")),
            ("/my_key", Some("my_key")),
            ("/dir1/dir2/", Some("dir1/dir2/")),
            ("/dir1/key?x#y", Some("dir1/key?x#y")),
            ("/dir1\nfile", Some("dir1\nfile")),
        ] {
            let s3_uri = format!("s3://{ARN}{suffix}");
            let target = S3Target::parse(&s3_uri).unwrap();
            assert_eq!(target.bucket, ARN, "uri: {s3_uri}");
            assert_eq!(target.prefix.as_deref(), expected_prefix, "uri: {s3_uri}");
        }

        // The target is displayed as it was given.
        let s3_uri = format!("s3://{ARN}/dir1/key");
        assert_eq!(S3Target::parse(&s3_uri).unwrap().to_string(), s3_uri);

        // Multi-Region Access Point (no region) and other partitions.
        for arn in [
            "arn:aws:s3::111111111111:accesspoint/abcdefghijklm.mrap",
            "arn:aws-cn:s3:cn-north-1:111111111111:accesspoint/my-ap",
            "arn:aws-us-gov:s3:us-gov-west-1:111111111111:accesspoint/my-ap",
        ] {
            let target = S3Target::parse(&format!("s3://{arn}/key")).unwrap();
            assert_eq!(target.bucket, arn);
            assert_eq!(target.prefix.as_deref(), Some("key"));
        }
    }

    #[test]
    fn s3_target_parse_express_onezone_access_point_arn() {
        const ARN: &str =
            "arn:aws:s3express:us-east-1:111111111111:accesspoint/name--use1-az4--xa-s3";

        for (suffix, expected_prefix) in [
            ("", None),
            ("/", None),
            ("//", Some("/")),
            ("/my_key", Some("my_key")),
            ("/dir1/dir2/", Some("dir1/dir2/")),
            ("/dir1/--xa-s3/key?x#y", Some("dir1/--xa-s3/key?x#y")),
            ("/dir1\nfile", Some("dir1\nfile")),
            ("/\n", Some("\n")),
        ] {
            let s3_uri = format!("s3://{ARN}{suffix}");
            let target = S3Target::parse(&s3_uri).unwrap();
            // The AWS SDK does not accept this ARN as a bucket name; the name is used instead.
            assert_eq!(target.bucket, "name--use1-az4--xa-s3", "uri: {s3_uri}");
            assert_eq!(target.prefix.as_deref(), expected_prefix, "uri: {s3_uri}");
        }

        let target = S3Target::parse(
            "s3://arn:aws-cn:s3express:cn-north-1:111111111111:accesspoint/name--cnn1-az1--xa-s3/key",
        )
        .unwrap();
        assert_eq!(target.bucket, "name--cnn1-az1--xa-s3");
        assert_eq!(target.prefix.as_deref(), Some("key"));
    }

    #[test]
    fn s3_target_parse_arn_passed_to_sdk_as_is() {
        // The AWS SDK delimits the resource of an ARN by ':' or '/', and resolves S3 on Outposts
        // and S3 Object Lambda access point ARNs.
        for arn in [
            "arn:aws:s3:us-west-2:111111111111:accesspoint:my-ap",
            "arn:aws:s3::111111111111:accesspoint:abcdefghijklm.mrap",
            "arn:aws:s3-object-lambda:us-west-2:111111111111:accesspoint/my-banner",
            "arn:aws:s3-object-lambda:us-west-2:111111111111:accesspoint:my-banner",
            "arn:aws:s3-outposts:us-east-1:111111111111:outpost/op-01234567890123456/accesspoint/my-ap",
            "arn:aws:s3-outposts:us-east-1:111111111111:outpost:op-01234567890123456:accesspoint:my-ap",
        ] {
            for (suffix, prefix) in [
                ("", None),
                ("/", None),
                ("/logs/", Some("logs/")),
                ("/a:b/c?d#e", Some("a:b/c?d#e")),
                ("//key", Some("/key")),
            ] {
                let s3_uri = format!("s3://{arn}{suffix}");
                let target = S3Target::parse(&s3_uri).unwrap();
                assert_eq!(target.bucket, arn, "uri: {s3_uri}");
                assert_eq!(target.prefix.as_deref(), prefix, "uri: {s3_uri}");
            }
            assert_eq!(parse_arn_target(arn).unwrap().unwrap().region, None);
        }
    }

    #[test]
    fn parse_arn_target_express_onezone_region() {
        for arn in [
            "arn:aws:s3express:us-west-2:111111111111:accesspoint/name--usw2-az1--xa-s3",
            "arn:aws:s3express:us-west-2:111111111111:accesspoint:name--usw2-az1--xa-s3",
        ] {
            let target = format!("{arn}/dir/key");
            assert_eq!(
                parse_arn_target(&target),
                Some(Ok(ArnTarget {
                    bucket: "name--usw2-az1--xa-s3".to_string(),
                    rest: "/dir/key",
                    region: Some("us-west-2"),
                }))
            );
        }
        assert_eq!(parse_arn_target("name--usw2-az1--xa-s3/key"), None);
    }

    #[test]
    fn s3_target_parse_rejects_unsupported_arn() {
        for s3_uri in [
            "s3://arn:aws",
            "s3://arn:",
            "s3://arn:aws:s3:us-east-1:111111111111:accesspoint",
            "s3://arn:aws:s3:us-east-1:111111111111:accesspoint/",
            "s3://arn:aws:s3:us-east-1:111111111111:accesspoint//key",
            "s3://arn:aws:s3:us-east-1:111111111111:accesspoint/my-ap?x",
            "s3://arn:aws:s3:us-east-1:111111111111:accesspoint/my-ap#x/key",
            "s3://arn:aws:s3:us-east-1::accesspoint/my-ap",
            "s3://arn:aws:s3:us-east-1:account:accesspoint/my-ap",
            "s3://arn:aws:s3:US-EAST-1:111111111111:accesspoint/my-ap",
            "s3://arn:gcp:s3:us-east-1:111111111111:accesspoint/my-ap",
            "s3://arn:aws:s3:::my-bucket",
            "s3://arn:aws:s3:::my-bucket/key",
            "s3://arn:aws:s3:us-east-1:111111111111:bucket/my-ap",
            "s3://arn:aws:s3:us-east-1:111111111111:extra:accesspoint/my-ap",
            "s3://arn:aws:s3:us-east-1:111111111111:accesspoint:my-ap:extra/key",
            "s3://arn:aws:s3:us-east-1:111111111111:accesspoint:",
            "s3://arn:aws:s3-outposts:us-east-1:111111111111:outpost/op-1/bucket/my-bucket",
            "s3://arn:aws:s3-outposts:us-east-1:111111111111:outpost/op-1/accesspoint",
            "s3://arn:aws:s3-outposts:us-east-1:111111111111:outpost//accesspoint/my-ap",
            "s3://arn:aws:s3-outposts:us-east-1:111111111111:accesspoint/my-ap",
            "s3://arn:aws:s3-outposts::111111111111:outpost/op-1/accesspoint/my-ap",
            "s3://arn:aws:s3-object-lambda::111111111111:accesspoint/my-ap",
            "s3://arn:aws:s3-object-lambda:us-east-1:111111111111:bucket/my-ap",
            "s3://arn:aws:lambda:us-east-1:111111111111:accesspoint/my-ap",
            // Not an access point for directory buckets (the name does not end with "--xa-s3").
            "s3://arn:aws:s3express:us-east-1:111111111111:accesspoint/name",
            "s3://arn:aws:s3express:us-east-1:111111111111:accesspoint/name--use1-az4--x-s3",
            "s3://arn:aws:s3express:us-east-1:111111111111:bucket/name--use1-az4--xa-s3",
            "s3://arn:aws:s3express::111111111111:accesspoint/name--use1-az4--xa-s3",
        ] {
            let error = S3Target::parse(s3_uri).unwrap_err();
            assert!(
                matches!(error, error::S3lsError::InvalidUri(_)),
                "uri: {s3_uri}"
            );
            assert_eq!(
                error.to_string(),
                format!(
                    "Invalid URI: Unsupported ARN (only access point ARNs are supported): {s3_uri}"
                ),
                "uri: {s3_uri}"
            );
        }

        // A bucket name that merely starts with "arn" is not an ARN.
        assert_eq!(S3Target::parse("s3://arn/key").unwrap().bucket, "arn");
        assert_eq!(
            S3Target::parse("s3://arn-bucket").unwrap().bucket,
            "arn-bucket"
        );
    }

    #[test]
    fn s3_target_parse_invalid_no_scheme() {
        let result = S3Target::parse("my-bucket/prefix");
        assert!(result.is_err());
    }

    #[test]
    fn s3_target_parse_invalid_empty_bucket() {
        let result = S3Target::parse("s3://");
        assert!(result.is_err());
    }

    #[test]
    fn s3_target_parse_invalid_empty_bucket_with_slash() {
        let result = S3Target::parse("s3:///prefix");
        assert!(result.is_err());
    }

    #[test]
    fn s3_target_display_bucket_only() {
        let target = S3Target {
            bucket: "my-bucket".to_string(),
            prefix: None,
        };
        assert_eq!(target.to_string(), "s3://my-bucket");
    }

    #[test]
    fn s3_target_display_with_prefix() {
        let target = S3Target {
            bucket: "my-bucket".to_string(),
            prefix: Some("logs/2023/".to_string()),
        };
        assert_eq!(target.to_string(), "s3://my-bucket/logs/2023/");
    }

    #[test]
    fn s3_target_roundtrip() {
        let uri = "s3://my-bucket/some/prefix/";
        let target = S3Target::parse(uri).unwrap();
        assert_eq!(target.to_string(), uri);
    }

    #[test]
    fn s3_object_not_versioning_getters() {
        let obj = S3Object {
            key: "test/key.txt".to_string(),
            size: 1024,
            last_modified: time::OffsetDateTime::now_utc(),
            e_tag: "\"abc123\"".to_string(),
            storage_class: Some("STANDARD".to_string()),
            checksum_algorithm: vec![],
            checksum_type: None,
            owner_display_name: None,
            owner_id: None,
            is_restore_in_progress: None,
            restore_expiry_date: None,
            version_info: None,
        };
        assert_eq!(obj.key, "test/key.txt");
        assert_eq!(obj.size, 1024);
        assert_eq!(obj.e_tag, "\"abc123\"");
        assert_eq!(obj.storage_class.as_deref(), Some("STANDARD"));
        assert!(obj.version_id().is_none());
        assert!(obj.is_latest());
    }

    #[test]
    fn s3_object_versioning_getters() {
        let obj = S3Object {
            key: "test/key.txt".to_string(),
            size: 2048,
            last_modified: time::OffsetDateTime::now_utc(),
            e_tag: "\"def456\"".to_string(),
            storage_class: Some("GLACIER".to_string()),
            checksum_algorithm: vec!["SHA256".to_string()],
            checksum_type: Some("FULL_OBJECT".to_string()),
            owner_display_name: None,
            owner_id: None,
            is_restore_in_progress: None,
            restore_expiry_date: None,
            version_info: Some(VersionInfo {
                version_id: "v1".to_string(),
                is_latest: false,
            }),
        };
        assert_eq!(obj.key, "test/key.txt");
        assert_eq!(obj.size, 2048);
        assert_eq!(obj.version_id(), Some("v1"));
        assert!(!obj.is_latest());
        assert_eq!(obj.storage_class.as_deref(), Some("GLACIER"));
        assert_eq!(obj.checksum_algorithm.as_slice(), &["SHA256"]);
        assert_eq!(obj.checksum_type.as_deref(), Some("FULL_OBJECT"));
    }

    #[test]
    fn list_entry_object_key_and_size() {
        let entry = ListEntry::Object(S3Object {
            key: "file.txt".to_string(),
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
        });
        assert_eq!(entry.key(), "file.txt");
        assert_eq!(entry.size(), 100);
        assert!(entry.last_modified().is_some());
    }

    #[test]
    fn list_entry_common_prefix() {
        let entry = ListEntry::CommonPrefix("logs/".to_string());
        assert_eq!(entry.key(), "logs/");
        assert_eq!(entry.size(), 0);
        assert!(entry.last_modified().is_none());
    }

    #[test]
    fn list_entry_delete_marker() {
        let entry = ListEntry::DeleteMarker {
            key: "deleted.txt".to_string(),
            version_info: VersionInfo {
                version_id: "dm-v1".to_string(),
                is_latest: true,
            },
            last_modified: time::OffsetDateTime::now_utc(),
            owner_display_name: None,
            owner_id: None,
        };
        assert_eq!(entry.key(), "deleted.txt");
        assert_eq!(entry.size(), 0);
        assert!(entry.last_modified().is_some());
    }

    #[test]
    fn s3_credentials_from_environment_debug() {
        let cred = S3Credentials::FromEnvironment;
        let rendered = format!("{cred:?}");
        assert_eq!(rendered, "FromEnvironment");
    }

    #[test]
    fn s3_credentials_profile_debug() {
        let cred = S3Credentials::Profile("my-profile".to_string());
        let rendered = format!("{cred:?}");
        assert!(rendered.contains("my-profile"));
    }

    #[test]
    fn s3_credentials_no_sign_debug() {
        let cred = S3Credentials::NoSign;
        let rendered = format!("{cred:?}");
        assert_eq!(rendered, "NoSign");
    }

    #[test]
    fn s3_credentials_credentials_debug() {
        let cred = S3Credentials::Credentials {
            access_keys: AccessKeys {
                access_key: "AKIAIOSFODNN7EXAMPLE".to_string(),
                secret_access_key: "secret".to_string(),
                session_token: None,
            },
        };
        let rendered = format!("{cred:?}");
        assert!(rendered.contains("Credentials"));
        assert!(rendered.contains("AKIA"));
    }

    #[test]
    fn restore_expiry_date_not_versioning() {
        let obj = S3Object {
            key: "k".to_string(),
            size: 0,
            last_modified: time::OffsetDateTime::now_utc(),
            e_tag: "\"e\"".to_string(),
            storage_class: None,
            checksum_algorithm: vec![],
            checksum_type: None,
            owner_display_name: None,
            owner_id: None,
            is_restore_in_progress: Some(false),
            restore_expiry_date: Some("2024-12-31T00:00:00Z".to_string()),
            version_info: None,
        };
        assert_eq!(
            obj.restore_expiry_date.as_deref(),
            Some("2024-12-31T00:00:00Z")
        );
        assert_eq!(obj.is_restore_in_progress, Some(false));
    }

    #[test]
    fn restore_expiry_date_versioning() {
        let obj = S3Object {
            key: "k".to_string(),
            size: 0,
            last_modified: time::OffsetDateTime::now_utc(),
            e_tag: "\"e\"".to_string(),
            storage_class: None,
            checksum_algorithm: vec![],
            checksum_type: None,
            owner_display_name: None,
            owner_id: None,
            is_restore_in_progress: Some(true),
            restore_expiry_date: Some("2025-01-15T00:00:00Z".to_string()),
            version_info: Some(VersionInfo {
                version_id: "v1".to_string(),
                is_latest: true,
            }),
        };
        assert_eq!(
            obj.restore_expiry_date.as_deref(),
            Some("2025-01-15T00:00:00Z")
        );
        assert_eq!(obj.is_restore_in_progress, Some(true));
    }

    #[test]
    fn list_entry_version_id_for_all_variants() {
        let obj_entry = ListEntry::Object(S3Object {
            key: "a".to_string(),
            size: 0,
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
        });
        assert!(obj_entry.version_id().is_none());

        let dm_entry = ListEntry::DeleteMarker {
            key: "b".to_string(),
            version_info: VersionInfo {
                version_id: "dm-v1".to_string(),
                is_latest: true,
            },
            last_modified: time::OffsetDateTime::now_utc(),
            owner_display_name: None,
            owner_id: None,
        };
        assert_eq!(dm_entry.version_id(), Some("dm-v1"));

        let cp_entry = ListEntry::CommonPrefix("prefix/".to_string());
        assert!(cp_entry.version_id().is_none());
    }

    #[test]
    fn list_entry_is_delete_marker() {
        let dm = ListEntry::DeleteMarker {
            key: "k".to_string(),
            version_info: VersionInfo {
                version_id: "v".to_string(),
                is_latest: false,
            },
            last_modified: time::OffsetDateTime::now_utc(),
            owner_display_name: None,
            owner_id: None,
        };
        assert!(dm.is_delete_marker());

        let obj = ListEntry::Object(S3Object {
            key: "k".to_string(),
            size: 0,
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
        });
        assert!(!obj.is_delete_marker());

        let cp = ListEntry::CommonPrefix("p/".to_string());
        assert!(!cp.is_delete_marker());
    }
}
