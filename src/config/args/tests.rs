use super::*;
use crate::config::Config;
use proptest::prelude::*;

// ===========================================================================
// Helper
// ===========================================================================

fn args(extra: &[&str]) -> Vec<String> {
    let mut v = vec!["s3ls".to_string()];
    v.extend(extra.iter().map(|s| s.to_string()));
    v
}

// ===========================================================================
// 1. Basic / minimal parsing
// ===========================================================================

#[test]
fn parse_minimal_args() {
    let cli = parse_from_args(args(&["s3://bucket"])).unwrap();
    assert_eq!(cli.target, "s3://bucket");
}

// ===========================================================================
// 2. General options
// ===========================================================================

#[test]
fn recursive_long() {
    let cli = parse_from_args(args(&["s3://bucket", "--recursive"])).unwrap();
    assert!(cli.recursive);
}

#[test]
fn recursive_short() {
    let cli = parse_from_args(args(&["s3://bucket", "-r"])).unwrap();
    assert!(cli.recursive);
}

#[test]
fn all_versions() {
    let cli = parse_from_args(args(&["s3://bucket", "--all-versions"])).unwrap();
    assert!(cli.all_versions);
}

// ===========================================================================
// 2b. --hide-delete-markers
// ===========================================================================

#[test]
fn hide_delete_markers_with_all_versions() {
    let cli = parse_from_args(args(&[
        "s3://bucket",
        "--all-versions",
        "--hide-delete-markers",
    ]))
    .unwrap();
    assert!(cli.hide_delete_markers);
}

#[test]
fn hide_delete_markers_without_all_versions_rejected() {
    let result = parse_from_args(args(&["s3://bucket", "--hide-delete-markers"]));
    assert!(result.is_err());
}

#[test]
fn hide_delete_markers_default_is_false() {
    let cli = parse_from_args(args(&["s3://bucket", "--all-versions"])).unwrap();
    assert!(!cli.hide_delete_markers);
}

// ===========================================================================
// 2c. --bucket-name-prefix
// ===========================================================================

#[test]
fn bucket_name_prefix_parsed() {
    let cli = parse_from_args(args(&["--bucket-name-prefix", "data"])).unwrap();
    assert_eq!(cli.bucket_name_prefix.as_deref(), Some("data"));
}

#[test]
fn bucket_name_prefix_default_is_none() {
    let cli = parse_from_args(args(&["s3://bucket"])).unwrap();
    assert!(cli.bucket_name_prefix.is_none());
}

// ===========================================================================
// 2d. --max-depth
// ===========================================================================

#[test]
fn max_depth_with_recursive() {
    let cli = parse_from_args(args(&["s3://bucket", "--recursive", "--max-depth", "3"])).unwrap();
    assert_eq!(cli.max_depth, Some(3));
}

#[test]
fn max_depth_without_recursive_rejected() {
    let result = parse_from_args(args(&["s3://bucket", "--max-depth", "3"]));
    assert!(result.is_err());
}

#[test]
fn max_depth_default_is_none() {
    let cli = parse_from_args(args(&["s3://bucket", "--recursive"])).unwrap();
    assert!(cli.max_depth.is_none());
}

#[test]
fn max_depth_rejects_zero() {
    let result = parse_from_args(args(&["s3://bucket", "--recursive", "--max-depth", "0"]));
    assert!(result.is_err());
}

// ===========================================================================
// 3. Filtering
// ===========================================================================

#[test]
fn filter_include_regex() {
    let cli = parse_from_args(args(&["s3://bucket", "--filter-include-regex", r"\.csv$"])).unwrap();
    assert_eq!(cli.filter_include_regex.as_deref(), Some(r"\.csv$"));
}

#[test]
fn filter_exclude_regex() {
    let cli = parse_from_args(args(&["s3://bucket", "--filter-exclude-regex", r"^temp/"])).unwrap();
    assert_eq!(cli.filter_exclude_regex.as_deref(), Some(r"^temp/"));
}

#[test]
fn filter_mtime_before() {
    let cli = parse_from_args(args(&[
        "s3://bucket",
        "--filter-mtime-before",
        "2024-01-15T00:00:00Z",
    ]))
    .unwrap();
    assert!(cli.filter_mtime_before.is_some());
}

#[test]
fn filter_mtime_after() {
    let cli = parse_from_args(args(&[
        "s3://bucket",
        "--filter-mtime-after",
        "2023-06-01T12:00:00Z",
    ]))
    .unwrap();
    assert!(cli.filter_mtime_after.is_some());
}

#[test]
fn filter_mtime_normalizes_offset_to_utc() {
    let cli = parse_from_args(args(&[
        "s3://bucket",
        "--filter-mtime-before",
        "2024-06-01T09:00:00+09:00",
        "--filter-mtime-after",
        "2024-01-01 00:00:00.123Z",
    ]))
    .unwrap();
    let before = cli.filter_mtime_before.unwrap();
    let after = cli.filter_mtime_after.unwrap();
    assert_eq!(before.offset(), time::UtcOffset::UTC);
    assert_eq!(before.unix_timestamp(), 1_717_200_000);
    assert_eq!(after.unix_timestamp_nanos(), 1_704_067_200_123_000_000);
}

#[test]
fn filter_mtime_rejects_invalid_values() {
    for value in [
        "2024-06-01",
        "2024-06-01T00:00:00",
        "2024-06-01X00:00:00Z",
        "not a date",
    ] {
        for flag in ["--filter-mtime-before", "--filter-mtime-after"] {
            assert!(
                parse_from_args(args(&["s3://bucket", flag, value])).is_err(),
                "{flag} accepted {value}"
            );
        }
    }
}

#[test]
fn filter_smaller_size() {
    let cli = parse_from_args(args(&["s3://bucket", "--filter-smaller-size", "10MiB"])).unwrap();
    assert_eq!(cli.filter_smaller_size.as_deref(), Some("10MiB"));
}

#[test]
fn filter_larger_size() {
    let cli = parse_from_args(args(&["s3://bucket", "--filter-larger-size", "1GiB"])).unwrap();
    assert_eq!(cli.filter_larger_size.as_deref(), Some("1GiB"));
}

#[test]
fn storage_class_single() {
    let cli = parse_from_args(args(&["s3://bucket", "--storage-class", "GLACIER"])).unwrap();
    assert_eq!(cli.storage_class, Some(vec!["GLACIER".to_string()]));
}

#[test]
fn storage_class_multiple_comma_separated() {
    let cli = parse_from_args(args(&[
        "s3://bucket",
        "--storage-class",
        "STANDARD,GLACIER",
    ]))
    .unwrap();
    assert_eq!(
        cli.storage_class,
        Some(vec!["STANDARD".to_string(), "GLACIER".to_string()])
    );
}

#[test]
fn all_filters_combined() {
    let cli = parse_from_args(args(&[
        "s3://bucket/prefix",
        "--filter-include-regex",
        r"\.log$",
        "--filter-exclude-regex",
        r"^archive/",
        "--filter-mtime-before",
        "2024-06-01T00:00:00Z",
        "--filter-mtime-after",
        "2024-01-01T00:00:00Z",
        "--filter-smaller-size",
        "100MiB",
        "--filter-larger-size",
        "1KiB",
        "--storage-class",
        "STANDARD,INTELLIGENT_TIERING",
    ]))
    .unwrap();
    assert!(cli.filter_include_regex.is_some());
    assert!(cli.filter_exclude_regex.is_some());
    assert!(cli.filter_mtime_before.is_some());
    assert!(cli.filter_mtime_after.is_some());
    assert_eq!(cli.filter_smaller_size.as_deref(), Some("100MiB"));
    assert_eq!(cli.filter_larger_size.as_deref(), Some("1KiB"));
    assert_eq!(
        cli.storage_class,
        Some(vec![
            "STANDARD".to_string(),
            "INTELLIGENT_TIERING".to_string()
        ])
    );
}

#[test]
fn invalid_regex_rejected() {
    let result = parse_from_args(args(&[
        "s3://bucket",
        "--filter-include-regex",
        "(unclosed",
    ]));
    assert!(result.is_err());
}

// ===========================================================================
// 4. Sort
// ===========================================================================

#[test]
fn sort_single_key() {
    let cli = parse_from_args(args(&["s3://bucket", "--sort", "key"])).unwrap();
    assert_eq!(cli.sort, vec![SortField::Key]);
}

#[test]
fn sort_single_size() {
    let cli = parse_from_args(args(&["s3://bucket", "--sort", "size"])).unwrap();
    assert_eq!(cli.sort, vec![SortField::Size]);
}

#[test]
fn sort_single_date() {
    let cli = parse_from_args(args(&["s3://bucket", "--sort", "date"])).unwrap();
    assert_eq!(cli.sort, vec![SortField::Date]);
}

#[test]
fn sort_two_fields_date_key() {
    let cli = parse_from_args(args(&["s3://bucket", "--sort", "date,key"])).unwrap();
    assert_eq!(cli.sort, vec![SortField::Date, SortField::Key]);
}

#[test]
fn sort_two_fields_size_date() {
    let cli = parse_from_args(args(&["s3://bucket", "--sort", "size,date"])).unwrap();
    assert_eq!(cli.sort, vec![SortField::Size, SortField::Date]);
}

#[test]
fn sort_rejects_three_fields() {
    let result = build_config_from_args(args(&["s3://bucket", "--sort", "key,size,date"]));
    assert!(result.is_err());
}

#[test]
fn sort_rejects_duplicate_fields() {
    let result = build_config_from_args(args(&["s3://bucket", "--sort", "date,date"]));
    assert!(result.is_err());
}

#[test]
fn sort_invalid_value() {
    let result = parse_from_args(args(&["s3://bucket", "--sort", "name"]));
    assert!(result.is_err());
}

#[test]
fn sort_case_insensitive() {
    let cli = parse_from_args(args(&["s3://bucket", "--sort", "Date,KEY"])).unwrap();
    assert_eq!(cli.sort, vec![SortField::Date, SortField::Key]);
}

#[test]
fn reverse_flag() {
    let cli = parse_from_args(args(&["s3://bucket", "--reverse"])).unwrap();
    assert!(cli.reverse);
}

#[test]
fn sort_and_reverse_combo() {
    let cli = parse_from_args(args(&["s3://bucket", "--sort", "size,key", "--reverse"])).unwrap();
    assert_eq!(cli.sort, vec![SortField::Size, SortField::Key]);
    assert!(cli.reverse);
}

// ===========================================================================
// 4b. Sort field validation by listing mode
// ===========================================================================

#[test]
fn sort_object_listing_default_is_key() {
    let config = build_config_from_args(args(&["s3://bucket"])).unwrap();
    assert_eq!(config.sort, vec![SortField::Key]);
}

#[test]
fn sort_bucket_listing_default_is_bucket() {
    let config = build_config_from_args(args(&[])).unwrap();
    assert_eq!(config.sort, vec![SortField::Bucket]);
}

#[test]
fn sort_bucket_listing_accepts_bucket() {
    let config = build_config_from_args(args(&["--sort", "bucket"])).unwrap();
    assert_eq!(config.sort, vec![SortField::Bucket]);
}

#[test]
fn sort_bucket_listing_accepts_region() {
    let config = build_config_from_args(args(&["--sort", "region"])).unwrap();
    assert_eq!(config.sort, vec![SortField::Region]);
}

#[test]
fn sort_bucket_listing_accepts_date() {
    let config = build_config_from_args(args(&["--sort", "date"])).unwrap();
    assert_eq!(config.sort, vec![SortField::Date]);
}

#[test]
fn sort_bucket_listing_accepts_two_fields() {
    let config = build_config_from_args(args(&["--sort", "date,bucket"])).unwrap();
    assert_eq!(config.sort, vec![SortField::Date, SortField::Bucket]);
}

#[test]
fn sort_bucket_listing_rejects_key() {
    let result = build_config_from_args(args(&["--sort", "key"]));
    assert!(result.is_err());
    assert!(result.unwrap_err().contains("not valid for bucket listing"));
}

#[test]
fn sort_bucket_listing_rejects_size() {
    let result = build_config_from_args(args(&["--sort", "size"]));
    assert!(result.is_err());
    assert!(result.unwrap_err().contains("not valid for bucket listing"));
}

#[test]
fn sort_bucket_listing_rejects_three_fields() {
    let result = build_config_from_args(args(&["--sort", "bucket,region,date"]));
    assert!(result.is_err());
    assert!(result.unwrap_err().contains("at most 2 sort fields"));
}

#[test]
fn sort_object_listing_rejects_bucket() {
    let result = build_config_from_args(args(&["s3://bucket", "--sort", "bucket"]));
    assert!(result.is_err());
    assert!(result.unwrap_err().contains("not valid for object listing"));
}

#[test]
fn sort_object_listing_rejects_region() {
    let result = build_config_from_args(args(&["s3://bucket", "--sort", "region"]));
    assert!(result.is_err());
    assert!(result.unwrap_err().contains("not valid for object listing"));
}

#[test]
fn sort_bucket_listing_rejects_duplicate() {
    let result = build_config_from_args(args(&["--sort", "bucket,bucket"]));
    assert!(result.is_err());
    assert!(result.unwrap_err().contains("duplicate sort field"));
}

// ===========================================================================
// 4b-2. Object-only options rejected in bucket listing mode
// ===========================================================================

#[test]
fn bucket_listing_rejects_recursive() {
    let result = build_config_from_args(args(&["--recursive"]));
    assert!(result.is_err());
    assert!(
        result
            .unwrap_err()
            .contains("--recursive is not valid for bucket listing")
    );
}

#[test]
fn bucket_listing_rejects_all_versions() {
    let result = build_config_from_args(args(&["--all-versions"]));
    assert!(result.is_err());
    assert!(
        result
            .unwrap_err()
            .contains("--all-versions is not valid for bucket listing")
    );
}

#[test]
fn bucket_listing_rejects_max_depth() {
    let result = build_config_from_args(args(&["--recursive", "--max-depth", "3"]));
    assert!(result.is_err());
}

#[test]
fn bucket_listing_rejects_filter_include_regex() {
    let result = build_config_from_args(args(&["--filter-include-regex", r"\.csv$"]));
    assert!(result.is_err());
    assert!(
        result
            .unwrap_err()
            .contains("--filter-include-regex is not valid for bucket listing")
    );
}

#[test]
fn bucket_listing_rejects_filter_exclude_regex() {
    let result = build_config_from_args(args(&["--filter-exclude-regex", r"^temp/"]));
    assert!(result.is_err());
    assert!(
        result
            .unwrap_err()
            .contains("--filter-exclude-regex is not valid for bucket listing")
    );
}

#[test]
fn bucket_listing_rejects_filter_mtime_before() {
    let result = build_config_from_args(args(&["--filter-mtime-before", "2025-01-01T00:00:00Z"]));
    assert!(result.is_err());
    assert!(
        result
            .unwrap_err()
            .contains("--filter-mtime-before is not valid for bucket listing")
    );
}

#[test]
fn bucket_listing_rejects_filter_mtime_after() {
    let result = build_config_from_args(args(&["--filter-mtime-after", "2025-01-01T00:00:00Z"]));
    assert!(result.is_err());
    assert!(
        result
            .unwrap_err()
            .contains("--filter-mtime-after is not valid for bucket listing")
    );
}

#[test]
fn bucket_listing_rejects_filter_smaller_size() {
    let result = build_config_from_args(args(&["--filter-smaller-size", "10MiB"]));
    assert!(result.is_err());
    assert!(
        result
            .unwrap_err()
            .contains("--filter-smaller-size is not valid for bucket listing")
    );
}

#[test]
fn bucket_listing_rejects_filter_larger_size() {
    let result = build_config_from_args(args(&["--filter-larger-size", "1GiB"]));
    assert!(result.is_err());
    assert!(
        result
            .unwrap_err()
            .contains("--filter-larger-size is not valid for bucket listing")
    );
}

#[test]
fn bucket_listing_rejects_storage_class() {
    let result = build_config_from_args(args(&["--storage-class", "STANDARD"]));
    assert!(result.is_err());
    assert!(
        result
            .unwrap_err()
            .contains("--storage-class is not valid for bucket listing")
    );
}

#[test]
fn bucket_listing_allows_reverse() {
    let config = build_config_from_args(args(&["--reverse"])).unwrap();
    assert!(config.reverse);
}

#[test]
fn bucket_listing_allows_no_sort() {
    let config = build_config_from_args(args(&["--no-sort"])).unwrap();
    assert!(config.no_sort);
}

// Display flags that have no meaning for bucket rows should be rejected
// rather than silently ignored.
#[test]
fn bucket_listing_rejects_summarize() {
    let result = build_config_from_args(args(&["--summarize"]));
    assert!(result.is_err());
    assert!(
        result
            .unwrap_err()
            .contains("--summarize is not valid for bucket listing")
    );
}

#[test]
fn bucket_listing_rejects_human_readable() {
    let result = build_config_from_args(args(&["--human-readable"]));
    assert!(result.is_err());
    assert!(
        result
            .unwrap_err()
            .contains("--human-readable is not valid for bucket listing")
    );
}

#[test]
fn bucket_listing_rejects_show_relative_path() {
    let result = build_config_from_args(args(&["--show-relative-path"]));
    assert!(result.is_err());
    assert!(
        result
            .unwrap_err()
            .contains("--show-relative-path is not valid for bucket listing")
    );
}

#[test]
fn bucket_listing_rejects_show_etag() {
    let result = build_config_from_args(args(&["--show-etag"]));
    assert!(result.is_err());
    assert!(
        result
            .unwrap_err()
            .contains("--show-etag is not valid for bucket listing")
    );
}

#[test]
fn bucket_listing_rejects_show_storage_class() {
    let result = build_config_from_args(args(&["--show-storage-class"]));
    assert!(result.is_err());
    assert!(
        result
            .unwrap_err()
            .contains("--show-storage-class is not valid for bucket listing")
    );
}

#[test]
fn bucket_listing_rejects_show_checksum_algorithm() {
    let result = build_config_from_args(args(&["--show-checksum-algorithm"]));
    assert!(result.is_err());
    assert!(
        result
            .unwrap_err()
            .contains("--show-checksum-algorithm is not valid for bucket listing")
    );
}

#[test]
fn bucket_listing_rejects_show_checksum_type() {
    let result = build_config_from_args(args(&["--show-checksum-type"]));
    assert!(result.is_err());
    assert!(
        result
            .unwrap_err()
            .contains("--show-checksum-type is not valid for bucket listing")
    );
}

#[test]
fn bucket_listing_rejects_show_restore_status() {
    let result = build_config_from_args(args(&["--show-restore-status"]));
    assert!(result.is_err());
    assert!(
        result
            .unwrap_err()
            .contains("--show-restore-status is not valid for bucket listing")
    );
}

#[test]
fn bucket_listing_rejects_show_objects_only() {
    let result = build_config_from_args(args(&["--show-objects-only"]));
    assert!(result.is_err());
    assert!(
        result
            .unwrap_err()
            .contains("--show-objects-only is not valid for bucket listing")
    );
}

// ===========================================================================
// 4b-3. Bucket-only options rejected in object listing mode
// ===========================================================================

#[test]
fn object_listing_rejects_bucket_name_prefix() {
    let result = build_config_from_args(args(&["s3://bucket", "--bucket-name-prefix", "data"]));
    assert!(result.is_err());
    assert!(
        result
            .unwrap_err()
            .contains("--bucket-name-prefix is not valid for object listing")
    );
}

#[test]
fn object_listing_rejects_list_express_one_zone_buckets() {
    let result = build_config_from_args(args(&["s3://bucket", "--list-express-one-zone-buckets"]));
    assert!(result.is_err());
    assert!(
        result
            .unwrap_err()
            .contains("--list-express-one-zone-buckets is not valid for object listing")
    );
}

#[test]
fn object_listing_rejects_show_bucket_arn() {
    let result = build_config_from_args(args(&["s3://bucket", "--show-bucket-arn"]));
    assert!(result.is_err());
    assert!(
        result
            .unwrap_err()
            .contains("--show-bucket-arn is not valid for object listing")
    );
}

#[test]
fn bucket_listing_allows_bucket_name_prefix() {
    let config = build_config_from_args(args(&["--bucket-name-prefix", "data"])).unwrap();
    assert_eq!(config.bucket_name_prefix.as_deref(), Some("data"));
}

#[test]
fn bucket_listing_allows_show_bucket_arn() {
    let config = build_config_from_args(args(&["--show-bucket-arn"])).unwrap();
    assert!(config.display_config.show_bucket_arn);
}

// ===========================================================================
// 4c. --no-sort
// ===========================================================================

#[test]
fn no_sort_flag() {
    let cli = parse_from_args(args(&["s3://bucket", "--no-sort"])).unwrap();
    assert!(cli.no_sort);
}

#[test]
fn no_sort_conflicts_with_sort() {
    let result = parse_from_args(args(&["s3://bucket", "--no-sort", "--sort", "size"]));
    assert!(result.is_err());
}

#[test]
fn no_sort_conflicts_with_reverse() {
    let result = parse_from_args(args(&["s3://bucket", "--no-sort", "--reverse"]));
    assert!(result.is_err());
}

// ===========================================================================
// 5. Display
// ===========================================================================

#[test]
fn display_summary() {
    let cli = parse_from_args(args(&["s3://bucket", "--summarize"])).unwrap();
    assert!(cli.summary);
}

#[test]
fn display_human() {
    let cli = parse_from_args(args(&["s3://bucket", "--human-readable"])).unwrap();
    assert!(cli.human);
}

#[test]
fn display_show_relative_path() {
    let cli = parse_from_args(args(&["s3://bucket", "--show-relative-path"])).unwrap();
    assert!(cli.show_relative_path);
}

#[test]
fn display_show_etag() {
    let cli = parse_from_args(args(&["s3://bucket", "--show-etag"])).unwrap();
    assert!(cli.show_etag);
}

#[test]
fn display_show_storage_class() {
    let cli = parse_from_args(args(&["s3://bucket", "--show-storage-class"])).unwrap();
    assert!(cli.show_storage_class);
}

#[test]
fn display_show_checksum_algorithm() {
    let cli = parse_from_args(args(&["s3://bucket", "--show-checksum-algorithm"])).unwrap();
    assert!(cli.show_checksum_algorithm);
}

#[test]
fn display_show_checksum_type() {
    let cli = parse_from_args(args(&["s3://bucket", "--show-checksum-type"])).unwrap();
    assert!(cli.show_checksum_type);
}

#[test]
fn display_show_objects_only() {
    let cli = parse_from_args(args(&["s3://bucket", "--show-objects-only"])).unwrap();
    assert!(cli.show_objects_only);
}

#[test]
fn display_show_objects_only_default_false() {
    let cli = parse_from_args(args(&["s3://bucket"])).unwrap();
    assert!(!cli.show_objects_only);
}

#[test]
fn display_show_local_time() {
    let cli = parse_from_args(args(&["s3://bucket", "--show-local-time"])).unwrap();
    assert!(cli.show_local_time);
}

#[test]
fn display_show_local_time_default_false() {
    let cli = parse_from_args(args(&["s3://bucket"])).unwrap();
    assert!(!cli.show_local_time);
}

#[test]
fn display_json() {
    let cli = parse_from_args(args(&["s3://bucket", "--json"])).unwrap();
    assert!(cli.json);
}

#[test]
fn all_display_options_combined() {
    let cli = parse_from_args(args(&[
        "s3://bucket",
        "--summarize",
        "--human-readable",
        "--show-relative-path",
        "--show-etag",
        "--show-storage-class",
        "--show-checksum-algorithm",
        "--show-checksum-type",
        "--header",
    ]))
    .unwrap();
    assert!(cli.summary);
    assert!(cli.human);
    assert!(cli.show_relative_path);
    assert!(cli.show_etag);
    assert!(cli.show_storage_class);
    assert!(cli.show_checksum_algorithm);
    assert!(cli.show_checksum_type);
    assert!(cli.header);
}

// ===========================================================================
// 6. Tracing
// ===========================================================================

#[test]
fn tracing_json_tracing() {
    let cli = parse_from_args(args(&["s3://bucket", "--json-tracing"])).unwrap();
    assert!(cli.json_tracing);
}

#[test]
fn tracing_aws_sdk_tracing() {
    let cli = parse_from_args(args(&["s3://bucket", "--aws-sdk-tracing"])).unwrap();
    assert!(cli.aws_sdk_tracing);
}

#[test]
fn tracing_span_events_tracing() {
    let cli = parse_from_args(args(&["s3://bucket", "--span-events-tracing"])).unwrap();
    assert!(cli.span_events_tracing);
}

#[test]
fn tracing_disable_color_tracing() {
    let cli = parse_from_args(args(&["s3://bucket", "--disable-color-tracing"])).unwrap();
    assert!(cli.disable_color_tracing);
}

// ===========================================================================
// 7. AWS Configuration
// ===========================================================================

#[test]
fn aws_profile_region_endpoint_path_style() {
    let cli = parse_from_args(args(&[
        "s3://bucket",
        "--target-profile",
        "prod",
        "--target-region",
        "us-west-2",
        "--target-endpoint-url",
        "https://custom.endpoint.example.com",
        "--target-force-path-style",
    ]))
    .unwrap();
    assert_eq!(cli.target_profile.as_deref(), Some("prod"));
    assert_eq!(cli.target_region.as_deref(), Some("us-west-2"));
    assert_eq!(
        cli.target_endpoint_url.as_deref(),
        Some("https://custom.endpoint.example.com")
    );
    assert!(cli.target_force_path_style);
}

#[test]
fn aws_access_keys_with_session_token() {
    let cli = parse_from_args(args(&[
        "s3://bucket",
        "--target-access-key",
        "AKIAIOSFODNN7EXAMPLE",
        "--target-secret-access-key",
        "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
        "--target-session-token",
        "FwoGZXIvYXdzEBYaDExampleSessionToken",
    ]))
    .unwrap();
    assert_eq!(
        cli.target_access_key.as_deref(),
        Some("AKIAIOSFODNN7EXAMPLE")
    );
    assert_eq!(
        cli.target_secret_access_key.as_deref(),
        Some("wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY")
    );
    assert_eq!(
        cli.target_session_token.as_deref(),
        Some("FwoGZXIvYXdzEBYaDExampleSessionToken")
    );
}

#[test]
fn aws_profile_conflicts_with_access_key() {
    let result = parse_from_args(args(&[
        "s3://bucket",
        "--target-profile",
        "prod",
        "--target-access-key",
        "AKIAIOSFODNN7EXAMPLE",
        "--target-secret-access-key",
        "secret",
    ]));
    assert!(result.is_err());
}

#[test]
fn aws_access_key_requires_secret_key() {
    let result = parse_from_args(args(&[
        "s3://bucket",
        "--target-access-key",
        "AKIAIOSFODNN7EXAMPLE",
    ]));
    assert!(result.is_err());
}

#[test]
fn aws_accelerate() {
    let cli = parse_from_args(args(&["s3://bucket", "--target-accelerate"])).unwrap();
    assert!(cli.target_accelerate);
}

#[test]
fn aws_request_payer() {
    let cli = parse_from_args(args(&["s3://bucket", "--target-request-payer"])).unwrap();
    assert!(cli.target_request_payer);
}

#[test]
fn aws_disable_stalled_stream_protection() {
    let cli = parse_from_args(args(&[
        "s3://bucket",
        "--disable-stalled-stream-protection",
    ]))
    .unwrap();
    assert!(cli.disable_stalled_stream_protection);
}

// ===========================================================================
// 8. Performance
// ===========================================================================

#[test]
fn perf_max_parallel_listings() {
    let cli = parse_from_args(args(&["s3://bucket", "--max-parallel-listings", "64"])).unwrap();
    assert_eq!(cli.max_parallel_listings, 64);
}

#[test]
fn perf_rate_limit_api() {
    let cli = parse_from_args(args(&["s3://bucket", "--rate-limit-api", "100"])).unwrap();
    assert_eq!(cli.rate_limit_api, Some(100));
}

#[test]
fn perf_rate_limit_api_default_none() {
    let cli = parse_from_args(args(&["s3://bucket"])).unwrap();
    assert!(cli.rate_limit_api.is_none());
}

#[test]
fn perf_rate_limit_api_rejects_below_10() {
    let result = parse_from_args(args(&["s3://bucket", "--rate-limit-api", "9"]));
    assert!(result.is_err());
}

#[test]
fn perf_rate_limit_api_accepts_10() {
    let cli = parse_from_args(args(&["s3://bucket", "--rate-limit-api", "10"])).unwrap();
    assert_eq!(cli.rate_limit_api, Some(10));
}

#[test]
fn perf_max_parallel_listing_max_depth() {
    let cli = parse_from_args(args(&[
        "s3://bucket",
        "--max-parallel-listing-max-depth",
        "5",
    ]))
    .unwrap();
    assert_eq!(cli.max_parallel_listing_max_depth, 5);
}

#[test]
fn perf_object_listing_queue_size() {
    let cli = parse_from_args(args(&[
        "s3://bucket",
        "--object-listing-queue-size",
        "500000",
    ]))
    .unwrap();
    assert_eq!(cli.object_listing_queue_size, 500000);
}

#[test]
fn perf_allow_parallel_listings_in_express_one_zone() {
    let cli = parse_from_args(args(&[
        "s3://bucket",
        "--allow-parallel-listings-in-express-one-zone",
    ]))
    .unwrap();
    assert!(cli.allow_parallel_listings_in_express_one_zone);
}

#[test]
fn perf_reject_zero_max_parallel_listings() {
    let result = parse_from_args(args(&["s3://bucket", "--max-parallel-listings", "0"]));
    assert!(result.is_err());
}

#[test]
fn perf_reject_zero_max_parallel_listing_max_depth() {
    let result = parse_from_args(args(&[
        "s3://bucket",
        "--max-parallel-listing-max-depth",
        "0",
    ]));
    assert!(result.is_err());
}

#[test]
fn perf_reject_zero_object_listing_queue_size() {
    let result = parse_from_args(args(&["s3://bucket", "--object-listing-queue-size", "0"]));
    assert!(result.is_err());
}

// ===========================================================================
// 9. Retry
// ===========================================================================

#[test]
fn retry_aws_max_attempts() {
    let cli = parse_from_args(args(&["s3://bucket", "--aws-max-attempts", "5"])).unwrap();
    assert_eq!(cli.aws_max_attempts, 5);
}

#[test]
fn retry_initial_backoff_milliseconds() {
    let cli = parse_from_args(args(&[
        "s3://bucket",
        "--initial-backoff-milliseconds",
        "250",
    ]))
    .unwrap();
    assert_eq!(cli.initial_backoff_milliseconds, 250);
}

// ===========================================================================
// 10. Timeout
// ===========================================================================

#[test]
fn timeout_operation() {
    let cli = parse_from_args(args(&[
        "s3://bucket",
        "--operation-timeout-milliseconds",
        "30000",
    ]))
    .unwrap();
    assert_eq!(cli.operation_timeout_milliseconds, Some(30000));
}

#[test]
fn timeout_operation_attempt() {
    let cli = parse_from_args(args(&[
        "s3://bucket",
        "--operation-attempt-timeout-milliseconds",
        "5000",
    ]))
    .unwrap();
    assert_eq!(cli.operation_attempt_timeout_milliseconds, Some(5000));
}

#[test]
fn timeout_connect() {
    let cli = parse_from_args(args(&[
        "s3://bucket",
        "--connect-timeout-milliseconds",
        "3000",
    ]))
    .unwrap();
    assert_eq!(cli.connect_timeout_milliseconds, Some(3000));
}

#[test]
fn timeout_read() {
    let cli = parse_from_args(args(&[
        "s3://bucket",
        "--read-timeout-milliseconds",
        "10000",
    ]))
    .unwrap();
    assert_eq!(cli.read_timeout_milliseconds, Some(10000));
}

// ===========================================================================
// 11. Advanced
// ===========================================================================

#[test]
fn advanced_max_keys() {
    let cli = parse_from_args(args(&["s3://bucket", "--max-keys", "500"])).unwrap();
    assert_eq!(cli.max_keys, 500);
}

#[test]
fn advanced_reject_max_keys_zero() {
    let result = parse_from_args(args(&["s3://bucket", "--max-keys", "0"]));
    assert!(result.is_err());
}

#[test]
fn advanced_reject_max_keys_above_range() {
    let result = parse_from_args(args(&["s3://bucket", "--max-keys", "1001"]));
    assert!(result.is_err());
}

// ===========================================================================
// 12. Target validation
// ===========================================================================

#[test]
fn target_invalid_no_s3_prefix() {
    let result = parse_from_args(args(&["mybucket/prefix"]));
    assert!(result.is_err());
}

#[test]
fn target_missing_enters_bucket_listing_mode() {
    let cli = parse_from_args(args(&[])).unwrap();
    assert_eq!(cli.target, "");
}

#[test]
fn target_bucket_only() {
    let cli = parse_from_args(args(&["s3://mybucket"])).unwrap();
    assert_eq!(cli.target, "s3://mybucket");
}

#[test]
fn target_bucket_with_trailing_slash() {
    let cli = parse_from_args(args(&["s3://mybucket/"])).unwrap();
    assert_eq!(cli.target, "s3://mybucket/");
}

#[test]
fn target_bucket_with_special_characters_in_prefix() {
    // '?', '#', '%' and dot segments are valid in S3 keys, so the CLI must accept them as given.
    for target in [
        "s3://mybucket/data#old/",
        "s3://mybucket/data?old/",
        "s3://mybucket/a?b#c?d#e/",
        "s3://mybucket/#top",
        "s3://mybucket/?top",
        "s3://mybucket/%FF",
        "s3://mybucket/100%",
        "s3://mybucket/a%20b c",
        "s3://mybucket/a/../b",
        "s3://mybucket/./a/./b/",
        "s3://mybucket//",
    ] {
        let cli = parse_from_args(args(&[target])).unwrap();
        assert_eq!(cli.target, target);
    }
}

#[test]
fn target_rejects_question_mark_or_hash_after_bucket() {
    // Without '/' after the bucket name, there is no prefix to attach '?' or '#' to.
    for target in [
        "s3://mybucket?old",
        "s3://mybucket#old",
        "s3://mybucket?",
        "s3://mybucket#",
        "s3://mybucket?old/",
        "s3://mybucket#old/",
        "s3://mybucket?a/b#c",
        "s3://mybucket#a/b?c",
        "s3://mybucket?#",
        "s3://?",
        "s3://#old/",
    ] {
        let error = parse_from_args(args(&[target])).unwrap_err();
        assert_eq!(
            error.kind(),
            clap::error::ErrorKind::ValueValidation,
            "target: {target}"
        );
        assert_eq!(error.exit_code(), 2, "target: {target}");
        assert!(
            error
                .to_string()
                .contains("'?' or '#' directly after the bucket name is not allowed"),
            "target: {target}, error: {error}"
        );

        // build_config_from_args() reports the same argument error.
        let message = build_config_from_args(args(&[target])).unwrap_err();
        assert!(
            message.contains("'?' or '#' directly after the bucket name is not allowed"),
            "target: {target}, message: {message}"
        );
    }
}

#[test]
fn check_s3_target_rejects_question_mark_or_hash_after_bucket() {
    for target in ["s3://mybucket?old", "s3://mybucket#old"] {
        assert_eq!(
            check_s3_target(target).unwrap_err(),
            ERROR_MESSAGE_QUERY_OR_FRAGMENT_AFTER_BUCKET,
            "target: {target}"
        );
    }
}

#[test]
fn check_s3_target_accepts_question_mark_or_hash_after_slash() {
    for target in [
        "",
        "s3://mybucket",
        "s3://mybucket/",
        "s3://mybucket/?old",
        "s3://mybucket/#old",
        "s3://mybucket/?",
        "s3://mybucket/#",
        "s3://mybucket/a?b#c",
    ] {
        assert_eq!(check_s3_target(target).unwrap(), target, "target: {target}");
    }
}

#[test]
fn check_s3_target_accepts_access_point_arn() {
    for target in [
        "s3://arn:aws:s3:us-east-1:111111111111:accesspoint/my-ap",
        "s3://arn:aws:s3:us-east-1:111111111111:accesspoint/my-ap/",
        "s3://arn:aws:s3:us-east-1:111111111111:accesspoint/my-ap/dir/?key#",
        "s3://arn:aws:s3::111111111111:accesspoint/abcdefghijklm.mrap/key",
        "s3://arn:aws:s3express:us-east-1:111111111111:accesspoint/name--use1-az4--xa-s3",
        "s3://arn:aws:s3express:us-east-1:111111111111:accesspoint/name--use1-az4--xa-s3/key",
        "s3://arn:aws:s3express:us-east-1:111111111111:accesspoint:name--use1-az4--xa-s3/key",
        "s3://arn:aws:s3:us-west-2:111111111111:accesspoint:my-ap/logs/",
        "s3://arn:aws:s3-object-lambda:us-west-2:111111111111:accesspoint:my-banner/",
        "s3://arn:aws:s3-object-lambda:us-west-2:111111111111:accesspoint/my-banner",
        "s3://arn:aws:s3-outposts:us-east-1:111111111111:outpost:op-01234567890123456:accesspoint:my-ap/",
        "s3://arn:aws:s3-outposts:us-east-1:111111111111:outpost/op-01234567890123456/accesspoint/my-ap/key",
    ] {
        assert_eq!(check_s3_target(target).unwrap(), target, "target: {target}");
    }
}

#[test]
fn check_s3_target_rejects_unsupported_arn() {
    for target in [
        "s3://arn:aws",
        "s3://arn:aws:s3:::my-bucket",
        "s3://arn:aws:s3:us-east-1:111111111111:accesspoint",
        "s3://arn:aws:s3:us-east-1:111111111111:accesspoint/my-ap?x",
        "s3://arn:aws:s3express:us-east-1:111111111111:accesspoint/name",
        "s3://arn:aws:s3express:us-east-1:111111111111:accesspoint/name--use1-az4--x-s3",
        "s3://arn:aws:s3express:us-east-1:111111111111:bucket/name--use1-az4--xa-s3",
        "s3://arn:aws:s3-outposts:us-east-1:111111111111:outpost/op-1/bucket/my-bucket",
        "s3://arn:aws:s3-object-lambda::111111111111:accesspoint/my-ap",
    ] {
        assert_eq!(
            check_s3_target(target).unwrap_err(),
            ERROR_MESSAGE_UNSUPPORTED_ARN,
            "target: {target}"
        );
        assert!(
            parse_from_args(args(&[target])).is_err(),
            "target: {target}"
        );
    }
}

#[test]
fn config_target_access_point_arn() {
    let config = Config::try_from(
        parse_from_args(args(&[
            "s3://arn:aws:s3:us-east-1:111111111111:accesspoint/my-ap/dir/",
        ]))
        .unwrap(),
    )
    .unwrap();
    assert_eq!(
        config.target.bucket,
        "arn:aws:s3:us-east-1:111111111111:accesspoint/my-ap"
    );
    assert_eq!(config.target.prefix.as_deref(), Some("dir/"));

    let config = Config::try_from(
        parse_from_args(args(&[
            "s3://arn:aws:s3express:us-east-1:111111111111:accesspoint/name--use1-az4--xa-s3/dir/",
        ]))
        .unwrap(),
    )
    .unwrap();
    assert_eq!(config.target.bucket, "name--use1-az4--xa-s3");
    assert_eq!(config.target.prefix.as_deref(), Some("dir/"));
}

#[test]
fn config_target_arn_region() {
    const EXPRESS_ARN: &str =
        "s3://arn:aws:s3express:us-west-2:111111111111:accesspoint/name--usw2-az1--xa-s3/dir/";
    let region = |arguments: &[&str]| {
        build_config_from_args(args(arguments))
            .map(|config| config.target_client_config.unwrap().region)
    };

    // The region of an access point ARN for directory buckets is used for the client.
    assert_eq!(
        region(&[EXPRESS_ARN]).unwrap().as_deref(),
        Some("us-west-2")
    );
    assert_eq!(
        region(&[EXPRESS_ARN, "--target-region", "us-west-2"])
            .unwrap()
            .as_deref(),
        Some("us-west-2")
    );
    assert_eq!(
        region(&[EXPRESS_ARN, "--target-region", "us-east-1"]).unwrap_err(),
        "--target-region 'us-east-1' does not match the region 'us-west-2' of the access point ARN"
    );

    // The AWS SDK resolves the region of any other access point ARN by itself.
    for target in [
        "s3://arn:aws:s3:us-west-2:111111111111:accesspoint/my-ap/",
        "s3://name--usw2-az1--xa-s3/",
        "s3://bucket",
    ] {
        assert_eq!(region(&[target]).unwrap(), None, "target: {target}");
        assert_eq!(
            region(&[target, "--target-region", "us-east-1"])
                .unwrap()
                .as_deref(),
            Some("us-east-1"),
            "target: {target}"
        );
    }
}

#[test]
fn check_s3_target_invalid_scheme_keeps_generic_message() {
    // A target that is not an S3 path is reported as such, even if it contains '?' or '#'.
    for target in ["mybucket?old", "s3://", "s3:/mybucket#old", "?", "#"] {
        assert_eq!(
            check_s3_target(target).unwrap_err(),
            ERROR_MESSAGE_INVALID_TARGET,
            "target: {target}"
        );
    }
}

// ===========================================================================
// 13. Defaults
// ===========================================================================

#[test]
fn verify_all_defaults() {
    let cli = parse_from_args(args(&["s3://bucket"])).unwrap();

    // Target
    assert_eq!(cli.target, "s3://bucket");

    // General
    assert!(!cli.recursive);
    assert!(!cli.all_versions);
    assert!(!cli.hide_delete_markers);
    assert!(cli.max_depth.is_none());
    assert!(cli.bucket_name_prefix.is_none());

    // Filtering
    assert!(cli.filter_include_regex.is_none());
    assert!(cli.filter_exclude_regex.is_none());
    assert!(cli.filter_mtime_before.is_none());
    assert!(cli.filter_mtime_after.is_none());
    assert!(cli.filter_smaller_size.is_none());
    assert!(cli.filter_larger_size.is_none());
    assert!(cli.storage_class.is_none());

    // Sort (no default — Config::try_from applies mode-specific default)
    assert!(cli.sort.is_empty());
    assert!(!cli.reverse);
    assert!(!cli.no_sort);

    // Display
    assert!(!cli.summary);
    assert!(!cli.human);
    assert!(!cli.show_relative_path);
    assert!(!cli.show_etag);
    assert!(!cli.show_storage_class);
    assert!(!cli.show_checksum_algorithm);
    assert!(!cli.show_checksum_type);
    assert!(!cli.show_bucket_arn);
    assert!(!cli.json);

    // Tracing
    assert!(!cli.json_tracing);
    assert!(!cli.aws_sdk_tracing);
    assert!(!cli.span_events_tracing);
    assert!(!cli.disable_color_tracing);

    // AWS Configuration
    assert!(cli.aws_config_file.is_none());
    assert!(cli.aws_shared_credentials_file.is_none());
    assert!(cli.target_profile.is_none());
    assert!(cli.target_access_key.is_none());
    assert!(cli.target_secret_access_key.is_none());
    assert!(cli.target_session_token.is_none());
    assert!(cli.target_region.is_none());
    assert!(cli.target_endpoint_url.is_none());
    assert!(!cli.target_force_path_style);
    assert!(!cli.target_accelerate);
    assert!(!cli.target_request_payer);
    assert!(!cli.disable_stalled_stream_protection);

    // Performance
    assert_eq!(cli.max_parallel_listings, 64);
    assert_eq!(cli.max_parallel_listing_max_depth, 2);
    assert_eq!(cli.object_listing_queue_size, 200000);
    assert!(!cli.allow_parallel_listings_in_express_one_zone);

    // Retry
    assert_eq!(cli.aws_max_attempts, 10);
    assert_eq!(cli.initial_backoff_milliseconds, 100);

    // Timeout
    assert!(cli.operation_timeout_milliseconds.is_none());
    assert!(cli.operation_attempt_timeout_milliseconds.is_none());
    assert!(cli.connect_timeout_milliseconds.is_none());
    assert!(cli.read_timeout_milliseconds.is_none());

    // Advanced
    assert_eq!(cli.max_keys, 1000);
    assert!(cli.auto_complete_shell.is_none());
}

// ===========================================================================
// 14. Property tests (proptest)
// ===========================================================================

proptest! {
    #[test]
    fn proptest_reject_invalid_targets(target in "[a-z]{1,20}") {
        // Strings that do not start with s3:// and have length > 5 after prefix should fail
        let result = parse_from_args(args(&[&target]));
        prop_assert!(result.is_err());
    }

    #[test]
    fn proptest_accept_valid_targets(bucket in "[a-z][a-z0-9\\-]{2,20}") {
        let target = format!("s3://{bucket}");
        let result = parse_from_args(args(&[&target]));
        prop_assert!(result.is_ok());
    }

    #[test]
    fn proptest_target_prefix_is_literal(prefix in "\\PC{1,40}") {
        // Any UTF-8 string is a valid S3 key, so whatever follows "s3://bucket/" is the prefix,
        // exactly as given.
        let target = format!("s3://my-bucket/{prefix}");
        let config = build_config_from_args(vec!["s3ls".to_string(), target.clone()]).unwrap();
        prop_assert_eq!(&config.target.bucket, "my-bucket");
        prop_assert_eq!(config.target.prefix.as_deref(), Some(prefix.as_str()));
        prop_assert_eq!(config.target.to_string(), target);
    }

    #[test]
    fn proptest_target_question_mark_or_hash_after_bucket_is_rejected(
        bucket in "[a-z][a-z0-9\\-]{2,20}",
        delimiter in "[?#]",
        rest in "\\PC{0,40}",
    ) {
        // Whatever follows, '?' or '#' directly after the bucket name is never a prefix.
        let target = format!("s3://{bucket}{delimiter}{rest}");
        prop_assert!(parse_from_args(args(&[&target])).is_err());
        prop_assert!(crate::types::S3Target::parse(&target).is_err());
    }

    #[test]
    fn proptest_target_value_parser_agrees_with_s3_target_parse(
        bucket in "[a-z][a-z0-9\\-]{2,20}",
        rest in "[/?#a-z%. ]{0,20}",
    ) {
        // The CLI value parser and S3Target::parse() must accept exactly the same targets.
        let target = format!("s3://{bucket}{rest}");
        prop_assert_eq!(
            check_s3_target(&target).is_ok(),
            crate::types::S3Target::parse(&target).is_ok(),
            "target: {}", target
        );
    }

    #[test]
    fn proptest_target_arn_value_parser_agrees_with_s3_target_parse(
        partition in "(aws|aws-cn|gcp)",
        service in "(s3|s3express|s3-outposts|s3-object-lambda)",
        region in "(|us-east-1)",
        account in "(|111111111111|abc)",
        resource in "(:accesspoint|:bucket|:outpost/op-1/accesspoint|:outpost:op-1:accesspoint|)",
        rest in "[/:?#a-z-]{0,12}(--xa-s3|--x-s3)?[/?#a-z]{0,6}",
    ) {
        // The CLI value parser and S3Target::parse() must accept exactly the same ARN targets.
        let target = format!("s3://arn:{partition}:{service}:{region}:{account}{resource}{rest}");
        let parsed = crate::types::S3Target::parse(&target);
        prop_assert_eq!(check_s3_target(&target).is_ok(), parsed.is_ok(), "target: {}", target);
        if let Ok(parsed) = parsed {
            // Nothing of the given target is lost: the access point name and the prefix are kept.
            let prefix = parsed.prefix.as_deref().unwrap_or("");
            let name = parsed.bucket.rsplit(['/', ':']).next().unwrap();
            prop_assert!(
                target.ends_with(&format!("accesspoint/{name}/{prefix}"))
                    || target.ends_with(&format!("accesspoint:{name}/{prefix}"))
                    || (prefix.is_empty()
                        && (target.ends_with(&format!("accesspoint/{name}"))
                            || target.ends_with(&format!("accesspoint:{name}")))),
                "target: {}", target
            );
        }
    }

    #[test]
    fn proptest_flag_aliases_recursive(use_short in proptest::bool::ANY) {
        let flag = if use_short { "-r" } else { "--recursive" };
        let cli = parse_from_args(args(&["s3://bucket", flag])).unwrap();
        prop_assert!(cli.recursive);
    }
}

// ===========================================================================
// 15. Human bytes (parse_human_bytes from parent module)
// ===========================================================================

#[test]
fn human_bytes_mib() {
    assert_eq!(parse_human_bytes("1MiB").unwrap(), 1024 * 1024);
}

#[test]
fn human_bytes_gib() {
    assert_eq!(parse_human_bytes("1GiB").unwrap(), 1024 * 1024 * 1024);
}

#[test]
fn human_bytes_kib() {
    assert_eq!(parse_human_bytes("1KiB").unwrap(), 1024);
}

#[test]
fn human_bytes_plain() {
    assert_eq!(parse_human_bytes("4096").unwrap(), 4096);
}

#[test]
fn human_bytes_invalid() {
    assert!(parse_human_bytes("notanumber").is_err());
}

#[test]
fn human_bytes_zero() {
    assert_eq!(parse_human_bytes("0").unwrap(), 0);
}

#[test]
fn human_bytes_tib() {
    assert_eq!(
        parse_human_bytes("1TiB").unwrap(),
        1024u64 * 1024 * 1024 * 1024
    );
}

#[test]
fn human_bytes_large_value_8eib() {
    // 8 EiB = 8 * 2^60 = 9223372036854775808 which fits in u64
    let result = parse_human_bytes("8EiB");
    assert!(result.is_ok());
    assert_eq!(
        result.unwrap(),
        8u64 * 1024 * 1024 * 1024 * 1024 * 1024 * 1024
    );
}

// ===========================================================================
// 16. Full combination
// ===========================================================================

#[test]
fn full_combination_many_flags() {
    let cli = parse_from_args(args(&[
        "s3://my-bucket/logs/2024/",
        "--recursive",
        "--all-versions",
        "--filter-include-regex",
        r"\.json$",
        "--filter-smaller-size",
        "50MiB",
        "--filter-larger-size",
        "1KiB",
        "--storage-class",
        "STANDARD,GLACIER",
        "--sort",
        "date",
        "--reverse",
        "--summarize",
        "--human-readable",
        "--show-relative-path",
        "--show-etag",
        "--header",
        "--target-region",
        "eu-west-1",
        "--max-parallel-listings",
        "64",
        "--max-keys",
        "500",
        "--aws-max-attempts",
        "3",
        "--operation-timeout-milliseconds",
        "60000",
    ]))
    .unwrap();

    assert_eq!(cli.target, "s3://my-bucket/logs/2024/");
    assert!(cli.recursive);
    assert!(cli.all_versions);
    assert_eq!(cli.filter_include_regex.as_deref(), Some(r"\.json$"));
    assert_eq!(cli.filter_smaller_size.as_deref(), Some("50MiB"));
    assert_eq!(cli.filter_larger_size.as_deref(), Some("1KiB"));
    assert_eq!(
        cli.storage_class,
        Some(vec!["STANDARD".to_string(), "GLACIER".to_string()])
    );
    assert_eq!(cli.sort, vec![SortField::Date]);
    assert!(cli.reverse);
    assert!(cli.summary);
    assert!(cli.human);
    assert!(cli.show_relative_path);
    assert!(cli.show_etag);
    assert!(cli.header);
    assert_eq!(cli.target_region.as_deref(), Some("eu-west-1"));
    assert_eq!(cli.max_parallel_listings, 64);
    assert_eq!(cli.max_keys, 500);
    assert_eq!(cli.aws_max_attempts, 3);
    assert_eq!(cli.operation_timeout_milliseconds, Some(60000));
}

// ===========================================================================
// 17. Help / version
// ===========================================================================

#[test]
fn help_does_not_panic() {
    let result = parse_from_args(args(&["--help"]));
    assert!(result.is_err());
    let err = result.unwrap_err();
    assert_eq!(err.kind(), clap::error::ErrorKind::DisplayHelp);
}

#[test]
fn version_does_not_panic() {
    let result = parse_from_args(args(&["--version"]));
    assert!(result.is_err());
    let err = result.unwrap_err();
    assert_eq!(err.kind(), clap::error::ErrorKind::DisplayVersion);
}

// ===========================================================================
// Config building tests
// ===========================================================================

#[test]
fn config_from_minimal_args() {
    let config = build_config_from_args(vec!["s3ls", "s3://my-bucket/prefix/"]).unwrap();
    assert_eq!(config.target.bucket, "my-bucket");
    assert_eq!(config.target.prefix.as_deref(), Some("prefix/"));
    assert!(!config.recursive);
    assert!(!config.all_versions);
}

#[test]
fn config_from_full_args() {
    let config = build_config_from_args(vec![
        "s3ls",
        "s3://bucket/logs/",
        "--recursive",
        "--all-versions",
        "--filter-include-regex",
        r".*\.log$",
        "--filter-larger-size",
        "1GiB",
        "--storage-class",
        "STANDARD,GLACIER",
        "--sort",
        "date",
        "--reverse",
        "--summarize",
        "--json",
    ])
    .unwrap();
    assert!(config.recursive);
    assert!(config.all_versions);
    assert!(config.filter_config.include_regex.is_some());
    assert_eq!(config.filter_config.larger_size, Some(1024 * 1024 * 1024));
    assert_eq!(
        config.filter_config.storage_class.unwrap(),
        vec!["STANDARD", "GLACIER"]
    );
    assert_eq!(config.sort, vec![SortField::Date]);
    assert!(config.reverse);
    assert!(config.display_config.summary);
    assert!(config.display_config.json);
}

#[test]
fn config_filter_size_values_are_u64() {
    let config = build_config_from_args(vec![
        "s3ls",
        "s3://bucket/",
        "--filter-larger-size",
        "1GiB",
        "--filter-smaller-size",
        "2GiB",
    ])
    .unwrap();
    assert_eq!(config.filter_config.larger_size, Some(1024 * 1024 * 1024));
    assert_eq!(
        config.filter_config.smaller_size,
        Some(2 * 1024 * 1024 * 1024)
    );
}

#[test]
fn config_filter_size_lowercase_b_suffix_means_bits() {
    // The last letter of the suffix is case-sensitive: "B" is bytes, "b" is bits.
    let cases = [
        ("8MB", 8_000_000_u64),
        ("8Mb", 1_000_000),
        ("8mb", 1_000_000),
        ("8MiB", 8 * 1024 * 1024),
        ("8Mib", 1024 * 1024),
        ("5GiB", 5 * 1024 * 1024 * 1024),
        ("5gib", 671_088_640),
    ];

    for (value, expected_bytes) in cases {
        let config = build_config_from_args(vec![
            "s3ls",
            "s3://bucket/",
            "--filter-larger-size",
            value,
            "--filter-smaller-size",
            value,
        ])
        .unwrap();
        assert_eq!(
            config.filter_config.larger_size,
            Some(expected_bytes),
            "value: {value}"
        );
        assert_eq!(
            config.filter_config.smaller_size,
            Some(expected_bytes),
            "value: {value}"
        );
    }
}

#[test]
fn filter_size_long_help_documents_bits_suffix() {
    use clap::CommandFactory;

    let command = CLIArgs::command();
    for id in ["filter_smaller_size", "filter_larger_size"] {
        let long_help = command
            .get_arguments()
            .find(|arg| arg.get_id() == id)
            .unwrap()
            .get_long_help()
            .unwrap()
            .to_string();
        assert!(
            long_help.contains("A suffix ending in a lowercase b means bits, not bytes"),
            "option: {id}, long_help: {long_help}"
        );
    }
}

#[test]
fn config_target_prefix_with_question_mark_and_hash() {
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

    for (target, expected_prefix) in cases {
        let config = build_config_from_args(vec!["s3ls", target]).unwrap();
        assert_eq!(config.target.bucket, "test-bucket", "target: {target}");
        assert_eq!(
            config.target.prefix.as_deref(),
            Some(expected_prefix),
            "target: {target}"
        );
    }
}

#[test]
fn config_target_prefix_is_literal() {
    // The prefix is used as given: no percent-decoding and no "." / ".." normalization.
    let cases = [
        ("s3://test-bucket/a%23b%3Fc#d", Some("a%23b%3Fc#d")),
        ("s3://test-bucket/%FF", Some("%FF")),
        ("s3://test-bucket/100%", Some("100%")),
        ("s3://test-bucket/a%20b c", Some("a%20b c")),
        ("s3://test-bucket/a/../b", Some("a/../b")),
        ("s3://test-bucket/./a/./b/", Some("./a/./b/")),
        (
            "s3://test-bucket/a?x/../y#%2e%2e/z",
            Some("a?x/../y#%2e%2e/z"),
        ),
        ("s3://test-bucket/dir\\file", Some("dir\\file")),
        ("s3://test-bucket//", Some("/")),
        ("s3://test-bucket/", None),
        ("s3://test-bucket", None),
    ];

    for (target, expected_prefix) in cases {
        let config = build_config_from_args(vec!["s3ls", target]).unwrap();
        assert_eq!(config.target.bucket, "test-bucket", "target: {target}");
        assert_eq!(
            config.target.prefix.as_deref(),
            expected_prefix,
            "target: {target}"
        );
    }
}

#[test]
fn build_config_no_target_creates_empty_bucket() {
    let config = build_config_from_args(vec!["s3ls"]).unwrap();
    assert!(config.target.bucket.is_empty());
    assert!(config.target.prefix.is_none());
}

#[test]
fn config_tracing_config_none_when_silent() {
    let config = build_config_from_args(vec!["s3ls", "s3://bucket/", "-qq"]).unwrap();
    assert!(config.tracing_config.is_none());
}

#[test]
fn config_tracing_config_info_with_verbose() {
    let config = build_config_from_args(vec!["s3ls", "s3://bucket/", "-v"]).unwrap();
    assert!(config.tracing_config.is_some());
    assert_eq!(
        config.tracing_config.unwrap().tracing_level,
        clap_verbosity_flag::log::Level::Info
    );
}

#[test]
fn config_max_depth_wired_through() {
    let config = build_config_from_args(vec![
        "s3ls",
        "s3://bucket/prefix/",
        "--recursive",
        "--max-depth",
        "5",
    ])
    .unwrap();
    assert_eq!(config.max_depth, Some(5));
    assert!(config.recursive);
}

#[test]
fn config_max_depth_none_by_default() {
    let config = build_config_from_args(vec!["s3ls", "s3://bucket/", "--recursive"]).unwrap();
    assert!(config.max_depth.is_none());
}

// ===========================================================================
// show_owner / show_restore_status independence from --json
// ===========================================================================

#[test]
fn json_alone_does_not_enable_show_owner() {
    let config = build_config_from_args(vec!["s3ls", "s3://bucket/", "--json"]).unwrap();
    assert!(config.display_config.json);
    assert!(!config.display_config.show_owner);
}

#[test]
fn json_alone_does_not_enable_show_restore_status() {
    let config = build_config_from_args(vec!["s3ls", "s3://bucket/", "--json"]).unwrap();
    assert!(config.display_config.json);
    assert!(!config.display_config.show_restore_status);
}

#[test]
fn show_owner_with_json() {
    let config =
        build_config_from_args(vec!["s3ls", "s3://bucket/", "--json", "--show-owner"]).unwrap();
    assert!(config.display_config.json);
    assert!(config.display_config.show_owner);
}

#[test]
fn show_restore_status_with_json() {
    let config = build_config_from_args(vec![
        "s3ls",
        "s3://bucket/",
        "--json",
        "--show-restore-status",
    ])
    .unwrap();
    assert!(config.display_config.json);
    assert!(config.display_config.show_restore_status);
}

#[test]
fn show_bucket_arn_with_json() {
    // --show-bucket-arn and --json are both meaningful in bucket
    // listing mode and should coexist.
    let config = build_config_from_args(vec!["s3ls", "--json", "--show-bucket-arn"]).unwrap();
    assert!(config.display_config.json);
    assert!(config.display_config.show_bucket_arn);
}

#[test]
fn show_owner_without_json() {
    let config = build_config_from_args(vec!["s3ls", "s3://bucket/", "--show-owner"]).unwrap();
    assert!(!config.display_config.json);
    assert!(config.display_config.show_owner);
}

#[test]
fn show_restore_status_without_json() {
    let config =
        build_config_from_args(vec!["s3ls", "s3://bucket/", "--show-restore-status"]).unwrap();
    assert!(!config.display_config.json);
    assert!(config.display_config.show_restore_status);
}

// ===========================================================================
// Client construction with access tokens
// ===========================================================================

#[test]
fn config_client_constructed_with_access_keys() {
    let config = build_config_from_args(args(&[
        "s3://bucket",
        "--target-access-key",
        "AKIAIOSFODNN7EXAMPLE",
        "--target-secret-access-key",
        "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
        "--target-session-token",
        "FwoGZXIvYXdzEBYaDExampleSessionToken",
    ]))
    .unwrap();

    let client_config = config
        .target_client_config
        .as_ref()
        .expect("target_client_config should be present when access keys are provided");

    match &client_config.credential {
        crate::types::S3Credentials::Credentials { access_keys } => {
            assert_eq!(access_keys.access_key, "AKIAIOSFODNN7EXAMPLE");
            assert_eq!(
                access_keys.secret_access_key,
                "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"
            );
            assert_eq!(
                access_keys.session_token.as_deref(),
                Some("FwoGZXIvYXdzEBYaDExampleSessionToken")
            );
        }
        other => panic!("expected S3Credentials::Credentials, got {:?}", other),
    }
}

// ===========================================================================
// --max-depth rejected in bucket listing mode
// ===========================================================================

#[test]
fn bucket_listing_rejects_max_depth_with_message() {
    // --max-depth requires --recursive (clap constraint), so we must
    // pass both. The Config::try_from validation rejects --recursive
    // in bucket listing mode (no target) first, then --max-depth.
    let result = build_config_from_args(args(&["--recursive", "--max-depth", "3"]));
    assert!(result.is_err());
    let err = result.unwrap_err();
    assert!(
        err.contains("not valid for bucket listing"),
        "expected 'not valid for bucket listing' error, got: {err}"
    );
}

// ===========================================================================
// --list-express-one-zone-buckets
// ===========================================================================

#[test]
fn list_express_one_zone_buckets_accepted_in_bucket_listing() {
    let config = build_config_from_args(args(&["--list-express-one-zone-buckets"])).unwrap();
    assert!(config.list_express_one_zone_buckets);
}

#[test]
fn list_express_one_zone_buckets_default_is_false() {
    let config = build_config_from_args(args(&[])).unwrap();
    assert!(!config.list_express_one_zone_buckets);
}

#[test]
fn list_express_one_zone_buckets_with_show_bucket_arn() {
    let config = build_config_from_args(args(&[
        "--list-express-one-zone-buckets",
        "--show-bucket-arn",
    ]))
    .unwrap();
    assert!(config.list_express_one_zone_buckets);
    assert!(config.display_config.show_bucket_arn);
}

#[test]
fn list_express_one_zone_buckets_with_bucket_name_prefix() {
    let config = build_config_from_args(args(&[
        "--list-express-one-zone-buckets",
        "--bucket-name-prefix",
        "my-express-",
    ]))
    .unwrap();
    assert!(config.list_express_one_zone_buckets);
    assert_eq!(config.bucket_name_prefix.as_deref(), Some("my-express-"));
}

#[test]
fn list_express_one_zone_buckets_with_json() {
    let config =
        build_config_from_args(args(&["--list-express-one-zone-buckets", "--json"])).unwrap();
    assert!(config.list_express_one_zone_buckets);
    assert!(config.display_config.json);
}

#[test]
fn list_express_one_zone_buckets_with_sort_date() {
    let config =
        build_config_from_args(args(&["--list-express-one-zone-buckets", "--sort", "date"]))
            .unwrap();
    assert!(config.list_express_one_zone_buckets);
    assert_eq!(config.sort, vec![SortField::Date]);
}

// ===========================================================================
// Custom config and credentials file paths
// ===========================================================================

#[test]
fn config_custom_aws_config_file() {
    let config = build_config_from_args(args(&[
        "s3://bucket",
        "--aws-config-file",
        "/custom/path/config",
    ]))
    .unwrap();

    let client_config = config.target_client_config.as_ref().unwrap();
    assert_eq!(
        client_config
            .client_config_location
            .aws_config_file
            .as_ref()
            .map(|p| p.to_str().unwrap()),
        Some("/custom/path/config"),
    );
}

#[test]
fn config_custom_aws_credentials_file() {
    let config = build_config_from_args(args(&[
        "s3://bucket",
        "--aws-shared-credentials-file",
        "/custom/path/credentials",
    ]))
    .unwrap();

    let client_config = config.target_client_config.as_ref().unwrap();
    assert_eq!(
        client_config
            .client_config_location
            .aws_shared_credentials_file
            .as_ref()
            .map(|p| p.to_str().unwrap()),
        Some("/custom/path/credentials"),
    );
}

#[test]
fn config_both_custom_files() {
    let config = build_config_from_args(args(&[
        "s3://bucket",
        "--aws-config-file",
        "/etc/aws/config",
        "--aws-shared-credentials-file",
        "/etc/aws/credentials",
    ]))
    .unwrap();

    let client_config = config.target_client_config.as_ref().unwrap();
    assert_eq!(
        client_config
            .client_config_location
            .aws_config_file
            .as_ref()
            .map(|p| p.to_str().unwrap()),
        Some("/etc/aws/config"),
    );
    assert_eq!(
        client_config
            .client_config_location
            .aws_shared_credentials_file
            .as_ref()
            .map(|p| p.to_str().unwrap()),
        Some("/etc/aws/credentials"),
    );
}

#[test]
fn config_custom_files_default_is_none() {
    let config = build_config_from_args(args(&["s3://bucket"])).unwrap();

    let client_config = config.target_client_config.as_ref().unwrap();
    assert!(
        client_config
            .client_config_location
            .aws_config_file
            .is_none(),
    );
    assert!(
        client_config
            .client_config_location
            .aws_shared_credentials_file
            .is_none(),
    );
}

#[test]
fn config_custom_files_with_profile() {
    let config = build_config_from_args(args(&[
        "s3://bucket",
        "--target-profile",
        "production",
        "--aws-config-file",
        "/custom/config",
        "--aws-shared-credentials-file",
        "/custom/credentials",
    ]))
    .unwrap();

    let client_config = config.target_client_config.as_ref().unwrap();
    // Both file paths should be set alongside the profile.
    assert_eq!(
        client_config
            .client_config_location
            .aws_config_file
            .as_ref()
            .map(|p| p.to_str().unwrap()),
        Some("/custom/config"),
    );
    assert_eq!(
        client_config
            .client_config_location
            .aws_shared_credentials_file
            .as_ref()
            .map(|p| p.to_str().unwrap()),
        Some("/custom/credentials"),
    );
    // Profile should also be set.
    match &client_config.credential {
        crate::types::S3Credentials::Profile(p) => assert_eq!(p, "production"),
        other => panic!("expected Profile credential, got {other:?}"),
    }
}

// ===========================================================================
// Direct CLIArgs construction (bypasses clap constraints)
// ===========================================================================

/// Build a baseline `CLIArgs` via clap, then apply overrides.
/// This lets us test `Config::try_from` validation paths that clap's
/// `requires` constraints would normally prevent us from reaching.
fn base_cli_args() -> CLIArgs {
    parse_from_args(args(&[])).expect("bare 's3ls' should parse")
}

#[test]
fn bucket_listing_rejects_max_depth_directly() {
    // clap enforces `--max-depth requires --recursive`, so we can never
    // reach the max_depth validation in Config::try_from via normal
    // argument parsing. Construct CLIArgs directly with max_depth set
    // but recursive=false to exercise that branch.
    let mut cli = base_cli_args();
    cli.max_depth = Some(3);
    let err = Config::try_from(cli).unwrap_err();
    assert_eq!(err, "--max-depth is not valid for bucket listing");
}

// ===========================================================================
// --tsv
// ===========================================================================

#[test]
fn tsv_default_false() {
    let cli = parse_from_args(args(&["s3://bucket"])).unwrap();
    assert!(!cli.tsv);
}

#[test]
fn tsv_long_flag() {
    let cli = parse_from_args(args(&["s3://bucket", "--tsv"])).unwrap();
    assert!(cli.tsv);
}

#[test]
fn tsv_conflicts_with_json() {
    let result = parse_from_args(args(&["s3://bucket", "--tsv", "--json"]));
    assert!(result.is_err());
}

#[test]
fn tsv_composes_with_no_sort() {
    let cli = parse_from_args(args(&["s3://bucket", "--recursive", "--tsv", "--no-sort"])).unwrap();
    assert!(cli.tsv);
    assert!(cli.no_sort);
}

#[test]
fn tsv_composes_with_human_readable() {
    let cli = parse_from_args(args(&["s3://bucket", "--tsv", "--human-readable"])).unwrap();
    assert!(cli.tsv);
    assert!(cli.human);
}

#[test]
fn aligned_flag_removed() {
    // The legacy `--aligned` flag has been removed; aligned columns are
    // now the default and must not be re-introduced as a CLI flag.
    let result = parse_from_args(args(&["s3://bucket", "--aligned"]));
    assert!(result.is_err());
}

// ===========================================================================
// --target-no-sign-request
// ===========================================================================

#[test]
fn target_no_sign_request_default_false() {
    let cli = parse_from_args(args(&["s3://bucket"])).unwrap();
    assert!(!cli.target_no_sign_request);
}

#[test]
fn target_no_sign_request_long_flag() {
    let cli = parse_from_args(args(&["s3://bucket", "--target-no-sign-request"])).unwrap();
    assert!(cli.target_no_sign_request);
}

#[test]
fn target_no_sign_request_conflicts_with_target_profile() {
    let result = parse_from_args(args(&[
        "s3://bucket",
        "--target-no-sign-request",
        "--target-profile",
        "myprofile",
    ]));
    assert!(result.is_err());
}

#[test]
fn target_no_sign_request_conflicts_with_target_access_key() {
    let result = parse_from_args(args(&[
        "s3://bucket",
        "--target-no-sign-request",
        "--target-access-key",
        "AKIAIOSFODNN7EXAMPLE",
        "--target-secret-access-key",
        "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
    ]));
    assert!(result.is_err());
}

#[test]
fn target_no_sign_request_produces_nosign_credential() {
    use crate::types::S3Credentials;
    let config: crate::config::Config =
        build_config_from_args(args(&["s3://bucket", "--target-no-sign-request"])).unwrap();
    let client_config = config
        .target_client_config
        .expect("client config should be built");
    assert!(matches!(client_config.credential, S3Credentials::NoSign));
}

#[test]
fn target_no_sign_request_composes_with_target_endpoint_url() {
    let cli = parse_from_args(args(&[
        "s3://bucket",
        "--target-no-sign-request",
        "--target-endpoint-url",
        "https://s3.example.com",
    ]))
    .unwrap();
    assert!(cli.target_no_sign_request);
    assert_eq!(
        cli.target_endpoint_url.as_deref(),
        Some("https://s3.example.com")
    );
}

// ===========================================================================
// -1 (one_line)
// ===========================================================================

#[test]
fn one_line_default_false() {
    let cli = parse_from_args(args(&["s3://bucket"])).unwrap();
    assert!(!cli.one_line);
}

#[test]
fn one_line_short_flag() {
    let cli = parse_from_args(args(&["s3://bucket", "-1"])).unwrap();
    assert!(cli.one_line);
}

#[test]
fn one_line_long_flag() {
    let cli = parse_from_args(args(&["s3://bucket", "--one"])).unwrap();
    assert!(cli.one_line);
}

#[test]
fn one_line_conflicts_with_json() {
    let result = parse_from_args(args(&["s3://bucket", "-1", "--json"]));
    assert!(result.is_err());
}

#[test]
fn one_line_composes_with_show_objects_only() {
    let cli = parse_from_args(args(&["s3://bucket", "-1", "--show-objects-only"])).unwrap();
    assert!(cli.one_line);
    assert!(cli.show_objects_only);
}

#[test]
fn one_line_composes_with_show_flags_even_though_they_are_ignored() {
    // clap doesn't reject the combination; the formatter silently
    // ignores --show-* flags when -1 is set. This test just
    // confirms the flags parse together without error.
    let cli = parse_from_args(args(&[
        "s3://bucket",
        "-1",
        "--show-etag",
        "--show-storage-class",
        "--human-readable",
    ]))
    .unwrap();
    assert!(cli.one_line);
    assert!(cli.show_etag);
    assert!(cli.show_storage_class);
    assert!(cli.human);
}

// ===========================================================================
// Security: credential env values must not leak into --help output
// ===========================================================================

use rusty_fork::rusty_fork_test;

rusty_fork_test! {
    #[test]
    fn help_hides_credential_env_values_but_shows_names() {
        use clap::CommandFactory;

        // SAFETY: rusty_fork runs this test body in its own process, so
        // mutating the environment cannot race other tests.
        unsafe {
            std::env::set_var("TARGET_ACCESS_KEY", "AKIA_should_not_appear");
            std::env::set_var("TARGET_SECRET_ACCESS_KEY", "SECRET_should_not_appear");
            std::env::set_var("TARGET_SESSION_TOKEN", "TOKEN_should_not_appear");
            std::env::set_var("TARGET_REGION", "us-west-2");
        }

        let help = CLIArgs::command().render_long_help().to_string();

        // Control: clap does render env values into help, so the non-secret
        // TARGET_REGION value appears. This proves the assertions below would
        // catch a leak (i.e. env values really are read at render time).
        assert!(
            help.contains("us-west-2"),
            "expected the non-secret TARGET_REGION value in help output"
        );

        // Credential env var names must still be shown, but never their values.
        for (name, value) in [
            ("TARGET_ACCESS_KEY", "AKIA_should_not_appear"),
            ("TARGET_SECRET_ACCESS_KEY", "SECRET_should_not_appear"),
            ("TARGET_SESSION_TOKEN", "TOKEN_should_not_appear"),
        ] {
            assert!(
                help.contains(name),
                "env var name {name} should still appear in help"
            );
            assert!(
                !help.contains(value),
                "credential value for {name} leaked into --help output"
            );
        }
    }

    #[test]
    fn positional_target_ignores_target_env_var() {
        // SAFETY: rusty_fork runs this test body in its own process, so
        // mutating the environment cannot race other tests.
        unsafe {
            std::env::set_var("TARGET", "s3://from-env");
        }

        // Without a positional argument, the generic TARGET env var must not
        // fill in the target; bucket listing mode (empty target) is expected.
        let cli = parse_from_args(args(&[])).unwrap();
        assert_eq!(cli.target, "");

        // A positional argument on the command line still wins as usual.
        let cli = parse_from_args(args(&["s3://from-cli"])).unwrap();
        assert_eq!(cli.target, "s3://from-cli");
    }
}

// Only the options for connecting to the storage, performance, logging, retries and timeouts are
// read from the environment. The others decide what is listed and how it is displayed, so a variable
// set for an unrelated purpose must not silently change them.
#[test]
fn only_options_of_allowed_categories_are_read_from_env() {
    use clap::CommandFactory;

    const ENV_CATEGORIES: [&str; 5] = [
        "AWS Configuration",
        "Performance",
        "Tracing/Logging",
        "Retry Options",
        "Timeout Options",
    ];
    // AWS_CONFIG_FILE and AWS_SHARED_CREDENTIALS_FILE are read by the SDK itself, which expands `~`
    // and ignores a missing file.
    const NO_ENV_OPTIONS: [&str; 2] = ["aws_config_file", "aws_shared_credentials_file"];

    for arg in CLIArgs::command().get_arguments() {
        let name = arg.get_id().as_str();
        // The verbosity flags (-v, -q) come from clap-verbosity-flag and have no variable.
        let expected = arg
            .get_help_heading()
            .is_some_and(|heading| ENV_CATEGORIES.contains(&heading))
            && !NO_ENV_OPTIONS.contains(&name);
        assert_eq!(
            arg.get_env().is_some(),
            expected,
            "unexpected environment variable support of option {name}"
        );
    }
}
