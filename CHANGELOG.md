# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [1.6.0] - 2026-12-25

### Fixed

- Fixed `--aws-config-file` / `--aws-shared-credentials-file` being ignored without `--target-profile`. The endpoint
  URL, the region and the credentials were silently read from the default files (`~/.aws/config`,
  `~/.aws/credentials`) instead, so s3ls could list a different storage than intended. The custom files are now read
  with any credential, as `AWS_CONFIG_FILE` / `AWS_SHARED_CREDENTIALS_FILE` are: without a profile, the profile in
  `AWS_PROFILE` (otherwise `default`) is used. If you pass these options without a profile, check the `default`
  profile of the custom files before updating.

### Changed

- [Breaking change] Only the options in the following sections of `--help` are now read from environment variables:
  AWS Configuration, Performance, Tracing/Logging, Retry Options and Timeout Options (except `--aws-config-file` /
  `--aws-shared-credentials-file`). A variable set for an unrelated purpose could silently change what s3ls lists or
  how it is displayed. Set the other options on the command line instead.
  - s3ls now exits with an error (exit code `2`) if a variable that is no longer read is set, whatever its value is,
    even if the option is also specified on the command line. Ignoring it could silently change the listing (e.g.
    without `FILTER_EXCLUDE_REGEX` or `STORAGE_CLASS`). The error lists the variables to unset and the corresponding
    options. `--auto-complete-shell` skips this check.
  - This includes the variables that have not been read since v1.5.0, which v1.5.0 ignored: `RECURSIVE`, `MAX_DEPTH`,
    `SORT`, `REVERSE`, `HEADER`, `JSON` and `TSV`. Their names are generic, so unset them for s3ls
    (e.g. `env -u JSON s3ls ...`) if another tool needs them.
  - The options in the following sections are no longer read from environment variables: General, Bucket Listing,
    Filtering, Sort, Display and Advanced.
  - `RUST_LOG` and the environment variables of the AWS SDK (e.g. `AWS_PROFILE`) are not affected.
  - `AWS_CONFIG_FILE` / `AWS_SHARED_CREDENTIALS_FILE` are no longer read into `--aws-config-file` /
    `--aws-shared-credentials-file`. The AWS SDK still reads them, as the AWS CLI does: `~` is expanded, and a missing
    file is ignored. Before, with `--target-profile`, s3ls read the path as is and failed if the file did not exist.
- aws-sdk-s3 `v1.166.0` (unchanged)
- Updated other dependencies

## [1.5.0] - 2026-12-21

### Added

- Support access points specified by ARN. Previously, an ARN target was split at the first `/`, so the access point
  name was handled as part of the prefix and the listing failed.
  - Access points for general purpose buckets, including Multi-Region Access Points
    (e.g. `s3://arn:aws:s3:ap-northeast-1:000000000000:accesspoint/my-access-point/prefix`).
  - Access points for directory buckets (Amazon S3 Express One Zone)
    (e.g. `s3://arn:aws:s3express:ap-northeast-1:000000000000:accesspoint/my-access-point--apne1-az4--xa-s3/prefix`).
    The region of the ARN is used when `--target-region` is not specified; a `--target-region` that does not match
    the region of the ARN is rejected.
  - S3 Object Lambda access point ARNs and S3 on Outposts access point ARNs are passed to the AWS SDK as they are.
  - The resource of an ARN can be delimited by `/` or `:` (e.g. `accesspoint/my-access-point` or
    `accesspoint:my-access-point`).
  - Any other ARN (e.g. `s3://arn:aws:s3:::my-bucket`) is now rejected as an invalid target.
- A target whose name ends with `--xa-s3` (an access point for directory buckets) is now handled as S3 Express One
  Zone, in the same way as a directory bucket name ending with `--x-s3`: parallel listing is disabled by default
  (`--allow-parallel-listings-in-express-one-zone` enables it). Previously, such an access point was listed in
  parallel as a general purpose bucket.
- Path-style addressing is now also enabled by `s3.addressing_style = path` in the AWS config file, as the AWS CLI
  does, so `--target-force-path-style` is no longer needed with such a profile. The setting is read from the profile
  specified by `--target-profile`, otherwise from the profile the AWS SDK uses (`AWS_PROFILE` or `default`). It is
  ignored with `--target-accelerate` and for a bucket given as an ARN, where path-style addressing cannot be used.

### Fixed

- Fixed `--target-profile` being used only for the credentials and the region. The other settings of the profile,
  such as `endpoint_url` in the `[services ...]` section the profile refers to, were read from the default profile,
  so a profile for an S3-compatible storage did not work without `--target-endpoint-url`. The other SDK settings of
  the specified profile (e.g. `use_fips_endpoint`, `use_dualstack_endpoint`) now take effect as well.
- Fixed the default location of the other file not being read when only one of `--aws-config-file` and
  `--aws-shared-credentials-file` is specified with `--target-profile`. For example, with only
  `--aws-shared-credentials-file`, the settings of the profile in `~/.aws/config` were ignored.
- Bucket listing no longer sends `MaxBuckets` when the custom endpoint comes from `AWS_ENDPOINT_URL` /
  `AWS_ENDPOINT_URL_S3` or `endpoint_url` in the profile, in the same way as with `--target-endpoint-url`. Some
  S3-compatible storage does not support this parameter.
- Bucket listing now sends `MaxBuckets` when the custom endpoint is served by Amazon S3 (e.g. a VPC interface
  endpoint `https://vpce-....s3.us-east-1.vpce.amazonaws.com` or a FIPS endpoint), whether it comes from
  `--target-endpoint-url`, `AWS_ENDPOINT_URL` / `AWS_ENDPOINT_URL_S3` or the profile. Previously, the bucket region and
  ARN were missing from the output with such an endpoint, and the listing failed for an account with a general
  purpose bucket quota above 10,000, for which Amazon S3 rejects unpaginated `ListBuckets` requests.

### Security

- Updated `serde_json` to `v1.0.157` to address
  [RUSTSEC-2026-0649](https://rustsec.org/advisories/RUSTSEC-2026-0649). Deserializing a `RawValue` from a
  `serde_json::Map` skipped JSON validation. s3ls does not use `RawValue`.
- Updated `ecdsa` to `v0.17.1` to address
  [RUSTSEC-2026-0675](https://rustsec.org/advisories/RUSTSEC-2026-0675) (since withdrawn); `ecdsa` 0.17.0 was yanked.
  The defect affected only P-521 signatures over prehashes of 66 bytes or more. s3ls uses `ecdsa` only through the
  AWS request signer for SigV4a, which uses P-256 and was not affected.

### Changed

- [Breaking change] `--recursive`, `--max-depth`, `--sort`, `--reverse`, `--header`, `--json`, and `--tsv` no longer
  read their values from the `RECURSIVE`, `MAX_DEPTH`, `SORT`, `REVERSE`, `HEADER`, `JSON`, and `TSV` environment
  variables. These generic variable names could be set by a shell, a CI system, or another tool for an unrelated
  purpose and unintentionally change what s3ls does (for example, `JSON=true` switched the output to NDJSON). These
  options are now set only on the command line. All other options are still read from their environment variables.
- aws-sdk-s3 `v1.163.0 -> v1.166.0`
- Updated other dependencies

## [1.4.3] - 2026-12-06

### Fixed

- Ctrl+C now interrupts an S3 list request that is already in flight. Previously, cancellation was only checked
  between pages, so a stalled connection could not be interrupted by Ctrl+C, and a request in retry backoff delayed
  shutdown until all attempts finished.

### Changed

- aws-sdk-s3 `v1.161.0 -> v1.163.0`
- Updated other dependencies

## [1.4.2] - 2026-11-28

Dependency-update release. No code changes; behavior is identical to 1.4.1.

### Changed

- Updated dependencies (aws-sdk-s3 stays at `v1.161.0`)

## [1.4.1]

### Fixed

- `?` or `#` directly after the bucket name of the target (e.g. `s3://bucket?x`) is now rejected with an argument
  error. Previously, it was treated as part of the bucket name, so the listing failed later with an error that did
  not name the cause. To list a prefix that starts with `?` or `#`, put it after the `/` (e.g. `s3://bucket/?x`).

### Changed

- MSRV `1.99.0 -> 1.100.0`
- Documented that size suffixes are case-sensitive in the help text of `--filter-smaller-size` and
  `--filter-larger-size`, and in the `Filter by size` section of `README.md`. A suffix ending in a lowercase `b` means
  bits, not bytes (e.g. `8mb` is 1MB). The behavior is unchanged.
- Added tests to pin that the prefix of the target (`s3://bucket/prefix`) is used exactly as given: `?` and `#` are
  part of the prefix, percent escapes are not decoded, and `.` / `..` segments are not collapsed. The behavior of
  the prefix is unchanged.

## [1.4.0] - 2026-11-22

Update for the end of life (EOL) of the `chrono` crate.

### Security

- Replaced the unmaintained `chrono` crate with `time`
  ([RUSTSEC-2026-0543](https://rustsec.org/advisories/RUSTSEC-2026-0543)).
- Updated `libz-sys` to `v1.1.33` to address
  [RUSTSEC-2026-0544](https://rustsec.org/advisories/RUSTSEC-2026-0544).
- Shortened the minimum publish age for dependency resolution (`.cargo/min-publish-age.toml`) from 7 days to 3 days
  so that security fixes in dependencies can be adopted sooner.

### Changed

- [Breaking change] `--filter-mtime-before` and `--filter-mtime-after` (and their environment variables) now accept
  only strict RFC 3339 timestamps. Inputs that were previously accepted, such as an offset without a colon
  (`2023-02-19T12:00:00+0900`), a ` UTC` suffix (`2023-02-19T12:00:00 UTC`) or leading whitespace, are now rejected
  with an argument error. A leap second (`:60`) is accepted only if it falls at 23:59:60 UTC on the last day of a month
  (after applying the input's offset), and is treated as `23:59:59.999999999` UTC; elsewhere it is rejected. For
  example, `2017-01-01T08:59:60+09:00` is accepted, but `2016-12-31T23:59:60+09:00` is not. Standard RFC 3339
  timestamps such as `2023-02-19T12:00:00Z` and `2023-02-19T12:00:00+09:00` work as before.
- [Breaking change] Library API: timestamp fields are now `time::OffsetDateTime` instead of
  `chrono::DateTime<chrono::Utc>`. This affects `S3Object::last_modified`, `ListEntry::DeleteMarker::last_modified`,
  `ListEntry::last_modified()`, `FilterConfig::mtime_before` / `FilterConfig::mtime_after`,
  `CLIArgs::filter_mtime_before` / `CLIArgs::filter_mtime_after`, and `MtimeBeforeFilter::new` /
  `MtimeAfterFilter::new`.
- Supported timestamps are now limited to years -9999 to 9999. An object, version or delete marker whose
  `LastModified` falls outside this range is skipped with a warning, and a bucket whose `CreationDate` falls outside it
  is listed without a creation date, also with a warning.
- Listing output is unchanged, including `--show-local-time`, which still shows each timestamp in local time with the
  offset (including daylight saving time) in effect at that moment.
- aws-sdk-s3 `v1.157.0 -> v1.161.0`
- MSRV `1.94.1 -> 1.99.0`
- Updated other dependencies

## [1.3.6] - 2026-11-15

Dependency and security update release. No changes to s3ls's own code.

### Security

- Updated `rustls-webpki` to a patched version for RUSTSEC-2026-0382. Certificate verification for S3 TLS connections could accept certificate chains containing distrusted emSign intermediate certificates, whose private keys are now publicly known. Patched versions reject chains containing those intermediates.
- Updated `crypto-bigint` to a patched version for RUSTSEC-2026-0387, and `ctutils` for RUSTSEC-2026-0385. Several operations intended to run in constant time could branch on secret values depending on the compiler and target CPU, which can leak information through timing side channels. `crypto-bigint` is used by the AWS request signer for SigV4a signing-key derivation.
- Updated `libz-sys` to a patched version for RUSTSEC-2026-0418. When building s3ls from source (for example with `cargo install`) on a Unix host, the `libz-sys` build script, pulled in by the build-time version information, printed the full build environment, including any secrets in it, to build-script output saved under `target/`. Prebuilt release binaries are unaffected at runtime.
- Updated `tokio` to a version that addresses RUSTSEC-2026-0386, an I/O-safety soundness issue in the `AsyncFd` constructors. s3ls does not use `AsyncFd`.
- Updated `aws-smithy-runtime` so the dependency graph no longer includes `pin-utils`, which is unmaintained (RUSTSEC-2026-0441).

### Changed

- aws-sdk-s3 `v1.152.0 -> v1.157.0`
- Updated other dependencies

## [1.3.5] - 2026-10-17

Monthly update.

### Security

- Updated `rustls` to a patched version for RUSTSEC-2026-0349. The TLS client used for S3 requests remembered which key exchange group a server selected before that server had been authenticated, and used it to choose the key share sent on later connections to the same endpoint. A network attacker who answered one connection attempt could make subsequent connections to that endpoint offer only classical X25519 instead of the post-quantum hybrid X25519MLKEM768, so a server that accepted the share completed the handshake without post-quantum protection. There was no key compromise or authentication bypass; the impact was loss of post-quantum confidentiality for the affected connections.

### Changed

- aws-sdk-s3 `v1.146.1 -> v1.152.0`
- Updated other dependencies

## [1.3.4] - 2026-09-22

Documentation-only release. No code changes; behavior is identical to 1.3.3.

### Changed

- S3-compatible storage (MinIO, Cloudflare R2, Backblaze B2, Wasabi, Ceph RGW, DigitalOcean Spaces, IBM COS, and similar) is now documented as supported on a **best-effort basis** rather than as unsupported. Amazon S3 remains the primary target and the only platform the test suite runs against, so behavior against other services can differ between them and change between releases. The README now also names the areas most likely to be unavailable or to behave differently against non-AWS endpoints — S3 Express One Zone directory buckets (`--list-express-one-zone-buckets`), `--show-bucket-arn`, `--show-restore-status`, the checksum columns (`--show-checksum-algorithm`, `--show-checksum-type`), `--target-accelerate`, and `--target-request-payer` — while core object, version, and bucket listing with its filtering, sorting, and output formats is the most likely to work as documented.
- Bug reports about S3-compatible storage are now welcome and looked at on a best-effort basis, instead of being closed without investigation. They remain lower priority than Amazon S3 issues, fixes are not guaranteed, and problems originating in the storage service itself belong with that service's operator.
- Relaxed the Scope and Non-Goals wording: the listed items are described as outside s3ls's scope rather than as permanently rejected, and the blanket statement that issues and pull requests requesting them will be closed has been removed.
- Replaced the "minimal maintenance" note with an explicit dependency update policy: the AWS SDK for Rust and other dependencies are updated on a roughly monthly cadence and sooner when a security advisory requires it, new S3 list-API features and client settings from those updates are adopted when they matter for correctness, safety, or the existing feature set, and critical bug fixes are applied on a best-effort basis.

## [1.3.3] - 2026-09-19

Monthly update.

### Security

- Updated `rustls` to a patched version for RUSTSEC-2026-0285. The TLS 1.3 stack used for S3 requests accepted handshake messages sent at the wrong encryption level when they followed a key-changing message in the same record, contrary to RFC 8446 section 5.1. The handshake transcript is still authenticated, so a network attacker cannot alter or complete a handshake; the practical effect was that a peer could send handshake messages that should have been encrypted in plaintext without the connection being rejected.

### Changed

- aws-sdk-s3 `v1.143.0 -> v1.146.1`
- Updated other dependencies

## [1.3.2] - 2026-08-21

Monthly update.

### Security

- Updated `h2` to a patched version for RUSTSEC-2026-0258. The HTTP/2 stack used for S3 requests accepted and queued empty DATA frames without limit, which could grow memory usage without bound or panic on overflow if streams were not drained.

### Changed

- aws-sdk-s3 `v1.140.0 -> v1.143.0`
- Updated other dependencies

## [1.3.1] - 2026-08-08

### Fixed

- Command line validation error messages (e.g. `error: --recursive is not valid for bucket listing`) now end with a newline. Previously the message was printed without a trailing newline, so the next shell prompt appeared on the same line.

## [1.3.0] - 2026-08-05

### Fixed

- [Breaking change] A listing interrupted by Ctrl+C (SIGINT) now exits with code 130 (128 + SIGINT, the conventional shell encoding for termination by signal) instead of 0. Previously an interrupted listing was indistinguishable from a successful one by its exit code; scripts that test the exit status should treat 130 as user interruption rather than success.

## [1.2.2] - 2026-08-03

### Fixed

- Generating a shell completion script into a closed pipe (e.g. `s3ls --auto-complete-shell bash | head -1` when the reader exits without consuming the script) no longer panics with `failed to write completion file: Broken pipe`. A closed pipe is now treated as the normal end of a pipeline and the command exits 0; any other write failure (e.g. disk full on a redirect) exits 1 with an error message. Object and bucket listing output already handled broken pipes and are unchanged.

## [1.2.1] - 2026-07-26

### Changed

- aws-sdk-s3 `v1.138.1 -> v1.140.0`
- Updated other dependencies

## [1.2.0] - 2026-07-25

### Changed

- [Breaking change] The positional target argument no longer reads its value from the `TARGET` environment variable. This generic variable name could unintentionally override the command line arguments.

## [1.1.0] - 2026-07-20

Monthly update.

### Fixed

- Parallel object listing now honors `--max-parallel-listings` for deep-prefix (leaf) listings. Previously the concurrency permit was released before the sequential scan of each leaf prefix, so buckets with many deep prefixes could issue an unbounded number of concurrent `ListObjectsV2` calls regardless of the configured limit.
- `--rate-limit-api` now enforces the exact requested rate. Previously the effective rate was rounded down to a multiple of 10 (e.g. `--rate-limit-api 19` throttled to 10 requests per second).

### Security

- `--help` no longer prints the *values* of the credential environment variables `TARGET_ACCESS_KEY`, `TARGET_SECRET_ACCESS_KEY`, and `TARGET_SESSION_TOKEN`, preventing credentials from leaking into help output when they are set in the environment. The variable names are still shown.
- Bumped `crossbeam-epoch` to `v0.9.20` to resolve RUSTSEC-2026-0204.

### Changed

- aws-sdk-s3 `v1.137.0 -> v1.138.1`
- MSRV `1.91.1 -> 1.94.1`
- Updated other dependencies

## [1.0.3] - 2026-06-27

Monthly update.

### Changed

- aws-sdk-s3 `v1.133.0 -> v1.137.0`
- Updated other dependencies

## [v1.0.2] - 2026-05-25

Monthly update.

### Changed

- aws-sdk-s3 `v1.131.0 -> v1.133.0`
- Updated other dependencies

## [v1.0.1] - 2026-05-06

### Fixed

- `ListBuckets` no longer sends the `MaxBuckets` parameter when a custom endpoint (`--target-endpoint-url`) is configured, improving compatibility with S3-compatible storage providers that do not support this parameter. Default AWS S3 behavior is unchanged.

## [v1.0.0] - 2026-04-27

### Changed

- First stable release. No code changes since v0.4.1; version bumped to 1.0.0 to signal API/CLI stability under [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [v0.4.1] - 2026-04-26

### Changed

- README: add a Non-Goals section explicitly listing out-of-scope items (object/bucket modification, per-object `HeadObject`/`GetObject`, APIs beyond `ListObjectsV2`/`ListObjectVersions`/`ListBuckets`, glob/wildcard expansion, cross-tool compatibility, plugin mechanism), and align the example tool list in Scope to match.

## [v0.4.0] - 2026-04-25

### Changed

- **BREAKING:** Whitespace-aligned columns are now the default object/bucket listing format. The previous default (tab-separated text) is now opt-in via `--tsv`. Scripts that parsed the default output with `cut`, `awk`, or `IFS=$'\t'` must add `--tsv`.

### Added

- `--tsv` — emit tab-separated text instead of the default whitespace-aligned columns. Composes with `--no-sort`, `--header`, `--summarize`, and every `--show-*` flag. Cannot be combined with `--json`.

### Removed

- `--aligned` — replaced by the new default. The flag is rejected with an error to fail fast on existing scripts; remove it (and add `--tsv` if tab-separated output is required).

## [v0.3.0] - 2026-04-19

### Added

- `--aligned` — display output with whitespace-padded columns that line up on screen, independent of `--human-readable` (which formats individual values). Composes with `--no-sort`, `--header`, `--summarize`, and every `--show-*` flag; conflicts with `--json`. Works on both object and bucket listings.
- `-1` / `--one` — print just the key (or bucket name) per line, `ls -1`-style. All `--show-*` columns are ignored. With `--show-objects-only`, common prefixes are suppressed. With `--header`, a single `KEY`/`BUCKET` label is emitted. Conflicts with `--json`.
- `--target-no-sign-request` — read public (anonymous) S3 buckets without loading credentials. Requests are sent unsigned. Conflicts with `--target-profile`, `--target-access-key`, `--target-secret-access-key`, and `--target-session-token`.

### Changed

- Updated dependencies to latest compatible versions.
- Internal refactor of the display layer and expanded test coverage.

### Fixed

- Bucket and object listing errors now include the underlying cause from the AWS SDK error source chain, replacing terse top-level messages such as `dispatch failure` (e.g. surfacing the missing-profile detail behind a `--target-profile` typo).

### Security

- Removed transitive dependency on the vulnerable `rustls 0.21` / `rustls-webpki 0.101.x` (RUSTSEC-2026-0098) by disabling the legacy `rustls` default feature on `aws-config` and `aws-sdk-s3`. TLS now goes through the modern `default-https-client` path (`rustls 0.23`).

## [v0.2.0] - 2026-04-13

### Added

- Automated dependency auditing and code analysis via GitHub Actions.

### Fixed

- Fix incorrect documentation about why parallel listing is disabled for Express One Zone directory buckets.

### Changed

- Internal code quality and test coverage improvements.

## [v0.1.0] - 2026-04-12

Initial release.
