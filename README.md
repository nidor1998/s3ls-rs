# s3ls

[![License](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](https://opensource.org/licenses/Apache-2.0)
[![codecov](https://codecov.io/gh/nidor1998/s3ls-rs/graph/badge.svg)](https://codecov.io/gh/nidor1998/s3ls-rs)

> **Note on issues:** This project continues to be maintained, and binaries will keep being released. However, to consolidate discussion across the [s3sync](https://github.com/nidor1998/s3sync) / [s3util-rs](https://github.com/nidor1998/s3util-rs) / [s3rm-rs](https://github.com/nidor1998/s3rm-rs) / [s3ls-rs](https://github.com/nidor1998/s3ls-rs) family, **please file new issues in the [s7cmd](https://github.com/nidor1998/s7cmd) repository** instead of here. [s7cmd](https://github.com/nidor1998/s7cmd) bundles these tools as subcommands built on the same underlying code, so its behavior matches the standalone binaries and it can be used in their place. **Before opening an issue, please read the Scope and Non-Goals sections in the READMEs of [s7cmd](https://github.com/nidor1998/s7cmd) and each project ([s3sync](https://github.com/nidor1998/s3sync) / [s3util-rs](https://github.com/nidor1998/s3util-rs) / [s3rm-rs](https://github.com/nidor1998/s3rm-rs) / [s3ls-rs](https://github.com/nidor1998/s3ls-rs))** — requests outside the documented scope will generally be declined. Existing issues in this repository will continue to be handled as usual.

## Fast Amazon S3 object listing tool

List S3 objects and buckets using parallel API calls. Built in Rust.

### Demo

This demo shows listing approximately 360,000 objects per second, listing 1,100,000 objects in 3 seconds.

![demo](media/demo.webp)

> *Benchmark: EC2 instance in the same region as the bucket. Results may vary depending on network conditions, bucket prefix distribution, and S3 endpoint proximity.*

## Table of contents

<details>
<summary>Click to expand to view table of contents</summary>

- [Overview](#overview)
    * [Why s3ls?](#why-s3ls)
    * [How it works](#how-it-works)
    * [Why it's fast](#why-its-fast)
    * [Why it's flexible](#why-its-flexible)
- [Features](#features)
    * [High performance](#high-performance)
    * [Powerful filtering](#powerful-filtering)
    * [S3 versioning](#s3-versioning)
    * [S3 Express One Zone support](#s3-express-one-zone-support)
    * [S3 Access Points support](#s3-access-points-support)
    * [Flexible sorting](#flexible-sorting)
    * [Readable by both machines and humans](#readable-by-both-machines-and-humans)
    * [Low memory usage](#low-memory-usage)
    * [Observability](#observability)
    * [Easy to use](#easy-to-use)
    * [Flexibility](#flexibility)
- [Requirements](#requirements)
- [Installation](#installation)
    * [Pre-built binaries](#pre-built-binaries)
    * [Build from source](#build-from-source)
- [Usage](#usage)
    * [Trailing slash matters](#trailing-slash-matters)
    * [List objects](#list-objects)
    * [List objects recursively](#list-objects-recursively)
    * [Filter by regex](#filter-by-regex)
    * [Filter by size](#filter-by-size)
    * [Filter by modified time](#filter-by-modified-time)
    * [Filter by storage class](#filter-by-storage-class)
    * [Combined filters](#combined-filters)
    * [Sort results](#sort-results)
    * [Display options](#display-options)
    * [TSV output](#tsv-output)
    * [One-per-line output](#one-per-line-output)
    * [JSON output](#json-output)
    * [Version listing](#version-listing)
    * [Depth-limited recursive listing](#depth-limited-recursive-listing)
    * [Bucket listing](#bucket-listing)
    * [Custom endpoint](#custom-endpoint)
    * [Specify credentials](#specify-credentials)
    * [Anonymous access](#anonymous-access)
    * [Specify region](#specify-region)
- [Detailed information](#detailed-information)
    * [Parallel listing architecture](#parallel-listing-architecture)
    * [API request calculation](#api-request-calculation)
    * [Filtering order](#filtering-order)
    * [Sorting detail](#sorting-detail)
    * [Streaming mode](#streaming-mode)
    * [Versioning support detail](#versioning-support-detail)
    * [JSON output detail](#json-output-detail)
    * [Control character escaping detail](#control-character-escaping-detail)
    * [Bucket listing detail](#bucket-listing-detail)
    * [S3 Permissions](#s3-permissions)
    * [CLI process exit codes](#cli-process-exit-codes)
- [Advanced options](#advanced-options)
    * [--max-parallel-listings](#--max-parallel-listings)
    * [--max-parallel-listing-max-depth](#--max-parallel-listing-max-depth)
    * [--no-sort](#--no-sort)
    * [--tsv](#--tsv)
    * [--max-keys](#--max-keys)
    * [--filter-include-regex/--filter-exclude-regex](#--filter-include-regex--filter-exclude-regex)
    * [-v](#-v)
    * [--aws-sdk-tracing](#--aws-sdk-tracing)
    * [--auto-complete-shell](#--auto-complete-shell)
    * [--help](#--help)
- [All command line options](#all-command-line-options)
- [CI/CD Integration](#cicd-integration)
- [Shell completions](#shell-completions)
- [About testing](#about-testing)
- [Security assumptions](#security-assumptions)
- [Fully AI-generated (human-verified) software](#fully-ai-generated-human-verified-software)
- [Scope](#scope)
- [Non-Goals](#non-goals)
- [Contributing](#contributing)
- [License](#license)

</details>

## Overview

### Why s3ls?

The standard `aws s3 ls` command makes sequential `ListObjectsV2` API calls — one page at a time. When you have hundreds of thousands or millions of objects, this becomes painfully slow.

s3ls takes a fundamentally different approach by discovering virtual directories and listing them concurrently.

### How it works

s3ls uses a three-stage streaming pipeline connected by bounded async channels:

```
[Lister + Filter Chain] → channel → [Aggregator] → channel → [DisplayWriter] → stdout
                   ↑                               ↓                          ↓
         parallel prefix discovery          sort (or stream)          format + output
```

1. **Lister + Filter Chain** — Sends concurrent S3 API calls using parallel prefix discovery. Uses the S3 delimiter feature to discover "virtual directories" (common prefixes) at the top levels of the hierarchy, then lists each prefix independently and concurrently, with up to 64 parallel operations by default. A semaphore prevents overwhelming S3 while maximizing throughput. Filters (regex, time range, size range, storage class) are applied inline as entries arrive — objects that don't match are discarded immediately without being forwarded to the aggregator.
2. **Aggregator** — In default mode, buffers all entries and sorts them. In streaming mode (`--no-sort`), passes each entry through immediately with no buffering. Computes statistics when summary output is requested.
3. **DisplayWriter** — Receives sorted (or streamed) entries and formats them as whitespace-aligned text (default), TSV (`--tsv`), one-per-line keys (`-1`), or NDJSON (`--json`), writing the result to stdout.

### Why it's fast

The speed comes from the parallel listing architecture, not from the choice of programming language (Rust). The bottleneck when listing S3 objects is network round-trip latency — each `ListObjectsV2` call takes milliseconds to return, and with 1,000 objects per page, listing 200,000 objects sequentially requires 200 round-trips waiting one after another. s3ls eliminates this wait by discovering virtual directories and listing each one concurrently.

Rust contributes low per-object overhead (no garbage collector pauses, small struct sizes, zero-cost abstractions for the async runtime), but this is a secondary factor. The primary speedup is architectural.

### Why it's flexible

The pipeline stages are decoupled through channels and trait abstractions. Filters are composed as a chain within the lister. Sorting and display are separated — the aggregator handles ordering while the display writer handles aligned-text, TSV, one-per-line, and NDJSON formatting through a common `EntryFormatter` trait. Adding a new filter, sort field, or output column does not require changes to the pipeline coordination — each concern is isolated.

## Features

### High performance

s3ls lists approximately 360,000 objects per second through parallel S3 API calls (1.1M objects in 3 seconds on an EC2 instance).

- Up to 64 concurrent listing operations by default (configurable up to 65,535)
- Parallel prefix discovery at configurable depth
- Parallel sorting for large result sets (threshold: 1,000,000 objects)
- Tested with buckets containing over 1 million objects

Parallel listing relies on the S3 delimiter feature to discover common prefixes (virtual directories) and list each one concurrently. If a bucket stores a large number of objects without any prefix hierarchy (e.g., all keys are flat like `file1.txt`, `file2.txt`, ... with no `/` separators), there are no sub-prefixes to split work across, and listing falls back to sequential pagination.

### Powerful filtering

Multiple filter types can be combined with AND logic:

- **Regex include/exclude** — Filter object keys using regular expressions (`--filter-include-regex`, `--filter-exclude-regex`)
- **Modified time range** — Filter by modification time using RFC 3339 format. `--filter-mtime-before` matches strictly before the given time; `--filter-mtime-after` matches at or after the given time
- **Size range** — Filter by object size with human-readable suffixes (KB, KiB, MB, MiB, GB, GiB, TB, TiB). `--filter-smaller-size` matches objects strictly smaller than the threshold; `--filter-larger-size` matches objects greater than or equal to the threshold. The last letter of the suffix is case-sensitive: an uppercase `B` means bytes, and a lowercase `b` means bits (see [Filter by size](#filter-by-size))
- **Storage class** — Filter by storage class (`--storage-class STANDARD,GLACIER,DEEP_ARCHIVE`)

### S3 versioning

s3ls supports listing all object versions including delete markers:

- `--all-versions` — List all versions including delete markers
- `--hide-delete-markers` — Filter out delete markers from version listing
- `--show-is-latest` — Display which version is current

### S3 Express One Zone support

s3ls supports S3 Express One Zone directory buckets:

- `--list-express-one-zone-buckets` — List only Express One Zone directory buckets
- `--allow-parallel-listings-in-express-one-zone` — Enable parallel listing in Express One Zone buckets

Parallel listing is disabled by default for Express One Zone directory buckets due to a `ListObjectsV2` behavior specific to directory buckets:

**CommonPrefixes pollution** — When querying with a delimiter during in-progress multipart uploads, the `CommonPrefixes` response includes prefixes associated with those uploads. This can produce spurious prefixes that don't correspond to actual object key hierarchies, making prefix-based parallelization unreliable.

s3ls detects Express One Zone by the name suffix — `--x-s3` (directory bucket) or `--xa-s3` ([access point for directory buckets](https://docs.aws.amazon.com/AmazonS3/latest/userguide/access-points-directory-buckets.html)) — and falls back to sequential listing as a conservative default. Pass `--allow-parallel-listings-in-express-one-zone` to opt in.

To enable parallel listing on Express One Zone buckets:

```bash
s3ls --recursive --allow-parallel-listings-in-express-one-zone s3://my-bucket--usw2-az1--x-s3/
```

An access point for directory buckets can be specified by its name or by its ARN. When it is specified by its ARN, s3ls uses the region of the ARN, so `--target-region` is not necessary (if it is specified, it must match the region of the ARN). When it is specified by its name, specify the region as usual.

s3ls sends only the access point name of the ARN to Amazon S3: the account ID of the ARN is checked for its format, but it is not verified against the owner of the access point. An ARN with a wrong account ID therefore lists the access point of that name instead of failing.

```bash
s3ls --recursive s3://my-access-point--usw2-az1--xa-s3/
s3ls --recursive s3://arn:aws:s3express:us-west-2:111111111111:accesspoint/my-access-point--usw2-az1--xa-s3/
```

### S3 Access Points support

An access point for general purpose buckets can be specified by its ARN or by its alias. A Multi-Region Access Point ARN is also accepted.

```bash
s3ls --recursive s3://arn:aws:s3:us-west-2:111111111111:accesspoint/my-access-point/logs/
s3ls --recursive s3://my-access-point-xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx-s3alias/logs/
```

Access points for directory buckets are also supported. See [S3 Express One Zone support](#s3-express-one-zone-support).

S3 Object Lambda access point ARNs and S3 on Outposts access point ARNs are passed to the AWS SDK as they are.

```bash
s3ls s3://arn:aws:s3-object-lambda:us-west-2:111111111111:accesspoint/my-object-lambda-access-point/
s3ls s3://arn:aws:s3-outposts:us-west-2:111111111111:outpost/op-01234567890123456/accesspoint/my-access-point/
```

The resource of an ARN can be delimited by `/` or `:` (e.g. `accesspoint/my-access-point` or `accesspoint:my-access-point`).

Other ARNs (e.g. a bucket ARN such as `s3://arn:aws:s3:::my-bucket`) are rejected as an invalid target.

### Flexible sorting

- Multi-column sort with up to 2 fields (`--sort key,size`)
- Sort by key, size, or date for objects; bucket, region, or date for buckets
- Reverse sort order (`--reverse`)
- Disable sorting entirely for streaming mode (`--no-sort`)

### Readable by both machines and humans

s3ls is designed from the ground up so that every byte of output is useful to a human reading a terminal and to a program parsing a pipe — in both of its output formats.

**Whitespace-aligned text** (default) — Each line is a single record. Each non-KEY column is padded to a fixed width and rows are separated by two spaces, so columns line up visually in a terminal and the output is easy for a human to scan. Control characters in S3 keys (`\x00`-`\x1f`, `\x7f`) are escaped as `\xNN` hex by default, so a maliciously-named object cannot inject newlines or ANSI sequences into terminal output or break downstream line-oriented parsing. Use `--raw-output` to disable escaping when trusting bucket contents. Add `--header` for a labeled header row that makes wide output self-documenting without interfering with `tail -n +2` workflows.

For pipelines and Unix tooling, add `--tsv` to emit tab-separated
output instead. `cut`, `awk`, `sort`, and friends can then process
the output directly without custom delimiters or quoting rules. The
choice of layout is independent of `--human-readable` (which formats
individual values).

**NDJSON** (`--json`) — One JSON object per line. Field names use PascalCase (`Key`, `Size`, `LastModified`, `ETag`, `StorageClass`) matching the S3 API response structure exactly. This means `jq`, Python scripts, and any tooling that already parses S3 API responses can consume s3ls output with zero translation. Every field returned by S3 for a given object is included in its JSON record. A few fields require an explicit opt-in because they cost an extra request parameter or rely on data S3 omits by default — `--show-owner` enables `Owner` for `ListObjectsV2` (it is always present for `ListObjectVersions`), and `--show-restore-status` enables `RestoreStatus`; for bucket listing, `--show-bucket-arn` and `--show-owner` gate the corresponding fields. Beyond those, the `--show-*` flags affect only column selection in text output. Each line is independently parseable, making the output compatible with streaming processors, log aggregation systems, and `jq` filters alike. Humans can read individual records, and machines can process millions of them without loading the entire output into memory.

Both formats share the same design principle: one record per line, stable field order, no surprises.

s3ls exposes S3 object metadata that other listing tools do not surface:

- **ETag** (`--show-etag`)
- **StorageClass** (`--show-storage-class`)
- **ChecksumAlgorithm** (`--show-checksum-algorithm`) — CRC32, CRC32C, SHA1, SHA256, CRC64NVME
- **ChecksumType** (`--show-checksum-type`) — FULL_OBJECT, COMPOSITE
- **Owner** (`--show-owner`) — DisplayName and ID
- **RestoreStatus** (`--show-restore-status`) — Restore progress and expiry for Glacier/Deep Archive objects
- **IsLatest** (`--show-is-latest`) — Version marker (requires `--all-versions`)
- **Bucket ARN** (`--show-bucket-arn`) — For bucket listing

### Low memory usage

By default, s3ls buffers all results in memory for sorting. Measured memory usage (RSS) on EC2 with `--max-parallel-listings 64`:

| Objects | Default (sorted) | `--no-sort` (streaming) |
|--------:|------------------:|------------------------:|
| 0 (baseline) | ~15 MB | ~15 MB |
| 100,000 | ~97 MB | — |
| 900,000 | ~543 MB | — |
| 1,100,000 | **~785 MB** | **~84 MB** |

In default sorted mode, each object consumes ~700-860 bytes of memory (struct + heap strings + allocator overhead), plus a ~15 MB baseline for the async runtime, AWS SDK, and connection pool.

In `--no-sort` streaming mode, memory stays at **~84 MB regardless of object count** — entries are written to stdout immediately and never buffered. This is 9x less memory than sorted mode for 1.1 million objects, and the gap grows linearly with object count.

If you still need sorted output for very large buckets, you can stream to a file and sort externally:

```bash
# Stream to a file, then sort by the 3rd column (key) using the OS sort command
s3ls --recursive --no-sort --tsv s3://huge-bucket/ > listing.tsv
sort -t$'\t' -k3 listing.tsv > listing_sorted.tsv
```

The OS `sort` command automatically spills to disk when the data exceeds available memory, so this approach works for any bucket size.

### Observability

s3ls provides structured logging through the `tracing` framework:

- `-v` / `-vv` / `-vvv` — Increase logging verbosity (info / debug / trace)
- `-q` / `-qq` — Decrease logging verbosity (error / silent)
- `--json-tracing` — Structured JSON log output for log aggregation systems
- `--aws-sdk-tracing` — Include AWS SDK internal traces
- `--span-events-tracing` — Include span open/close events
- `--disable-color-tracing` — Disable colored log output

### Easy to use

s3ls uses standard AWS credential mechanisms and requires no configuration files. It works out of the box with existing AWS CLI profiles, environment variables, and IAM roles.

Connection, performance, logging, retry and timeout options can also be set via environment variables. Only the options in the following sections of `--help` are read from environment variables (except `--aws-config-file` and `--aws-shared-credentials-file`): AWS Configuration, Performance, Tracing/Logging, Retry Options and Timeout Options. `AWS_CONFIG_FILE` and `AWS_SHARED_CREDENTIALS_FILE` are read by the AWS SDK.

The other options must be specified on the command line, so that a variable set for another purpose cannot change what s3ls does. If a variable that was supported in v1.5.0 or earlier but no longer is (e.g. `JSON`, `STORAGE_CLASS`, `FILTER_EXCLUDE_REGEX`) is set, s3ls exits with an error, so that it is not silently ignored.

```bash
# List all objects recursively
s3ls --recursive s3://my-bucket/

# List all your buckets
s3ls
```

### Flexibility

The following flags are available for connecting to S3-compatible storage services:

- Custom endpoints via `--target-endpoint-url` (MinIO, Wasabi, Cloudflare R2, etc.)
- Path-style access via `--target-force-path-style`
- `endpoint_url` and `s3.addressing_style = path` of the AWS CLI profile are honored as well
- S3 Transfer Acceleration via `--target-accelerate`
- Requester-pays via `--target-request-payer`
- Anonymous (unsigned) requests via `--target-no-sign-request` for public buckets
- HTTP/HTTPS proxy via standard environment variables (`HTTPS_PROXY`, `HTTP_PROXY`)

> **S3-compatible storage is supported on a best-effort basis.** These flags are generally usable against non-Amazon services, but such services are not part of the official test matrix, so behavior can differ between them and change between releases. See [About testing](#about-testing) for details.

s3ls is performance-tuned for Amazon S3, which supports high request rates. S3-compatible storage services may have lower rate limits. If you encounter throttling errors, use `--rate-limit-api` to cap the number of S3 API requests per second, or reduce concurrency with `--max-parallel-listings`:

```bash
# MinIO with rate limiting
s3ls --recursive \
     --target-endpoint-url http://localhost:9000 \
     --target-force-path-style \
     --rate-limit-api 50 \
     --max-parallel-listings 4 \
     s3://my-bucket/
```

## Requirements

- x86_64 Linux (kernel 3.2 or later)
- ARM64 Linux (kernel 4.1 or later)
- Windows 11 (x86_64, aarch64)
- macOS 11.0 or later (aarch64)

s3ls is distributed as a single binary with no dependencies (except glibc). Linux musl statically linked binary is also available.

AWS credentials are required for most buckets. s3ls supports all standard AWS credential mechanisms:
- Environment variables (`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`)
- AWS credentials file (`~/.aws/credentials`)
- AWS config file (`~/.aws/config`) with profiles
- IAM instance roles (EC2, ECS, Lambda)
- SSO/federated authentication

Public (anonymous) buckets can be read with `--target-no-sign-request` — no credentials are loaded and requests are sent unsigned.

For more information, see [SDK authentication with AWS](https://docs.aws.amazon.com/sdk-for-rust/latest/dg/credentials.html).

## Installation

### Pre-built binaries

Download a pre-built binary from [GitHub Releases](https://github.com/nidor1998/s3ls-rs/releases) for your platform:

| Platform | Binary |
|----------|--------|
| Linux x86_64 (glibc 2.28+) | `s3ls-*-linux-glibc2.28-x86_64.tar.gz` |
| Linux x86_64 (musl, static) | `s3ls-*-linux-musl-x86_64.tar.gz` |
| Linux aarch64 (glibc 2.28+) | `s3ls-*-linux-glibc2.28-aarch64.tar.gz` |
| Linux aarch64 (musl, static) | `s3ls-*-linux-musl-aarch64.tar.gz` |
| macOS Apple Silicon | `s3ls-*-macos-aarch64.tar.gz` |
| Windows x86_64 | `s3ls-*-windows-x86_64.tar.gz` |
| Windows ARM64 | `s3ls-*-windows-aarch64.tar.gz` |

### Build from source

```bash
cargo install --git https://github.com/nidor1998/s3ls-rs.git
```

## Usage

### Trailing slash matters

S3 is object storage, not a file system. There are no directories — only keys (strings) and prefixes (string matching). The prefix you specify is passed to the S3 API as a literal string match, and the presence or absence of a trailing slash changes which objects are returned.

```bash
# Without trailing slash: prefix = "data"
# Matches keys starting with "data" — including data/, data-backup/, database.txt
$ s3ls s3://my-bucket/data

# With trailing slash: prefix = "data/"
# Matches only keys starting with "data/" — the typical intended behavior
$ s3ls s3://my-bucket/data/
```

Everything after the `/` that ends the bucket name is the prefix, exactly as given: `?` and `#` are part of the prefix, percent escapes such as `%20` are not decoded, and `.` / `..` segments are not collapsed. `?` or `#` directly after the bucket name (e.g. `s3://my-bucket?x`) is rejected with an argument error; write `s3://my-bucket/?x` to list keys that start with `?x`.

If you specify a prefix that does not exist, S3 simply returns an empty result and s3ls exits with code 0 (success). There is no "not found" error — in object storage, a prefix is not a resource that exists or doesn't exist, it is just a filter applied to key names.

This is not a quirk of s3ls — it is how the S3 `ListObjectsV2` API works. When in doubt, include the trailing slash to scope the listing to a specific "directory."

### List objects

```bash
# Non-recursive — shows objects and prefixes (PRE) at the current level
$ s3ls s3://my-bucket/data/
                                      PRE  data/2024/
                                      PRE  data/2025/
2024-01-15T10:30:00Z                 1234  data/readme.txt
```

### List objects recursively

```bash
$ s3ls --recursive s3://my-bucket/data/
2024-01-15T10:30:00Z                 1234  data/readme.txt
2024-06-01T08:00:00Z                 5678  data/2024/report.csv
2025-01-20T14:30:00Z                 9012  data/2025/summary.json
```

### Filter by regex

```bash
# Only .csv files
s3ls --recursive --filter-include-regex '\.csv$' s3://my-bucket/

# Exclude temporary files
s3ls --recursive --filter-exclude-regex '^tmp/' s3://my-bucket/
```

### Filter by size

```bash
# Files at least 100 MiB (≥)
s3ls --recursive --filter-larger-size 100MiB s3://my-bucket/

# Files strictly smaller than 1 KiB (<)
s3ls --recursive --filter-smaller-size 1KiB s3://my-bucket/
```

The last letter of a size suffix is case-sensitive: an uppercase `B` means bytes, and a lowercase `b` means bits.
A value written with a lowercase `b` is parsed as bits, so it is one eighth of the value written with an uppercase `B`.

| Value  | Meaning     | Bytes         |
|--------|-------------|---------------|
| `8MiB` | 8 mebibytes | 8,388,608     |
| `8MB`  | 8 megabytes | 8,000,000     |
| `8Mib` | 8 mebibits  | 1,048,576     |
| `8mb`  | 8 megabits  | 1,000,000     |
| `5GiB` | 5 gibibytes | 5,368,709,120 |
| `5gib` | 5 gibibits  | 671,088,640   |

For example, `--filter-larger-size 100mb` matches objects of 12.5MB or larger, not 100MB.
Always write the suffix with an uppercase `B` (`KB`, `KiB`, `MB`, `MiB`, `GB`, `GiB`, `TB`, `TiB`) unless you intend bits.

### Filter by modified time

```bash
# Files modified at or after a date (≥)
s3ls --recursive --filter-mtime-after 2025-01-01T00:00:00Z s3://my-bucket/

# Files modified strictly before a date (<)
s3ls --recursive --filter-mtime-before 2024-06-01T00:00:00Z s3://my-bucket/
```

### Filter by storage class

```bash
# Only GLACIER storage class
s3ls --recursive --storage-class GLACIER s3://my-bucket/

# Multiple storage classes
s3ls --recursive --storage-class STANDARD,GLACIER,DEEP_ARCHIVE s3://my-bucket/
```

### Combined filters

All filters use AND logic when combined:

```bash
s3ls --recursive \
  --filter-include-regex '\.parquet$' \
  --filter-larger-size 1GiB \
  --filter-mtime-after 2025-01-01T00:00:00Z \
  s3://my-bucket/data/
```

### Sort results

```bash
# Sort by size (largest first)
s3ls --recursive --sort size --reverse s3://my-bucket/

# Sort by date, then by key
s3ls --recursive --sort date,key s3://my-bucket/

# Stream results without sorting (lower memory usage for huge buckets)
s3ls --recursive --no-sort s3://my-bucket/
```

### Display options

```bash
# Human-readable sizes with summary
s3ls --recursive --human-readable --summarize s3://my-bucket/

# Show extra columns
s3ls --recursive --show-etag --show-storage-class s3://my-bucket/

# Add column headers
s3ls --recursive --header --show-storage-class s3://my-bucket/

# Show relative paths instead of full keys
s3ls --recursive --show-relative-path s3://my-bucket/data/
```

### TSV output

```
# Default — columns padded with spaces so the output scans well in a terminal
$ s3ls --recursive s3://my-bucket/data/
2024-01-15T10:30:00Z                 1234  data/readme.txt
2024-06-01T08:00:00Z                 5678  data/2024/report.csv

# TSV — machine-friendly, tab character between columns
$ s3ls --recursive --tsv s3://my-bucket/data/
2024-01-15T10:30:00Z	1234	data/readme.txt
2024-06-01T08:00:00Z	5678	data/2024/report.csv

# Default aligned, combined with --human-readable
$ s3ls --recursive --human-readable s3://my-bucket/data/
2024-01-15T10:30:00Z          1.2KiB  data/readme.txt
2024-06-01T08:00:00Z          5.5KiB  data/2024/report.csv
```

The default aligned layout pads each non-KEY column to a fixed width
so rows line up on screen. It is independent of `--human-readable`:

- `--human-readable` makes individual **values** human-friendly
  (e.g., `1.2KiB` rather than raw bytes).
- The default aligned layout makes the **layout** human-friendly
  (columns line up).

For `cut`, `awk`, and other Unix tools that prefer tab-separated
input, opt into `--tsv`. `--tsv` composes with `--no-sort`, `--header`,
`--summarize`, and every `--show-*` flag. It conflicts with `--json`
(NDJSON is not columnar).

### One-per-line output

```bash
# One key per line, no columns — good for piping into xargs, fzf, etc.
$ s3ls --recursive -1 s3://my-bucket/data/
data/readme.txt
data/2024/report.csv
data/2025/summary.json

# Long form is equivalent
$ s3ls --recursive --one s3://my-bucket/data/

# List bucket names only
$ s3ls -1
bucket-a
bucket-b

# Suppress common prefixes (emit only objects)
$ s3ls --recursive -1 --show-objects-only s3://my-bucket/data/

# With --header, a single "KEY" (or "BUCKET") label is emitted
$ s3ls --recursive --header -1 s3://my-bucket/data/
KEY
data/readme.txt
data/2024/report.csv
```

`-1` (long form `--one`) prints just the key (or bucket name)
per line, mimicking `ls -1`. All `--show-*` columns are ignored.
Common prefixes are included by default; add `--show-objects-only`
to drop them. Conflicts with `--json`.

### JSON output

```bash
# NDJSON output (one JSON object per line)
s3ls --recursive --json s3://my-bucket/

# Pipe to jq for further processing
s3ls --recursive --json s3://my-bucket/ | jq 'select(.Size > 1000000)'

# JSON output with summary
s3ls --recursive --json --summarize s3://my-bucket/
```

JSON output uses S3 API-aligned field names:

```json
{
  "Key": "test_files/dir_99/file_100000.txt",
  "LastModified": "2026-03-28T11:55:11Z",
  "ETag": "\"41895e43efae08f72b75dfcf35e3ed69\"",
  "ChecksumAlgorithm": ["CRC64NVME"],
  "ChecksumType": "FULL_OBJECT",
  "Size": 49,
  "StorageClass": "STANDARD",
  "Owner": {
    "ID": "b7673edd784a8e1e83b264bf4f3cce1bf277b9f6e7e6e5118d1c3bee880d406f"
  }
}
```

### Version listing

```bash
# List all object versions including delete markers
s3ls --recursive --all-versions s3://my-bucket/

# Show which version is latest
s3ls --recursive --all-versions --show-is-latest s3://my-bucket/

# Hide delete markers
s3ls --recursive --all-versions --hide-delete-markers s3://my-bucket/
```

### Depth-limited recursive listing

```bash
# Recursive but only 2 levels deep — shows PRE for deeper prefixes
s3ls --recursive --max-depth 2 s3://my-bucket/

# Useful for exploring bucket structure without listing everything
s3ls --recursive --max-depth 1 s3://my-bucket/data/
```

### Bucket listing

```bash
# List all buckets
s3ls

# Filter by name prefix
s3ls --bucket-name-prefix data

# Show bucket ARNs
s3ls --show-bucket-arn

# List Express One Zone directory buckets
s3ls --list-express-one-zone-buckets
```

### Custom endpoint

```bash
# MinIO
s3ls --target-endpoint-url http://localhost:9000 \
     --target-force-path-style \
     --target-access-key minioadmin \
     --target-secret-access-key minioadmin \
     s3://my-bucket/
```

### Specify credentials

```bash
# Use a named AWS profile
s3ls --target-profile production s3://my-bucket/

# Use explicit access keys
s3ls --target-access-key AKIAIOSFODNN7EXAMPLE \
     --target-secret-access-key wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY \
     s3://my-bucket/
```

### Anonymous access

Use `--target-no-sign-request` to read a public S3 bucket without
loading AWS credentials. Requests are sent unsigned (no SigV4), so no
access key, profile, or IMDS lookup is required.

```bash
# List a public bucket anonymously (replace with an actual public bucket)
s3ls --recursive --target-no-sign-request \
     --target-region us-east-1 \
     s3://example-public-bucket/

# Works with S3-compatible endpoints too
s3ls --recursive --target-no-sign-request \
     --target-endpoint-url https://s3.example.com \
     --target-force-path-style \
     s3://public-bucket/
```

`--target-no-sign-request` conflicts with `--target-profile`,
`--target-access-key`, `--target-secret-access-key`, and
`--target-session-token` — those flags imply a signing identity, so
mixing them with anonymous mode is ambiguous. `--target-region` is
still honored (and often required, since no profile is consulted to
supply a default region).

### Specify region

```bash
s3ls --target-region us-west-2 s3://my-bucket/
```

## Detailed information

### Parallel listing architecture

s3ls uses a two-phase architecture for recursive listing:

1. **Discovery phase** — Sends `ListObjectsV2` requests with a delimiter to discover common prefixes (virtual directories) at the top levels of the hierarchy, up to `--max-parallel-listing-max-depth` (default: 2).
2. **Listing phase** — Each discovered prefix is listed independently and concurrently. A semaphore limits the number of concurrent listing operations to `--max-parallel-listings` (default: 64).

Non-recursive listing always uses a single sequential listing operation.

**Limitation:** Parallel listing depends on discovering common prefixes (virtual directories separated by `/`). If a bucket contains a large number of objects stored without any prefix hierarchy — for example, all keys are flat like `file1.txt`, `file2.txt`, ... with no `/` separators — the discovery phase finds zero sub-prefixes, and the entire listing falls back to sequential pagination. The parallel infrastructure provides the most benefit on buckets with well-distributed prefix hierarchies.

### API request calculation

s3ls uses only `ListObjectsV2` (for current-version listing) and `ListObjectVersions` (for `--all-versions` listing). It does **not** call `HeadObject` or `GetObject` — all metadata displayed in the output (key, size, last modified, ETag, storage class, checksum, owner, restore status) comes from the list response itself.

s3ls sends one S3 API call per page of results. Each page returns up to `--max-keys` objects (default: 1,000, the S3 API maximum). The total number of API requests depends on the listing mode.

#### Sequential listing

Sequential listing is used for non-recursive listing, `--max-parallel-listings 1`, or when parallel listing falls back to sequential (flat key structures, Express One Zone).

```
API requests = ceil(total_objects / max_keys)
```

For example, 200,000 objects with the default `--max-keys 1000` requires 200 API requests.

#### Parallel listing

Parallel listing works in two phases. Both phases return objects — the distinction is how prefixes are handled, not whether objects are listed.

**Delimiter phase** (depth 0 to `--max-parallel-listing-max-depth`):

At each depth level, s3ls sends `ListObjectsV2` requests with `delimiter="/"`. Each response returns both objects at the current prefix level and `CommonPrefixes` for deeper levels. Objects are emitted immediately; sub-prefixes are queued for further exploration.

```
Requests per prefix = ceil((objects_at_level + prefixes_at_level) / max_keys)
Total delimiter requests = sum across all prefixes at all depths up to max parallel depth
```

**Non-delimiter phase** (beyond max parallel depth):

Each leaf prefix discovered in the delimiter phase is listed without a delimiter, returning all remaining objects under that prefix.

```
Requests per leaf prefix = ceil(objects_under_prefix / max_keys)
Total non-delimiter requests = sum across all leaf prefixes
```

**Total API requests = delimiter requests + non-delimiter requests**

Parallel listing may send more API requests than sequential listing because delimiter-based pages contain a mix of objects and prefixes (reducing effective objects-per-request), but the requests execute concurrently, which is why throughput is higher.

#### Version listing

When `--all-versions` is specified, s3ls uses `ListObjectVersions` instead of `ListObjectsV2`. The calculation is the same, but each version of an object (including delete markers) counts as a separate entry. A single object with 10 versions consumes 10 entries toward the `max_keys` page size.

#### Bucket listing

Bucket listing uses the `ListBuckets` API. S3 returns up to 1,000 buckets per page.

```
API requests = ceil(total_buckets / 1000)
```

#### Filters do not reduce API requests

The S3 `ListObjectsV2` API only supports server-side filtering by prefix. All other filters (`--filter-include-regex`, `--filter-exclude-regex`, `--filter-mtime-before`, `--filter-mtime-after`, `--filter-smaller-size`, `--filter-larger-size`, `--storage-class`) are applied client-side after the API response is received. This means filters reduce the number of entries in the output, but they do not reduce the number of API requests or the associated cost.

To reduce API requests, narrow the target prefix:

```bash
# Lists ALL objects in the bucket, then filters client-side — full API cost
s3ls --recursive --filter-include-regex '\.csv$' s3://my-bucket/

# Lists only objects under data/2025/ — fewer API requests
s3ls --recursive --filter-include-regex '\.csv$' s3://my-bucket/data/2025/
```

#### Estimating API requests with -v

Use `-vv` (debug logging) to see the total number of API calls at completion:

```
DEBUG Listing pipeline completed api_calls=3312
```

Use `-vvv` (trace logging) to see the actual S3 API calls with their parameters:

```
TRACE ListObjectsV2 request bucket=s3ls-rs-test prefix=Some("test_data_09/dir_89/") delimiter=Some("/") max_keys=1000 continuation_token=None
```

#### When to consider S3 Inventory instead

Every `ListObjectsV2` or `ListObjectVersions` API call incurs a cost. For a bucket with 10 million objects, a single full listing requires at least 10,000 API requests. If you need to enumerate the entire contents of a large bucket on a recurring basis (daily or weekly), [S3 Inventory](https://docs.aws.amazon.com/AmazonS3/latest/userguide/storage-inventory.html) may be more cost-effective. S3 Inventory generates a manifest of all objects in a bucket at a flat cost regardless of object count, delivered as CSV, ORC, or Parquet files to a destination bucket.

s3ls is suited for on-demand, interactive, or filtered listings where you need real-time results. S3 Inventory is suited for scheduled, full-bucket inventories where cost predictability matters more than immediacy.

### Filtering order

All filters are evaluated after each page of `ListObjectsV2` results is received. Filters are applied in the following order:

1. Include regex (`--filter-include-regex`)
2. Exclude regex (`--filter-exclude-regex`)
3. Modified time before (`--filter-mtime-before`)
4. Modified time after (`--filter-mtime-after`)
5. Smaller size (`--filter-smaller-size`)
6. Larger size (`--filter-larger-size`)
7. Storage class (`--storage-class`)

All filters use AND logic — an object must pass all specified filters to be included in the output.

### Sorting detail

s3ls supports multi-column sorting with up to 2 fields. Available sort fields differ by listing mode:

- **Object listing:** `key`, `size`, `date`
- **Bucket listing:** `bucket`, `region`, `date`

Default sort is `key` for objects and `bucket` for buckets. When using `--all-versions`, if exactly one sort field is specified and it is not `date`, `date` is automatically appended as a secondary sort so versions of the same key appear in chronological order. If two sort fields are already specified, no automatic append happens.

Sorting requires buffering all results in memory before output. For very large result sets, use `--no-sort` to stream results directly.

When the result set reaches `--parallel-sort-threshold` (default: 1,000,000), s3ls uses parallel sorting via the rayon library.

### Streaming mode

`--no-sort` disables sorting and streams results directly to stdout as they arrive from S3. This mode:

- Uses constant memory regardless of object count
- Outputs results in the order S3 returns them (lexicographic within each listing operation, but interleaved across parallel operations)
- Cannot be combined with `--sort` or `--reverse`

If sorted output is needed for a bucket too large to sort in memory, stream to a file and sort externally:

```bash
s3ls --recursive --no-sort --tsv s3://huge-bucket/ > listing.tsv
sort -t$'\t' -k3 listing.tsv > listing_sorted.tsv
```

The OS `sort` command automatically spills to disk when the data exceeds available memory.

### Versioning support detail

When `--all-versions` is specified, s3ls uses `ListObjectVersions` instead of `ListObjectsV2`. This returns all versions of each object, including delete markers. Each result includes a `VersionId` field.

- Delete markers are included by default but can be hidden with `--hide-delete-markers`
- The `--show-is-latest` flag adds a column showing whether each version is the current version
- In JSON output, `IsLatest` and `VersionId` fields are always included regardless of `--show-is-latest`

### JSON output detail

The `--json` flag outputs one JSON object per line (NDJSON format). Field names use PascalCase to match S3 API responses:

- `Key`, `Size`, `LastModified`, `ETag`, `StorageClass`, `ChecksumAlgorithm`, `ChecksumType`
- `Owner` (nested object with `DisplayName` and `ID`)
- `RestoreStatus` (nested object with `IsRestoreInProgress` and `RestoreExpiryDate`)
- `VersionId`, `IsLatest` (when using `--all-versions`)

JSON output includes every field S3 returns for a given object. Two flags also gate the underlying request and therefore JSON inclusion: `--show-owner` enables `fetch_owner=true` on `ListObjectsV2` (so `Owner` is omitted from object listings without it; `ListObjectVersions` always returns `Owner`), and `--show-restore-status` enables the `RestoreStatus` optional object attribute. For bucket listing, `--show-bucket-arn` and `--show-owner` likewise gate `BucketArn` and `Owner` in the JSON output. All other `--show-*` flags affect only column selection in text output.

### Control character escaping detail

In tab-delimited text output, s3ls escapes control characters in S3 keys (`\x00`-`\x1f` and `\x7f`) as `\xNN` hex notation. This prevents:

- Newline injection that could corrupt line-oriented output
- ANSI escape sequence injection that could manipulate terminal display
- Null byte injection

Use `--raw-output` to disable escaping when you trust the bucket contents and need byte-exact key output. JSON output always uses standard JSON string escaping regardless of `--raw-output`.

### Bucket listing detail

When no target is specified (or target is empty), s3ls lists all buckets accessible to the configured credentials. Bucket listing supports:

- `--bucket-name-prefix` — Filter buckets by name prefix
- `--list-express-one-zone-buckets` — List only S3 Express One Zone directory buckets
- `--show-bucket-arn` — Display bucket ARN
- `--show-owner` — Display bucket owner
- `--sort bucket` or `--sort region` — Sort by bucket name or region
- `--json` — NDJSON output with bucket metadata

### S3 Permissions

s3ls requires the following IAM permissions:

| Operation | Required Permission |
|-----------|-------------------|
| List objects | `s3:ListBucket` |
| List object versions | `s3:ListBucketVersions` |
| List buckets | `s3:ListAllMyBuckets` |
| Show owner | `s3:ListBucket` (with `fetch-owner` parameter) |
| Show restore status | `s3:ListBucket` (with `OptionalObjectAttributes` parameter) |
| Express One Zone buckets | `s3express:ListAllMyDirectoryBuckets` |

### CLI process exit codes

| Exit Code | Meaning |
|-----------|---------|
| 0 | Success (also returned when no objects match the given prefix) |
| 1 | General error |
| 2 | Invalid command line arguments, or an environment variable that is no longer supported is set |
| 130 | Interrupted by Ctrl+C (SIGINT); the output may be incomplete |

## Advanced options

### --max-parallel-listings

Number of concurrent S3 API listing operations. Default: 64. Range: 1-65535.

Higher values increase throughput but also increase the number of concurrent S3 API calls. The default of 64 works well for most buckets. For buckets with very deep hierarchies, consider increasing this value.

```bash
s3ls --recursive --max-parallel-listings 64 s3://my-bucket/
```

### --max-parallel-listing-max-depth

Maximum depth at which s3ls discovers prefixes for parallel listing. Default: 2. Range: 1+.

A value of 2 means s3ls discovers prefixes up to 2 levels deep, then lists each discovered prefix sequentially. Increasing this value can improve throughput for buckets with deep hierarchies, but increases the discovery overhead.

```bash
s3ls --recursive --max-parallel-listing-max-depth 3 s3://my-bucket/
```

### --no-sort

Disables sorting and streams results directly to stdout. Reduces memory usage to near-zero for large buckets.

```bash
s3ls --recursive --no-sort s3://huge-bucket/
```

### --tsv

Switches the output from the default whitespace-aligned columns to
tab-separated text (TSV). TSV is machine-friendly: `cut`, `awk`,
`sort`, and other Unix tools can process it directly without custom
delimiters or quoting rules. Columns won't line up visually in a
terminal because tabs align to tab stops, not to content.

`--tsv` is independent of `--human-readable`:

- `--human-readable` changes individual **values** (`1.2KiB` instead
  of `1234`).
- `--tsv` changes the **layout** (tabs between columns instead of
  fixed-width spaces).

The two can be combined.

```bash
s3ls --recursive --tsv s3://my-bucket/data/
s3ls --recursive --tsv --human-readable --summarize s3://my-bucket/
```

**Zero buffering.** Both layouts stream rows one-by-one — neither
requires buffering the full result set. The default aligned layout
relies on bounded maximum widths derived from the S3 API contract
(e.g., a single object is at most 50 TiB = 14 digits, an ETag is at
most 38 chars), with the KEY column emitted last unpadded — so
aligned output composes cleanly with `--no-sort` (constant memory
for huge buckets) just like `--tsv`.

**Conflicts.** `--tsv` cannot be combined with `--json` (NDJSON
output is not columnar).

**Overflow (aligned mode only).** If a value exceeds its column width
(e.g., an unusually long VersionId, or an OwnerDisplayName with CJK
characters that render wider than the character count suggests), the
value is emitted as-is without truncation. Subsequent columns on that
row shift right, but no data is hidden. This mirrors `ls -l` behavior
for long filenames.

**`--raw-output` interaction.** Allowed in both layouts. With
`--raw-output`, control characters in keys or owner names are not
re-escaped, so in aligned mode column widths may be disrupted on rows
containing such bytes. This is a deliberate tradeoff implied by
`--raw-output` itself.

### --max-keys

Maximum number of objects returned per single `ListObjectsV2` API call. Default: 1000. Range: 1-1000.

Reducing this value may help with debugging or rate-limiting scenarios. The default of 1000 is the S3 API maximum and provides the best throughput.

```bash
s3ls --recursive --max-keys 100 s3://my-bucket/
```

### --filter-include-regex/--filter-exclude-regex

Regex patterns are matched against the full object key using the [fancy-regex](https://crates.io/crates/fancy-regex) engine, which supports lookaheads, lookbehinds, and other advanced features.

Include and exclude filters can be used together. Include is applied first — an object must match the include pattern AND not match the exclude pattern.

```bash
# Only .csv files, but not in the temp/ directory
s3ls --recursive --filter-include-regex '\.csv$' --filter-exclude-regex '^temp/' s3://my-bucket/
```

### -v

Increase logging verbosity. Can be specified multiple times:

- `-v` — Info level logging
- `-vv` — Debug level logging
- `-vvv` — Trace level logging (very verbose, includes per-page S3 API details)

```bash
s3ls -vv --recursive s3://my-bucket/
```

### --aws-sdk-tracing

Include AWS SDK internal traces in the logging output. Useful for debugging authentication, endpoint resolution, or retry behavior.

```bash
s3ls -v --aws-sdk-tracing --recursive s3://my-bucket/
```

### --auto-complete-shell

Generate shell completion scripts. Supported shells: bash, elvish, fish, powershell, zsh.

```bash
s3ls --auto-complete-shell bash > /etc/bash_completion.d/s3ls
s3ls --auto-complete-shell zsh > ~/.zfunc/_s3ls
s3ls --auto-complete-shell fish > ~/.config/fish/completions/s3ls.fish
```

### --help

Print help information. Use `--help` for full help including all options, or `-h` for a compact summary.

```bash
s3ls --help
```

## All command line options

<details>
<summary>Click to expand to view all command line options</summary>

```
$ s3ls -h
Fast S3 object listing tool

Usage: s3ls [OPTIONS] [TARGET]

Arguments:
  [TARGET]  S3 target path: s3://<BUCKET_NAME>[/prefix] (omit to list buckets) [default: ""]

Options:
  -v, --verbose...  Increase logging verbosity
  -q, --quiet...    Decrease logging verbosity
  -h, --help        Print help (see more with '--help')
  -V, --version     Print version

General:
  -r, --recursive              List all objects recursively (enables parallel listing)
      --all-versions           List all versions including delete markers
      --hide-delete-markers    Hide delete markers from version listing (requires --all-versions)
      --max-depth <MAX_DEPTH>  Maximum depth for recursive listing (requires --recursive)

Bucket Listing:
      --bucket-name-prefix <BUCKET_NAME_PREFIX>
          Filter buckets by name prefix (bucket listing only)
      --list-express-one-zone-buckets
          List only Express One Zone directory buckets (bucket listing only)
      --show-bucket-arn
          Show bucket ARN column (bucket listing only)

Filtering:
      --filter-include-regex <FILTER_INCLUDE_REGEX>
          List only objects whose key matches this regex
      --filter-exclude-regex <FILTER_EXCLUDE_REGEX>
          Skip objects whose key matches this regex
      --filter-mtime-before <FILTER_MTIME_BEFORE>
          List only objects modified before this time
      --filter-mtime-after <FILTER_MTIME_AFTER>
          List only objects modified at or after this time
      --filter-smaller-size <FILTER_SMALLER_SIZE>
          List only objects smaller than this size
      --filter-larger-size <FILTER_LARGER_SIZE>
          List only objects larger than or equal to this size
      --storage-class <STORAGE_CLASS>
          Comma-separated list of storage classes to include

Sort:
      --sort <SORT>  Sort results by field(s), comma-separated (default: key for objects, bucket for bucket listing) [possible values: key, size, date, bucket, region]
      --reverse      Reverse the sort order
      --no-sort      Disable sorting and stream results directly in arbitrary order (reduces memory usage)

Display:
      --summarize                Append summary line (total count, total size)
      --human-readable           Human-readable sizes (e.g. 1.2KiB)
      --show-relative-path       Show key relative to prefix instead of full path
      --show-etag                Show ETAG column
      --show-storage-class       Show STORAGE_CLASS column
      --show-checksum-algorithm  Show CHECKSUM_ALGORITHM column
      --show-checksum-type       Show CHECKSUM_TYPE column
      --show-is-latest           Show IS_LATEST column (requires --all-versions)
      --show-owner               Show OWNER_DISPLAY_NAME and OWNER_ID columns
      --show-restore-status      Show IS_RESTORE_IN_PROGRESS and RESTORE_EXPIRY_DATE columns
      --show-local-time          Display timestamps in local time instead of UTC
      --header                   Add a header row to each column
      --json                     Output as NDJSON (one JSON object per line)
      --show-objects-only        Show only objects, hiding common prefixes (directory markers) from output
      --raw-output               Emit raw S3 key/prefix bytes without escaping control characters
      --tsv                      Emit tab-separated text (TSV) instead of the default whitespace-aligned columns
  -1, --one                      Display only the key (or bucket name), one per line, with no other columns. All `--show-*` options are ignored. For object listings, common prefixes are emitted unless `--show-objects-only` is set

Tracing/Logging:
      --json-tracing           Output structured logs in JSON format [env: JSON_TRACING=]
      --aws-sdk-tracing        Include AWS SDK internal traces in log output [env: AWS_SDK_TRACING=]
      --span-events-tracing    Include span open/close events in log output [env: SPAN_EVENTS_TRACING=]
      --disable-color-tracing  Disable colored output in logs [env: DISABLE_COLOR_TRACING=]

AWS Configuration:
      --aws-config-file <AWS_CONFIG_FILE>
          Path to the AWS config file
      --aws-shared-credentials-file <AWS_SHARED_CREDENTIALS_FILE>
          Path to the AWS shared credentials file
      --target-profile <TARGET_PROFILE>
          Target AWS CLI profile [env: TARGET_PROFILE=]
      --target-access-key <TARGET_ACCESS_KEY>
          Target access key [env: TARGET_ACCESS_KEY=]
      --target-secret-access-key <TARGET_SECRET_ACCESS_KEY>
          Target secret access key [env: TARGET_SECRET_ACCESS_KEY=]
      --target-session-token <TARGET_SESSION_TOKEN>
          Target session token [env: TARGET_SESSION_TOKEN=]
      --target-region <TARGET_REGION>
          AWS region for the target [env: TARGET_REGION=]
      --target-endpoint-url <TARGET_ENDPOINT_URL>
          Custom S3-compatible endpoint URL (e.g. MinIO, Wasabi) [env: TARGET_ENDPOINT_URL=]
      --target-force-path-style
          Use path-style access (required by some S3-compatible services) [env: TARGET_FORCE_PATH_STYLE=]
      --target-accelerate
          Enable S3 Transfer Acceleration [env: TARGET_ACCELERATE=]
      --target-request-payer
          Enable requester-pays for the target bucket [env: TARGET_REQUEST_PAYER=]
      --target-no-sign-request
          Do not sign the request. If this argument is specified, credentials will not be loaded [env: TARGET_NO_SIGN_REQUEST=]
      --disable-stalled-stream-protection
          Disable stalled stream protection [env: DISABLE_STALLED_STREAM_PROTECTION=]

Performance:
      --max-parallel-listings <MAX_PARALLEL_LISTINGS>
          Number of concurrent listing operations (1-65535) [env: MAX_PARALLEL_LISTINGS=] [default: 64]
      --max-parallel-listing-max-depth <MAX_PARALLEL_LISTING_MAX_DEPTH>
          Maximum depth for parallel listing operations [env: MAX_PARALLEL_LISTING_MAX_DEPTH=] [default: 2]
      --object-listing-queue-size <OBJECT_LISTING_QUEUE_SIZE>
          Internal queue size for object listing [env: OBJECT_LISTING_QUEUE_SIZE=] [default: 200000]
      --allow-parallel-listings-in-express-one-zone
          Allow parallel listings in Express One Zone storage [env: ALLOW_PARALLEL_LISTINGS_IN_EXPRESS_ONE_ZONE=]
      --rate-limit-api <RATE_LIMIT_API>
          Maximum S3 API requests per second for object listing operations [env: RATE_LIMIT_API=]
      --parallel-sort-threshold <PARALLEL_SORT_THRESHOLD>
          Minimum number of entries to trigger parallel sorting [env: PARALLEL_SORT_THRESHOLD=] [default: 1000000]

Retry Options:
      --aws-max-attempts <AWS_MAX_ATTEMPTS>
          Maximum retry attempts for AWS SDK operations [env: AWS_MAX_ATTEMPTS=] [default: 10]
      --initial-backoff-milliseconds <INITIAL_BACKOFF_MILLISECONDS>
          Initial backoff in milliseconds for retries [env: INITIAL_BACKOFF_MILLISECONDS=] [default: 100]

Timeout Options:
      --operation-timeout-milliseconds <OPERATION_TIMEOUT_MILLISECONDS>
          Overall operation timeout in milliseconds [env: OPERATION_TIMEOUT_MILLISECONDS=]
      --operation-attempt-timeout-milliseconds <OPERATION_ATTEMPT_TIMEOUT_MILLISECONDS>
          Per-attempt operation timeout in milliseconds [env: OPERATION_ATTEMPT_TIMEOUT_MILLISECONDS=]
      --connect-timeout-milliseconds <CONNECT_TIMEOUT_MILLISECONDS>
          Connection timeout in milliseconds [env: CONNECT_TIMEOUT_MILLISECONDS=]
      --read-timeout-milliseconds <READ_TIMEOUT_MILLISECONDS>
          Read timeout in milliseconds [env: READ_TIMEOUT_MILLISECONDS=]

Advanced:
      --max-keys <MAX_KEYS>
          Maximum number of objects returned in a single list object request (1-1000) [default: 1000]
      --auto-complete-shell <AUTO_COMPLETE_SHELL>
          Generate shell completions for the given shell [possible values: bash, elvish, fish, powershell, zsh]
```

</details>

## CI/CD Integration

s3ls can be used in automated pipelines for inventory, auditing, and monitoring.

### JSON logging

Enable structured JSON logs for log aggregation systems (Datadog, Splunk, CloudWatch, etc.):

```bash
s3ls --json-tracing --recursive s3://my-bucket/
```

### Quiet mode

Suppress log output for cleaner CI logs:

```bash
s3ls -qqq --recursive --json s3://my-bucket/ > inventory.jsonl
```

### Example GitHub Actions

```yaml
- name: Generate S3 inventory
  run: |
    s3ls --recursive --json s3://production-bucket/ > inventory.jsonl
    echo "Object count: $(wc -l < inventory.jsonl)"
  env:
    AWS_ACCESS_KEY_ID: ${{ secrets.AWS_ACCESS_KEY_ID }}
    AWS_SECRET_ACCESS_KEY: ${{ secrets.AWS_SECRET_ACCESS_KEY }}
    AWS_DEFAULT_REGION: us-east-1
```

## Shell completions

```bash
# Generate completions for your shell
s3ls --auto-complete-shell bash > /etc/bash_completion.d/s3ls
s3ls --auto-complete-shell zsh > ~/.zfunc/_s3ls
s3ls --auto-complete-shell fish > ~/.config/fish/completions/s3ls.fish
```

## About testing

**Primary target: Amazon S3.**

s3ls has unit tests, property-based tests (proptest), and end-to-end integration tests, all run exclusively against Amazon S3, and it is performance-tuned for Amazon S3. Since there is no official certification for S3-compatible storage, comprehensive testing across implementations is not possible.

S3-compatible storage (MinIO, Cloudflare R2, Backblaze B2, Wasabi, Ceph RGW, DigitalOcean Spaces, IBM COS, and similar) is supported on a **best-effort basis**. Such services are generally usable via `--target-endpoint-url` (and `--target-force-path-style` when path-style addressing is required; `endpoint_url` and `s3.addressing_style = path` of the AWS CLI profile are honored as well), but they are not part of the official test matrix, so behavior can differ between services and change between releases.

This is a structural consequence of building on `aws-sdk-rust`, which is generated from AWS service models and assumes Amazon S3 semantics (endpoint resolution, signing variants, response schemas). Features that depend on AWS-specific behavior may be unavailable or behave differently against non-AWS endpoints — notably S3 Express One Zone directory buckets (`--list-express-one-zone-buckets`, `ListDirectoryBuckets`), `--show-bucket-arn`, `--show-restore-status`, the checksum columns (`--show-checksum-algorithm`, `--show-checksum-type`, including CRC64NVME), `--target-accelerate`, and `--target-request-payer`. Core listing of objects, versions, and buckets, together with the filtering, sorting, and output formats built on it, is the most likely to work as documented.

Bug reports about S3-compatible storage are welcome and will be looked at on a best-effort basis, but they are lower priority than Amazon S3 issues, fixes are not guaranteed, and problems that originate in the storage service itself belong with that service's operator.

## Security assumptions

s3ls is built on a fundamental security assumption: **both the object storage system and the specific bucket you list must be trusted.**

Within this trust model, s3ls implements the security measures you would reasonably expect of a listing tool: encrypted transport (TLS/HTTPS) for requests and the metadata they return, secure handling of credentials through the standard AWS credential providers (with access keys masked in logs and credential environment-variable values hidden from `--help` output), and control-character escaping of the object keys, prefixes, and owner names returned by S3 so that a maliciously-named object cannot inject terminal escape sequences or forge rows in the output. These measures protect your credentials, and the confidentiality and integrity of the listing metadata in transit, against transport-level and accidental threats.

Unlike a synchronization or transfer tool, s3ls never downloads object data — it reads only listing metadata, via `ListObjectsV2`, `ListObjectVersions`, and `ListBuckets`. It therefore performs no object-content integrity verification: the ETag and checksum columns it can display are values **reported by** the storage endpoint and surfaced for you to inspect, not guarantees that s3ls has independently verified.

s3ls also assumes that the storage endpoint is honest and non-adversarial — that it correctly implements the S3 list APIs and returns the object keys, metadata, and checksum values it actually stores, without tampering. The output is **not** a defense against a malicious or compromised storage backend that deliberately returns a fabricated listing, forged metadata, or falsified checksums. Against such an adversarial endpoint, these guarantees do not hold.

Crucially, trust must extend to the **bucket**, not just the storage provider. Even when the object storage system itself is fully trustworthy, a bucket can still be adversarial — for example, a bucket you do not control, a shared bucket writable by others, or one whose object names, metadata, or checksums were crafted by an attacker. If you list such a bucket, the keys and metadata it serves are already untrusted at the source, and s3ls's guarantees no longer apply. A trusted storage provider hosting an untrusted bucket is, for the purposes of this security model, an untrusted source. (s3ls escapes control characters in S3-returned strings by default precisely because object names are attacker-controlled — see [Control character escaping detail](#control-character-escaping-detail) — but that hardening is not a substitute for trusting the source.)

Listing an untrusted, compromised, or non-conformant endpoint or bucket is outside s3ls's security model. Selecting a trustworthy storage provider, and ensuring that every bucket you list is one you control or trust — including its credentials, encryption, and access policies — remains your responsibility.

## Fully AI-generated (human-verified) software

Every line of source code, every test, all documentation, CI/CD configuration, and this README were generated by AI using [Claude Code](https://docs.anthropic.com/en/docs/claude-code/overview) (Anthropic).

Human engineers authored the requirements, design specifications, and s3sync reference architecture. They thoroughly reviewed and verified the design, all source code, and all tests. All features of the initial build binary have been manually tested and verified by humans. All E2E test scenarios have been thoroughly verified by humans against live AWS S3. The development followed a spec-driven process: requirements and design documents were written first, and the AI generated code to match those specifications under continuous human oversight.

### Quality verification (by AI self-assessment)

Measurements below are taken at v1.6.0 (commit `5d9a204`, 2026-12-25). The coverage figures are computed from `lcov.info` (the LCOV artifact of a `cargo llvm-cov` run on the maintainer's machine, generated 2026-12-25, after that commit; the files under `src/` and `tests/` and `Cargo.lock` are unchanged since that run). `lcov.info` carries line and function records only, so region and branch coverage are not reported, and the file does not record which test targets produced it — the figures are therefore not attributed to a specific unit/e2e combination. Everything else in the table was re-measured on the commit above (rustc 1.101.0).

| Metric                         | Value                                                         |
|--------------------------------|---------------------------------------------------------------|
| Production code                | ~18,200 lines of Rust across 41 source files in `src/`        |
| Unit tests (in `src/`)         | 648 `#[test]` / `#[tokio::test]` annotations (`cargo test --all-targets`: 647 passed, 1 ignored — a helper that another test runs in an isolated time zone) |
| Process-level CLI tests        | 15 annotations across 4 `tests/cli_*.rs` files (spawn the built binary; no AWS access needed; all 15 passed) |
| E2E integration tests          | 115 annotations across 8 `tests/e2e_*.rs` files (gated behind `--cfg e2e_test`; run only by the maintainer against live AWS) |
| Code coverage (`lcov.info`)    | 98.91% lines (116 / 10,637 missed), 98.47% functions (16 / 1,043 missed), over the 38 source files with instrumented code |
| Static analysis (clippy)       | 0 warnings (`cargo clippy --all-features`)                    |
| Formatting                     | 0 diffs (`cargo fmt --all --check`)                           |
| Supply chain (cargo-deny)      | Clean (`cargo deny -L error check`); runs per-PR in `ci.yml` and daily at 01:34 UTC in `cargo-deny.yml`; `advisories.ignore = []` |
| Code adapted from [s3sync](https://github.com/nidor1998/s3sync) | Tracing infrastructure (`src/bin/s3ls/tracing_init.rs`) and the Ctrl+C signal handler (`src/bin/s3ls/ctrl_c_handler/`) |

What these numbers do and do not show:
- They show what the measured test run exercises, not how the binary behaves under production load over time. CI asserts only the non-e2e build (unit and process-level CLI tests) on every push and PR; it neither produces nor gates on coverage.
- Coverage is a structural metric. A covered line can still be incorrect; an uncovered line can still be correct. Use it to size the test surface, not to certify behaviour.
- The e2e suite covers live-AWS paths (recursive and versioned listings, filters, sorting, display flags, bucket listing, Express One Zone, a 16K-object listing-completeness run, and UTF-8/control-character edge cases) but runs only on the maintainer's machine; CI does not exercise it, and it was not run for this update.
- The largest remaining gap is `src/storage/s3/mod.rs` (32 of 2,912 lines missed); no other file misses more than 10 lines.

The codebase is built through spec-driven development with human review at every step. Test counts and coverage will change as refinements are added.

### AI assessment of safety and correctness (by Claude, Anthropic)

<details>
<summary>Click to expand the full assessment</summary>

> Assessment date: 2026-12-25.
>
> Assessed version: 1.6.0 (tag `v1.6.0`, commit `5d9a204`). Later commits on the assessed branch change `README.md` only.
>
> **What was read.** All 41 Rust files under `src/` in full (18,235 lines, of which about 6,100 are not test code), `build.rs`, and all 13 Rust files under `tests/` (9,491 lines); also `Cargo.toml`, `deny.toml`, the `.cargo/` configuration, `Dockerfile`, `SECURITY.md`, and the 5 GitHub Actions workflows. `Cargo.lock` (338 packages) was searched, not read line by line.
>
> **What was run** (macOS 27.2.1, rustc 1.101.0):
>
> | Check | Result |
> |---|---|
> | `cargo test` | 647 unit tests and 15 process-level tests passed, 0 failed, 1 ignored (a helper that another test runs in a child process) |
> | `cargo fmt --check` | no differences |
> | `cargo clippy --all-features -- -D warnings` | no warnings |
> | `cargo deny check` (0.20.2) | advisories, bans, licenses, sources: ok |
> | Type-check of the 115 live-AWS tests | compiles; the tests were **not** run |
> | Release build against a local fake S3 server | see "Experiments" |
>
> **What this assessment cannot show.** It cannot prove that there are no bugs. The live-AWS tests need the maintainer's AWS account and were not run here. The maintainer supplied `lcov.info` as the combined coverage of the unit and live-AWS tests; the file itself does not record which tests produced it. No fuzzing, sanitizer run, formal verification, or penetration test was done. Dependencies such as the AWS SDK were not audited. An AI model wrote this assessment; it is not an independent human audit.

**Question addressed.** s3ls only lists. The ways it could harm a user are: (1) a list that is incomplete, duplicated, or wrongly filtered without an error; (2) output distorted by an unusual or hostile object name; (3) leaked credentials; (4) an exit code that does not match what happened; (5) unbounded time, memory, or requests.

#### Surface

- **S3 calls.** Non-test code makes four S3 API calls: `ListObjectsV2` (`src/storage/s3/mod.rs:93`), `ListObjectVersions` (`src/storage/s3/mod.rs:175`), `ListBuckets` (`src/bucket_lister.rs:411`), and `ListDirectoryBuckets` (`src/bucket_lister.rs:472`). It contains no S3 call that reads object contents or that writes, copies, restores, or deletes anything. The live-AWS test code does create and delete buckets and objects.
- **`unsafe`.** The four `unsafe` blocks are all in tests (`src/bin/s3ls/tracing_init.rs:99`, `:133`; `src/config/args/tests.rs:2401`, `:2439`). Non-test code has none, but the crate does not declare `#![forbid(unsafe_code)]`.
- **Target.** The prefix is used exactly as typed, without percent-decoding or `..` normalization. `?` or `#` directly after the bucket name, and unsupported ARNs, are rejected with exit code 2. An empty-string target selects bucket listing, so `s3ls "$UNSET_VARIABLE"` lists buckets instead of failing.

#### Listing completeness

- **Paging.** For object listings, a truncated page without a continuation token or key marker is an error. For object and bucket listings, a token or marker identical to the one just sent is an error. Thirteen unit tests cover these guards. Only an immediate repeat is detected.
- **Parallel listing.** Up to 64 listing tasks (default) work at once; a unit test checks that the limit is respected for the final scans. An error in any task cancels the others and fails the run.
- **Values missing from a response.** A missing `IsTruncated` is treated as the last page. An entry without a key or `LastModified` is dropped without a message; one dated outside years -9999 to 9999 is dropped with a warning. A missing size is shown as 0.
- **Filters.** `--filter-larger-size` and `--filter-mtime-after` include the boundary value; `--filter-smaller-size` and `--filter-mtime-before` exclude it. Common-prefix rows pass every filter, and delete markers pass the size and storage-class filters. A regex that fails during matching stops the run with an error. A size suffix ending in lowercase `b` means bits.
- **Sorted and streaming output.** By default, no entry is printed until the whole listing has succeeded; with `--header`, a failed run can still print the header line. With `--no-sort`, a run that fails later can leave partial output, with a non-zero exit code.
- **Changes during a listing.** A listing can consist of many requests and is not a snapshot. Objects added or deleted while it runs may or may not appear.
- **Live-AWS tests, as written.** One compares 16,082 uploaded keys with the listed keys under four configurations; it compares sets, so it would not notice duplicates. Two list 1,000 objects in pages of 10 and require exactly 1,000 output lines. Two page through object versions and delete markers and compare how often each occurs.

#### Experiments

The release build was run against a local fake S3 server written for this assessment. It imitates S3's prefix, delimiter, and paging rules; it is not Amazon S3.

**Comparison with a known answer.** The expected rows were computed separately from s3ls. Rows were counted, so both missing and duplicated rows would be detected.

| Comparison | Runs | Runs that differed |
|---|---|---|
| Full recursive listing | 720 | 0 |
| `--max-depth` 1 to 3, no folder-marker objects (keys ending in `/`) | 1,080 | 0 |
| `--max-depth` 1 to 3, with folder-marker objects | 1,080 | **47** (finding 1) |
| Random combinations of the size, time, regex, and storage-class filters | 1,500 | 0 (730 had a non-empty expected result) |
| Sorting by key, size, date, and pairs of these, with and without `--reverse` | 240 | 0 |

- The first three rows used 60 random key sets, 4 target prefixes each, page sizes of 1, 2, 7, and 1,000, and three parallelism settings. The keys included non-ASCII characters, spaces, `//`, and `..`. A third of the sets were listed with versions and delete markers. The `--summarize` totals were also correct in every run whose rows matched.
- A paged listing of 2,500 buckets returned each bucket once; with `--bucket-name-prefix`, it returned exactly the 1,000 matching buckets.

**Faulty responses.**

| Response from the server | Result |
|---|---|
| HTTP 403; HTTP 500 on every attempt; an error document sent with HTTP 200; an HTML page; an empty body; connection refused | error, exit 1 |
| HTTP 500 on every other request | retried; complete list, exit 0 |
| Connection closed before the declared length | error, exit 1 |
| Truncated page without a continuation token | error, exit 1 |
| Error on the second page | exit 1; no entry printed in the default mode, the first page's 10 entries with `--no-sort` |
| `IsTruncated` missing on a truncated page | **partial list, exit 0** |
| Entry without a key or `LastModified` | **that entry missing, exit 0** |
| XML cut off, but the HTTP message itself complete | **depends on the position**: of 472 cut positions in a 3-object response, 230 gave a list with missing entries and exit 0 |
| Two continuation tokens repeated alternately | kept sending requests until stopped |
| No answer at all | still waiting after 20 seconds; with `--read-timeout-milliseconds 1500` or `--operation-timeout-milliseconds 1500` (and one attempt), exit 1 after 1.6 seconds |

**Unusual keys.** Keys containing spaces, tab, newline, carriage return, U+007F, U+0085, U+009B, and U+202E were returned unchanged in JSON. If the response contained U+0001 or U+FFFE as raw characters, or invalid UTF-8, the whole listing failed with exit 1. The same two characters written as XML character references were accepted.

**Early-closed pipe.** With a reader that closed after the first bytes, all eight tested modes (five for 20,000 objects, three for 2,500 buckets) exited 0 with nothing on stderr.

#### Output integrity

- In text output, characters `0x00`–`0x1f` and `0x7f` in keys, prefixes, owner fields, and bucket names are replaced with `\xNN` (`src/display/mod.rs:78`), so a key containing a newline cannot create a false row. `--raw-output` turns this off.
- JSON output is one `serde_json`-encoded object per line. Keys are preserved exactly unless `--show-relative-path` is given.
- Not escaped in text output: ETag, version ID, storage class, checksum columns, restore expiry, bucket region, and bucket ARN. U+0080–U+009F and Unicode direction characters such as U+202E are not escaped in any output format, so a key can look different on some terminals from what it is.
- With a storage-class column, text output shows a missing storage class as `STANDARD`; JSON omits the field.

#### Credential handling

- The secret key and session token are redacted in s3ls's own debug output; a run with `-vvv` printed neither. The access key ID is shown with its first and last four characters, so an 8-character ID would be fully visible. `--help` does not show the credential variables' values (tested). `AccessKeys` is zeroized when dropped.
- A secret typed on the command line can be visible to other users of the same machine. The argument struct `CLIArgs` holds secrets as plain strings with an unredacted `Debug`; the binary does not print it, but a program using s3ls as a library could.
- `--target-endpoint-url` accepts `http://`, which is unencrypted.

#### Operational semantics

- **Exit codes.** 0: finished, or the reader closed the pipe early. 1: runtime error. 2: argument error. 130: Ctrl+C during object listing (tested on Unix for three listing types). Bucket listing installs no Ctrl+C handler; the operating system ends the process.
- **`-qq`** hides error messages as well; a failed run then shows only its exit code (confirmed by running it).
- **Environment variables.** Since version 1.6.0, options that select, filter, sort, or format the list are not read from environment variables. If one of the 36 variables that are no longer read is set, s3ls exits with code 2 and names it. This was confirmed with `STORAGE_CLASS`; unit tests check every name on the list. Some of these names are generic, such as `JSON` and `SORT`, so a variable set for another tool can stop s3ls from starting. Connection, performance, logging, retry, and timeout options are still read from the environment.
- **Configuration files.** Before version 1.6.0, `--aws-config-file` was ignored without `--target-profile`, so a different storage could be listed than intended. In 1.6.0, a run with a custom file and no profile used the endpoint in that file.
- **Time and memory.** s3ls sets no timeout of its own unless one is given, and makes up to 10 attempts per request. In the default sorted mode, all entries are held in memory; `--no-sort` uses bounded queues.
- **Panics.** Non-test code has 12 `unwrap`/`expect` calls. From reading them, none can be triggered by data returned by S3. A panic in a release build aborts the process.

#### Supply chain and CI

- `Cargo.lock` resolves aws-sdk-s3 1.166.0, tokio 1.55.0, and rustls 0.23.49, and contains no `openssl-sys`. `deny.toml` ignores no advisories and rejects unknown sources.
- CI builds and tests 7 targets on Linux, Windows, and macOS, and runs `cargo fmt`, `cargo clippy`, and `cargo deny`. Release builds use `--locked` and carry build-provenance attestations.
- CI does not run the live-AWS tests or measure coverage; both depend on the maintainer. The CI test jobs and the `Dockerfile` do not use `--locked`. All but one of the referenced actions are pinned by version tag, not by commit hash.

#### Coverage measurement

`lcov.info` is dated 2026-12-25, after the last change to the source, tests, and `Cargo.lock`.

| Measure | Executed | Total | Rate |
|---|---|---|---|
| Lines (file summaries) | 10,521 | 10,637 | 98.91% |
| Functions (file summaries) | 1,027 | 1,043 | 98.47% |
| Non-test lines only (computed here from per-line records) | 3,171 | 3,216 | 98.60% |

- The first two rows include test code inside `src/`. The per-line records (10,151 lines, 58 not executed) do not add up to the file summaries; the summaries give the lower rate of executed lines.
- Of the 45 non-test lines not executed, more than half belong to log messages. The others include the broken-pipe branches in `src/bin/s3ls/main.rs` and write-error handling for stderr and the completion script.
- The file has no branch data. Coverage shows that a line ran, not that its result was checked.

#### Findings

No case was found in which a full listing (without `--max-depth`) of well-formed S3 responses was incomplete, duplicated, or wrong. No code that changes S3 data was found, and no secret was found in the program's own output. The following problems and limits were found:

1. **`--max-depth` treats folder-marker objects inconsistently.** For a bucket holding `foo/`, `foo/a`, and `empty/`, `--recursive --max-depth 1 --summarize` reported 0 objects by default and 2 objects with `--max-parallel-listings 1`; the second run printed `foo/` both as an object and as a prefix. Both exited 0. In all 47 differing runs, the only difference was a folder marker at the depth limit shown as an object, in addition to or instead of the prefix row. By default, this affects depths of 4 or more; S3 Express One Zone buckets, which are listed sequentially by default, are affected at any depth. Listings without `--max-depth` are not affected.
2. **Some malformed responses give a partial list with exit 0**: a missing `IsTruncated`, XML cut off inside a complete HTTP message, and entries without a key or date. This needs a faulty service or proxy; a connection dropped in the middle of a response was detected.
3. **A response containing a character that XML forbids can make the whole listing fail.** The failure is reported with exit 1. s3ls does not request S3's `encoding-type=url` option, which exists for such keys. This was seen with the fake server and was not tested on Amazon S3.
4. **An empty target lists buckets, and `-qq` hides errors.** Both can hide a mistake in a script.
5. **Without a timeout option, a server that accepts a connection and never answers can keep s3ls waiting**, and a server that alternates between continuation tokens can keep it running, until it is interrupted.
6. **Some text columns and Unicode control characters are not escaped.**
7. **Some live-AWS tests prove less than their names suggest.** The two broken-pipe tests check the exit code of `head`, not of s3ls. Four S3 Express One Zone tests pass without testing anything if the bucket cannot be created. The restore-status tests use only objects that were never restored. The request-payer test runs as the bucket owner.
8. **Features without a live-AWS test.** No live-AWS test uses an access point ARN or a custom endpoint. Unit tests cover how these inputs are interpreted. The repository contains no test against an actual S3-compatible service other than Amazon S3.

#### Is the software reliable?

For readers who are not software engineers:

- **Can it delete or change my data?** No. Every source file was read, and the program contains no instruction that changes anything in S3. It only asks for lists.
- **Will the list be complete and correct?** For an ordinary full listing on Amazon S3, the evidence says yes. If a request fails, the program reports an error instead of presenting a short list as complete. The exceptions found need special conditions: the `--max-depth` option used with "folder" objects, or a service that sends damaged answers.
- **Can it leak my password or keys?** Its own messages hide the secret parts. Do not type a secret key directly into the command, because other users of the same computer may be able to see it.
- **How do I know that it worked?** Check the exit code, the number a program returns when it ends. 0 means that it finished, or that the program reading its output stopped early. Any other number means that the list must not be treated as complete.
- **It was written by AI. Does that matter?** This assessment judged what the code does, not who wrote it. Being written by AI is neither evidence that it is wrong nor evidence that it is right. Anyone can read the code and repeat the local tests. An independent human audit is not part of the evidence here.
- **What remains unknown?** Whether there are bugs that nobody has found. Reading and testing cannot rule that out, for this or any similar software.

#### Conclusion: can s3ls be relied on?

**Yes, for its intended purpose: listing buckets and objects on Amazon S3.** It contains no function that could change or delete the data it lists, and no wrong result was found for an ordinary full listing. This is a judgment from the evidence above, not a guarantee.

**Rely on it under these conditions:**

- Check the exit code in scripts.
- Use `--json` when another program reads the output.
- Do not depend on object counts from `--max-depth` if the bucket contains folder-marker objects.
- Set a timeout option for unattended runs.

**Do not rely on it alone** when an error would be costly, for example when deciding what to delete or proving that a backup is complete. Confirm the result by a second, independent method. Treat results from services other than Amazon S3 as unverified.

**Rating: 8 out of 10.**

The scale is this assessment's own judgment, not a measurement: 10 would mean no known defect together with independent human verification, and 5 would mean that ordinary results need to be double-checked.

- **Supporting the rating:** no ability to modify S3; exact results in all 720 full-listing, 1,500 filter, and 240 sorting comparisons; failed requests reported as errors; all local tests passing; 98.60% of non-test lines executed.
- **Points deducted:** one for behavior that can mislead or stall without an error (findings 1, 2, 4, and 5); one for limits of the evidence (live-AWS tests not run in CI or for this assessment, findings 7 and 8, and no independent human audit).

</details>

### AI assessment of safety and correctness (by Codex)

<details>
<summary>Click to expand the full assessment</summary>

#### What s3ls reads and what it can verify

The review covered all 55 Rust files in s3ls 1.6.0 at `d4157a2`, including `build.rs`, all 41 files under `src/` and all 13 under `tests/`. It also covered the build configuration, Dockerfile and workflows. The review did not audit third-party dependency source or published binaries.

[Bucket listings](src/bucket_lister.rs#L402) use `ListBuckets` or `ListDirectoryBuckets`. [Object listings](src/storage/s3/mod.rs#L75) use `ListObjectsV2` or `ListObjectVersions`. These commands leave stored objects unchanged and never download their contents. **Matching names and sizes cannot establish that two files contain the same data.** The service supplies the ETag and checksum information that s3ls displays.

The [credential formatter](src/types/mod.rs#L68) hides the secret key and session token. For access key IDs of eight or more characters it shows the first and last four. Debug logs can include object names, and [custom endpoints](src/config/args/value_parser/url.rs) can use plain HTTP. Use a trusted HTTPS endpoint and treat logs as sensitive.

#### What the checks established

On macOS (Apple silicon) with Rust 1.101.0, `cargo test --all-features --locked --offline` passed **647 unit tests and 15 command-line tests**, with zero failures. The one test marked ignored is a daylight-saving-time helper that its parent test runs in a separate process. The [live AWS suite](tests/README.md) contains 115 tests across eight files. It was reviewed but not rerun because it creates and deletes AWS resources.

Separate checks ran the compiled command against a local server simulating S3 responses.

| Check | Observed result |
|---|---|
| Recursive listing of [16,082 test names](tests/e2e_large_listing.rs) with `--max-keys 250` and `--max-parallel-listings` set to 1 or 8, with and without sorting | All four runs returned each name exactly once, matched every assigned size and totaled 803,203 bytes. Both sorted runs matched the expected key order. |
| Two pages of version history | The second request carried both markers. The summary counted one object version and one delete marker separately. |
| Missing or immediately repeated continuation token on a truncated object page | Both sequential and parallel listing exited with code 1. When the second page lacked a token, `--no-sort` had already printed rows. |
| Reader closed the output pipe | Both bucket and object listings exited with code 0 even though the reader received no rows. |

#### When a successful listing can mislead

- **The same depth limit gave different counts.** The simulated bucket contained a zero-byte object named `logs/` and a file named `logs/a`. With `--recursive --max-depth 1 --summarize`, [sequential listing](src/storage/s3/mod.rs#L406) (`--max-parallel-listings 1`) counted `logs/` as an object and also showed it as a folder. [Parallel listing](src/storage/s3/mod.rs#L730) (the default limit of 64) stopped at the folder and counted zero objects. Without the depth limit, both runs counted two.
- **Incomplete metadata can change totals.** In a simulated response, [s3ls skipped](src/storage/s3/mod.rs#L1014) an object missing its modification time and reported zero bytes for missing or negative sizes. The command exited with code 0.
- **Two names can look identical.** In `--one` output, a tab and the literal text `\x09` produced the same [displayed text](src/display/mod.rs#L78). Parsing `--json` preserved the distinction.

The [summary](src/display/mod.rs#L174) counts objects after filtering and excludes folder prefixes. With `--all-versions`, each listed version counts separately. [Default sorting](src/aggregate.rs#L76) holds all matching entries in memory. `--no-sort` streams entries as they arrive, so discard any partial output if the command fails.

#### Test coverage

The supplied `lcov.info` combines unit and end-to-end coverage for 38 files under `src/`. It includes test code and provides neither separate rates for the two suites nor branch coverage.

| Measurement | Executed / reported | Coverage |
|---|---:|---:|
| Lines, summed file counters (`LH/LF`) | 10,521 / 10,637 | 98.91% |
| Functions, summed file counters (`FNH/FNF`) | 1,027 / 1,043 | 98.47% |
| Individual line records (`DA`) after excluding `#[cfg(test)]` code and `src/test_util.rs` | 3,171 / 3,216 | 98.60% |

The file counters and individual records differ. Before exclusions, 10,093 of 10,151 line records and 1,333 of 1,513 function records had hits. The last row is a separate calculation. Coverage measures which code ran. It cannot tell how often a listing will be correct.

#### Conclusion: can s3ls be relied on?

**Yes, for routine browsing of a trusted bucket.** I rate s3ls **8/10 for routine listing**. All four large local checks reproduced every expected name and size. I would still cross-check any count that matters because both the depth-limit example and the incomplete metadata example produced different totals without reporting an error.

**Before deleting originals or declaring a backup complete, verify the contents independently.** For an inventory, use `--recursive --json` without filters, depth limits or relative paths. Read the entire output and check the exit code. Compare full names and sizes against an independent record. If history matters, add `--all-versions` and compare version IDs and delete markers.

</details>

### AI assessment of safety and correctness (by Gemini)

<details>
<summary>Click to expand the full assessment</summary>

> Assessment date: 2026-12-25.
>
> Assessed version: 1.6.0 (branch `main`, HEAD `f7c9752`; tag `v1.6.0` at commit `5d9a204`; commits `d4157a2` and `f7c9752` modify `README.md` only, so all files under `src/`, `tests/`, `build.rs`, `Cargo.toml`, and `Cargo.lock` are unchanged since `v1.6.0`).
>
> Method and scope of evidence: written from scratch for v1.6.0 without carrying forward unverified claims. Read in full: all 41 Rust files under `src/` (18,235 lines total: 6,132 non-test production lines and 12,103 in-file unit test and `#[cfg(test)]` helper lines), `build.rs` (8 lines), all 13 Rust files under `tests/` (9,491 lines) plus `tests/README.md` (41 lines), `Cargo.toml`, `deny.toml`, `.cargo/config.toml`, `.cargo/min-publish-age.toml`, `Dockerfile`, `SECURITY.md`, `CHANGELOG.md`, `test_data/test_config/{config,config_with_default_services,credentials}`, and all 5 workflow files under `.github/workflows/`. `Cargo.lock` (338 packages) and `lcov.info` (38 file records; no `lcov.report` file is present in the repository) were parsed programmatically.
>
> Commands executed on macOS 27.2.1 with `rustc 1.101.0` / `cargo 1.101.0`:
> - `cargo test --all-targets --locked --offline`: **662 passed, 0 failed, 1 ignored** (634 library unit tests passed + 1 ignored child-process helper `local_offset_honors_dst_child` invoked by `local_offset_honors_dst_in_isolated_tz`; 13 binary unit tests passed; 15 process-level CLI tests passed across `tests/cli_broken_pipe.rs` (2), `tests/cli_invalid_target.rs` (2), `tests/cli_removed_env.rs` (7), and `tests/cli_sigint_exit_code.rs` (4); the 8 `tests/e2e_*.rs` targets compile to 0 tests without `--cfg e2e_test`).
> - `RUSTFLAGS='--cfg e2e_test' cargo test --test 'e2e_*' --no-run --locked --offline`: compiled all 8 E2E test binaries (115 test annotations) with 0 errors.
> - `cargo fmt --all --check`: 0 diffs.
> - `cargo clippy --all-features --locked --offline -- -D warnings`: 0 warnings. `cargo clippy --all-features --all-targets --locked --offline`: 2 style warnings in unit tests (`src/display/aligned.rs:154`, `src/display/tsv.rs:540`). With `RUSTFLAGS='--cfg e2e_test'`, 2 additional style warnings appear in E2E tests (`tests/e2e_display.rs:2072`, `tests/e2e_display.rs:2468`) — 4 total, all in test code.
> - `cargo deny --offline -L error check` (`cargo-deny 0.20.2`): `advisories ok, bans ok, licenses ok, sources ok`.
> - Local behavioral verification against a mock HTTP/1.1 S3 server using the compiled v1.6.0 release binary `target/release/s3ls` (plus `target/debug/s3ls` for the debug-mode integer overflow check; results detailed below).
>
> Limits of the evidence: source inspection and tests cannot prove the absence of bugs. No fuzzing, sanitizer runs, Miri, formal verification, or penetration testing were performed. The 115 live-AWS E2E tests were read and type-checked, not executed against AWS; the only repository artifact indicating that those code paths executed is `lcov.info` (timestamped 2026-12-25 08:55:18 local time, after commit `5d9a204`). No non-Amazon S3-compatible server (MinIO, Ceph, R2, etc.) was tested. Third-party dependencies in `Cargo.lock` were checked for resolved versions and offline RustSec advisories, not audited at source level. This assessment was produced by an AI model and is not an independent human audit.

**Failure modes examined.** Because `s3ls` is a listing-only CLI, its potential harms are: (1) modifying or deleting data, (2) returning a silently incomplete, duplicated, or mismatched listing that downstream scripts rely on, (3) allowing untrusted S3 keys or metadata to inject fake rows or terminal control sequences, (4) exposing AWS credentials, (5) returning misleading exit codes or unexpected stdout on failure, and (6) unbounded resource or API consumption.

#### Surface and read-only boundary

- **S3 API calls:** Non-test code under `src/` invokes exactly four read-only S3 listing operations: `ListObjectsV2` (`src/storage/s3/mod.rs:93`), `ListObjectVersions` (`src/storage/s3/mod.rs:175`), `ListBuckets` (`src/bucket_lister.rs:411`), and `ListDirectoryBuckets` (`src/bucket_lister.rs:472`). No object-read (`GetObject`/`HeadObject`), write, delete, copy, restore, or bucket-mutation call exists anywhere in `src/`. Mutating SDK calls (`CreateBucket`, `DeleteBucket`, `PutBucketVersioning`, `PutObject`, `DeleteObject`, `DeleteObjects`) exist solely in the E2E fixture harness `tests/common/mod.rs`.
- **Host side effects:** Non-test code writes listing output to stdout and logs to stderr. It does not write files, mutate environment variables, spawn child processes, or open network connections outside the AWS SDK client.
- **Unsafe code:** Zero `unsafe` blocks exist in non-test production code. All 4 `unsafe` blocks in the repository are test-only `std::env::{set_var, remove_var}` calls inside `rusty_fork_test!` child processes (`src/bin/s3ls/tracing_init.rs:99, 133`; `src/config/args/tests.rs:2401, 2439`). The crate does not declare `#![forbid(unsafe_code)]`, so this relies on review rather than compiler enforcement.
- **Panic surface:** Non-test code contains zero `panic!`, `unreachable!`, `unimplemented!`, or `todo!` macros and 12 `.unwrap()`/`.expect()` sites: 2 on non-empty column vectors (`src/bucket_lister.rs:114, 173`), 5 on `serde_json::to_string` over `serde_json::Map<String, Value>` (`src/bucket_lister.rs:388`; `src/display/json.rs:24, 106, 146, 170`), 2 re-parsing CLI values already validated by clap `value_parser` (`src/config/args/mod.rs:592`; `src/config/args/value_parser/human_bytes.rs:16`), 1 building a static `ServiceConfigKey` (`src/storage/s3/client_builder.rs:323`), and 2 acquiring permits from a semaphore that is never closed (`src/storage/s3/mod.rs:466, 766`). None of these 12 sites is reachable from S3 response data. Release profiles set `panic = "abort"`. One unchecked arithmetic overflow site exists in summary totals and is documented under "Findings".
- **CLI target, ARN, and mode validation:** Bucket-listing mode rejects 19 object-only flags and object-listing mode rejects 3 bucket-only flags (`src/config/args/mod.rs:723-800`). Target prefixes after `s3://<bucket>/` are used literally without percent-decoding or `.`/`..` normalization; `?` or `#` directly after the bucket name and unsupported ARNs are rejected with exit code 2 (`src/types/mod.rs:113-175, 211-285`; `src/config/args/mod.rs:39-65`). Access point ARNs are supported for general-purpose S3 (including Multi-Region Access Points), S3 Object Lambda, S3 on Outposts, and S3 Express One Zone directory buckets (`--xa-s3`). For Express One Zone access point ARNs, `s3ls` checks that the account field is non-empty ASCII digits, discards the account ID, sends only the access point name to S3, and sets the client region from the ARN — rejecting a conflicting `--target-region` with exit code 2 (confirmed locally on the release binary; `src/config/args/mod.rs:628-635`). An empty-string target (`s3ls ""`) is accepted and enters bucket-listing mode (confirmed locally; `src/config/args/mod.rs:40-42, 577-587`).

#### Listing completeness and accuracy

- **Full recursive listing verification (confirmed locally):** Against a 502-object multi-level fixture (including non-ASCII keys) paginated with `--max-keys 17`, parallel sorted, sequential sorted (`--max-parallel-listings 1`), and streaming (`--no-sort`) runs of the release binary all returned the exact 502 keys and total size (237,356 bytes) with exit code 0.
- **Pagination loop guards:** Object and version pagination loops (`list_sequential`, `list_with_parallel`) return an error if a truncated page lacks `NextContinuationToken` or `NextKeyMarker`, or if consecutive pages return the exact same token or `(key_marker, version_id_marker)` pair (`src/storage/s3/mod.rs:544-590, 677-721`). Bucket listing loops (`list_general_buckets`, `list_directory_buckets`) stop on an empty token and error on consecutive identical tokens (`src/bucket_lister.rs:448-460, 498-510`). Because only consecutive tokens are compared, a non-conforming endpoint cycling across two or more distinct tokens loops until interrupted (confirmed locally: an endpoint alternating `tok-a`/`tok-b` served 10,187 pages in 1.5 s without terminating).
- **Bucket `MaxBuckets` and custom endpoint detection:** `list_buckets` loads the SDK config once (`create_client_with_endpoint_url`) and omits `MaxBuckets` for custom endpoints unless the host matches an Amazon S3 service hostname under an AWS partition DNS suffix (`src/bucket_lister.rs:190-273`; confirmed locally that `ListBuckets` against `http://127.0.0.1` sent `x-id=ListBuckets` without `max-buckets`).
- **Non-conforming response handling (confirmed locally on the release binary where noted):**
  - A missing `IsTruncated` element defaults to `false` (`src/storage/s3/mod.rs:149, 241`). Confirmed locally: a page omitting `IsTruncated` while carrying `NextContinuationToken` returned a partial list (1 line) with exit 0 and empty stderr.
  - Truncated XML inside an HTTP 200 response whose declared `Content-Length` is complete: confirmed locally against a 2-object body cut off between `<Contents>` elements, after `<Key>`, or mid-tag (`<Key>sec`) without closing `</ListBucketResult>` — the AWS SDK XML parser returned only the first object with exit 0 and empty stderr. Cutting inside `<LastModified>` triggered a timestamp parse error and exited 1.
  - Entries missing `Key` or `LastModified` are silently skipped without a log message (`src/storage/s3/mod.rs:1015-1017, 1058-1061, 1109-1111`; confirmed locally: objects lacking `Key` or `LastModified` were dropped with exit 0 and empty stderr).
  - Entries with `LastModified` outside years `-9999..=9999` log `tracing::warn!` and are dropped (`src/storage/s3/mod.rs:956-980`); out-of-range `RestoreExpiryDate` or bucket `CreationDate` log a warning and omit the timestamp (`src/storage/s3/mod.rs:986-1011`; `src/bucket_lister.rs:12-26`).
  - Missing or negative object sizes clamp to `0` (confirmed locally for `Size = -5`); missing version IDs default to `"null"`; missing `IsLatest` defaults to `false` (`src/storage/s3/mod.rs:1016, 1059-1063, 1110-1112`).
  - Characters forbidden by XML 1.0 (such as `U+FFFE`): confirmed locally to fail the entire listing with exit 1 because `s3ls` does not request `encoding-type=url` from S3.
  - Transient HTTP 500 error followed by HTTP 200: confirmed locally that the SDK retried on attempt 2 and returned the complete list with exit 0.
- **Parallel listing concurrency and error propagation:** Recursive listing discovers sub-prefixes with delimiter `"/"` up to `--max-parallel-listing-max-depth` (default 2) and falls back to sequential delimiter-free listing beyond that depth (`src/storage/s3/mod.rs:628-634`). Express One Zone directory buckets (`--x-s3`) and Express One Zone access points (`--xa-s3`) default to sequential listing unless `--allow-parallel-listings-in-express-one-zone` is passed (`src/storage/s3/mod.rs:299-302, 449-453`). The worker semaphore permit (`--max-parallel-listings`, default 64) is released before awaiting children and held across leaf sequential scans; a unit test verifies peak concurrency does not exceed the limit (`src/storage/s3/mod.rs:2341-2462`). Any sub-task error or panic cancels the shared `CancellationToken`, drops the `JoinSet`, and returns an error (`src/storage/s3/mod.rs:780-792`). `ObjectLister` drops its intermediate receiver before awaiting the storage task to prevent channel-full deadlocks (`src/lister.rs:74`), and `ListingPipeline::join_stages` propagates errors and panics from all three stages (`src/pipeline.rs:80-127`).
- **`--max-depth` divergence on directory-marker objects (confirmed locally):** Against a bucket containing `top.txt` (10 bytes), a zero-byte directory-marker object `dir/`, and `dir/file.txt` (20 bytes), `s3ls -r --max-depth 1 --json --summarize` produced different results depending on parallelism, with both runs exiting 0:
  - Default parallel mode (`--max-parallel-listings 64`): emitted `{"Prefix":"dir/"}`, `top.txt`, and `TotalObjects: 1`. At depth 0 with `delimiter = "/"`, S3 folds `dir/` into `CommonPrefixes`, and `list_with_parallel` stops at `depth + 1 >= max_depth` without recursing into `dir/` (`src/storage/s3/mod.rs:730-748`).
  - Sequential mode (`--max-parallel-listings 1`, also used by default for Express One Zone buckets and access points): emitted `dir/` (as an object), `{"Prefix":"dir/"}`, `top.txt`, and `TotalObjects: 2`, because `key_depth` strips a trailing `/` and classifies `dir/` at depth 1 while `dir/file.txt` synthesizes `CommonPrefix("dir/")` (`src/storage/s3/mod.rs:373-419`).
  - Without `--max-depth`, both modes returned all 3 objects identically (`TotalObjects: 3`, `TotalSize: 30`).
- **Filtering semantics:** `FilterChain` evaluates filters with logical AND (`src/filters/mod.rs:35-46`). `CommonPrefix` entries bypass all filters. Delete markers bypass size and storage-class filters and are evaluated by regex and mtime filters. Boundaries are `>=` for `--filter-larger-size` and `--filter-mtime-after`, and strict `<` for `--filter-smaller-size` and `--filter-mtime-before`. Absent `StorageClass` is treated as `"STANDARD"`. Runtime `fancy-regex` errors (e.g., backtracking limit exhaustion) fail closed: they cancel the pipeline and exit 1 (`src/filters/include_regex.rs:31-48`, `exclude_regex.rs:31-48`; `src/lister.rs:62-66`). Size filter suffixes ending in lowercase `b` mean bits (`8mb` = 1,000,000 bytes), as documented in `--help` (`src/config/args/mod.rs:197, 206`).
- **Sorting, streaming, and concurrent bucket mutations:** Default mode buffers all matched entries in memory and runs a stable sort (`slice::sort_by`, or `rayon::par_sort_by` at `>= 1,000,000` entries by default; `src/aggregate.rs:144-169`). `--no-sort` streams entries through bounded channels (default 200,000 entries), so a mid-listing failure can leave partial rows on stdout before exiting 1. Because listing issues multiple API requests, it is not a point-in-time snapshot of a bucket undergoing concurrent writes or deletes.

#### Output integrity

- **Control-character escaping:** In text modes (default aligned, `--tsv`, `-1`/`--one`), `escape_control_chars` (`src/display/mod.rs:78-99`) replaces ASCII C0 control bytes (`0x00`–`0x1f`) and DEL (`0x7f`) with `\xNN` on object keys, common prefixes, owner display names, owner IDs, and bucket names while preserving multi-byte UTF-8. `--raw-output` disables escaping and conflicts with `--json`. JSON mode serializes via `serde_json` (one object per line) and preserves exact key bytes without line injection.
- **Unescaped text metadata fields and Unicode controls:** Text output does not pass `ETag`, `VersionId`, `StorageClass`, `ChecksumAlgorithm`, `ChecksumType`, `RestoreExpiryDate` (`src/display/columns.rs:123-201, 250-253`), `BucketRegion`, or `BucketArn` (`src/bucket_lister.rs:68, 90`) through `escape_control_chars`. Confirmed locally: a newline inside an `ETag` from a non-conforming endpoint split a single `--tsv` record across two lines, whereas `--json` kept it on one line. Additionally, `escape_control_chars` does not escape Unicode C1 control characters (`U+0080`–`U+009F`) or bidirectional formatting characters (e.g., `U+202E`, confirmed locally), which Amazon S3 allows in keys and which can alter terminal rendering.
- **Ambiguous output names (confirmed locally):**
  - Because `escape_control_chars` maps a tab (`0x09`) to `\x09` without escaping literal backslashes, two distinct keys (`"a\tb"` and `"a\\x09b"`) both printed as `a\x09b` in `-1` text mode (`--json` preserved the distinction).
  - Under `--show-relative-path`, when the target prefix does not end in `/`, `format_key_display` strips the prefix and then one leading `/` (`src/display/mod.rs:143-167`). Confirmed locally: listing `s3://rel-b/data` containing `data/x` and `datax` with `--show-relative-path --json` emitted `"Key":"x"` for both objects.

#### Credential handling

- **In-memory clearing and redaction:** `AccessKeys` derives `Zeroize` and `ZeroizeOnDrop` (`src/types/mod.rs:46-51`). Its `Debug` implementation masks `access_key` to the first and last 4 characters (fully redacting keys shorter than 8 characters) and completely redacts `secret_access_key` and `session_token` (`src/types/mod.rs:68-91`). The trace-level configuration log (`src/bin/s3ls/main.rs:37`) formats `Config` through this redacting `Debug`. `--target-access-key`, `--target-secret-access-key`, and `--target-session-token` set `hide_env_values = true`, verified by a forked unit test (`src/config/args/tests.rs:2395-2432`). `--target-no-sign-request` disables credential loading and request signing (`src/storage/s3/client_builder.rs:215-218`).
- **Remaining exposure paths:** (1) Passing secrets via CLI flags exposes them in the OS process list; AWS profiles or environment variables avoid this. (2) `CLIArgs` (`src/config/args/mod.rs:116, 438-446`) stores secrets as plain `Option<String>` fields with derived unredacted `Debug` (the binary never logs `CLIArgs` and drops it during startup conversion to `Config`, though its heap buffer is not zeroized on drop). (3) The AWS SDK holds its own copy of credentials in memory outside `AccessKeys`. (4) `--target-endpoint-url` accepts plaintext `http://` (`src/config/args/value_parser/url.rs:5-11`). (5) `-vv`/`-vvv` logs bucket names, prefixes, keys, and pagination tokens to stderr.

#### Operational semantics

- **Exit codes:** 0 on completion or `BrokenPipe`; 1 on S3/listing errors; 2 on CLI argument/URI validation errors or when a removed environment variable is set; 130 on Ctrl+C during object or version listing (`src/bin/s3ls/main.rs:21, 61-74, 87-144`).
- **Environment-variable hardening (changed in v1.6.0):** Only 27 of 67 `CLIArgs` fields read from environment variables — strictly those in AWS Configuration (11, excluding `--aws-config-file` and `--aws-shared-credentials-file`, which the AWS SDK reads itself), Performance (6), Tracing/Logging (4), Retry Options (2), and Timeout Options (4), enforced by unit test `only_options_of_allowed_categories_are_read_from_env` (`src/config/args/tests.rs:2456-2484`). All 36 removed variables (`REMOVED_ENV_VARS`, `src/config/args/removed_env.rs:10-50`, covering both the 7 generic variables stopped in v1.5.0 and the 29 listing/filtering/sorting/display/advanced variables stopped in v1.6.0) now fail closed with exit code 2 regardless of value, even when the corresponding CLI option is passed, without printing the variable values to stderr (`--auto-complete-shell` skips this check; `src/config/args/mod.rs:702-705`). Verified by 7 process-level CLI tests (`tests/cli_removed_env.rs`) and confirmed locally on the release binary (`STORAGE_CLASS=GLACIER JSON=true FILTER_EXCLUDE_REGEX=my-secret-regex` exited 2 with empty stdout and did not echo `my-secret-regex`).
- **Custom AWS config/credentials files without `--target-profile` (fixed in v1.6.0):** `ClientConfig::build_sdk_config_loader` now wires `--aws-config-file` and `--aws-shared-credentials-file` via `config_loader.profile_files(...)` across all credential modes (`FromEnvironment`, `NoSign`, `Credentials`, `Profile`; `src/storage/s3/client_builder.rs:132-137, 228-257`). Verified by unit tests (`src/storage/s3/client_builder.rs:752-842`) and confirmed locally on the release binary (a custom config/credentials pair with `[default]` `services` endpoint, region, and `s3.addressing_style = path` listed successfully without `--target-profile`).
- **Ctrl+C (SIGINT) handling:** For object and version listing, the Ctrl+C handler sets an atomic flag (`SeqCst`) before cancelling the token (`src/bin/s3ls/ctrl_c_handler/mod.rs:33-34`) and `main.rs` exits 130 (`src/bin/s3ls/main.rs:116-120`), racing cancellation against both rate-limit waits and in-flight HTTP requests (`src/storage/s3/mod.rs:309-356`). Verified by 3 Unix-only process tests (`tests/cli_sigint_exit_code.rs`). Limits: Ctrl+C does not interrupt an in-progress sort or blocked stdout write; bucket-listing mode installs no Ctrl+C handler and relies on default OS termination (`src/bin/s3ls/main.rs:87-100`); `SIGTERM` is unhandled.
- **Broken pipe (`EPIPE`):** Verified locally on the release binary against 20,000 objects (sorted, `--no-sort`, `--json`) and 5,000 buckets while closing stdout after the first line: `s3ls` exited 0 with empty stderr in all 4 cases.
- **`--header` on failed object listing (confirmed locally):** `DisplayWriter::run` writes the header before waiting on the entry channel (`src/display_writer.rs:43-47`). Against HTTP 403, `s3ls s3://err403/ --header` printed `DATE                       SIZE            KEY` to stdout before exiting 1. Bucket-listing mode fetches all buckets first and printed empty stdout on HTTP 403.
- **Quiet mode, timeouts, and rate limits:** `-qq` disables tracing (`src/config/args/mod.rs:685-695`), suppressing stderr error messages while preserving exit code 1 (confirmed locally). No operation, attempt, connect, or read timeout is configured by default (`src/storage/s3/client_builder.rs:268-297`); default retries are 10 attempts with 100 ms initial backoff. `--rate-limit-api` selects an exact divisor of 1,000 ms (`src/storage/s3/mod.rs:920-936`), unit-tested across `10..=65_535` rps.

#### Supply chain and CI

- **Dependencies and TLS:** `Cargo.lock` resolves 338 packages, including `aws-sdk-s3 1.166.0`, `aws-config 1.15.0`, `tokio 1.55.0`, `rustls 0.23.49`, `aws-lc-rs 1.20.0`, `serde_json 1.0.157`, `fancy-regex 0.21.0`, `time 0.3.55`, `ecdsa 0.17.1`, `zeroize 1.9.2`, and `rayon 1.12.0`. Zero `openssl`, `openssl-sys`, or `native-tls` crates appear in `Cargo.lock`. `deny.toml` sets `advisories.ignore = []`, bans `openssl-sys`, and denies unknown registries and git sources. `.cargo/min-publish-age.toml` sets `global-min-publish-age = "3 days"`.
- **CI/CD workflows:** `.github/workflows/ci.yml` builds and runs `cargo test` across 7 targets (Linux x86_64/aarch64 gnu and musl, Windows x86_64/aarch64 msvc, macOS aarch64), plus `cargo fmt --all --check`, `cargo clippy -- -D warnings`, and `cargo deny -L error check`. `.github/workflows/cargo-deny.yml` runs `cargo deny` daily; `.github/workflows/rust-clippy.yml` uploads SARIF weekly (`continue-on-error: true`). `.github/workflows/cd.yml` builds release artifacts with `--locked`, writes SHA-256 checksums, attaches `actions/attest-build-provenance@v4`, and publishes to crates.io via OIDC (`rust-lang/crates-io-auth-action@v1`) with `--locked`.
- **CI gaps:** CI does not run the 115 live-AWS E2E tests, does not produce or gate on coverage, does not pass `--locked` in `ci.yml`, and runs `cargo clippy` without `--all-targets` (leaving 4 style warnings in test code). Workflow actions are pinned by major version tags rather than commit SHAs, except `actions-rs/toolchain` in `rust-clippy.yml`.

#### Coverage measurement (`lcov.info`)

Only `lcov.info` (timestamped 2026-12-25 08:55:18 local time, after the `v1.6.0` commit `5d9a204`) is present in the repository; no `lcov.report` file exists. `lcov.info` covers 38 of the 41 files under `src/` (omitting `src/lib.rs`, `src/config/args/value_parser/mod.rs`, and `src/config/args/tests.rs`), contains zero branch records (`BRDA` = 0), and does not distinguish which test suites produced the counts.

`lcov.info` has an internal discrepancy between its per-file summary counters (`LH`/`LF`, `FNH`/`FNF`) and its individual execution records (`DA`, `FNDA`), and mixes production code with in-file unit tests and `#[cfg(test)]` helpers (which account for 12,103 of `src/`'s 18,235 lines):

| Scope | Metric | Executed / Total | Coverage | Missed |
| --- | --- | ---: | ---: | ---: |
| All 38 files (summary `LH`/`LF`) | Lines | 10,521 / 10,637 | 98.91% | 116 |
| All 38 files (summary `FNH`/`FNF`) | Functions | 1,027 / 1,043 | 98.47% | 16 |
| All 38 files (raw `DA` records) | Lines | 10,093 / 10,151 | 99.43% | 58 |
| All 38 files (raw `FNDA` records) | Function instances | 1,333 / 1,513 | 88.10% | 180 |
| **Non-test production code only (raw `DA`)** | **Lines** | **3,171 / 3,216** | **98.60%** | **45** |
| In-file test & `#[cfg(test)]` helper code (raw `DA`) | Lines | 6,922 / 6,935 | 99.81% | 13 |

Breakdown of the 45 unexecuted non-test `DA` lines:
- **25 lines** are `tracing::warn!`/`tracing::error!` field-formatting bodies (skipped when unit tests run without a tracing subscriber enabled at those levels): `src/bucket_lister.rs:20-22`, `src/filters/include_regex.rs:36-39`, `src/filters/exclude_regex.rs:36-39`, `src/storage/s3/mod.rs:205-209, 969-970, 974-975, 994, 997-998, 1002-1003`.
- **10 lines** are `BrokenPipe` / `PipeSafeWriter` paths: `src/bin/s3ls/main.rs:92, 94, 131, 133`; `src/bin/s3ls/tracing_init.rs:20, 24-27, 29`.
- **10 lines** are defensive, OS-error, or unreachable fallback paths: `src/bin/s3ls/ctrl_c_handler/mod.rs:37`, `src/bin/s3ls/main.rs:55, 81, 137-138`, `src/config/args/mod.rs:601, 607`, `src/display/mod.rs:122`, `src/storage/s3/client_builder.rs:89`, `src/storage/s3/mod.rs:935`.

All non-test lines in the new `src/config/args/removed_env.rs` executed in `lcov.info`. By summary counters (`LH`/`LF`), 15 of 38 files are at 100%, and the largest line gaps are `src/storage/s3/mod.rs` (32 / 2,912), `src/display/json.rs` (10 / 490), `src/lister.rs` (9 / 278), `src/bin/s3ls/main.rs` (8 / 85), `src/storage/s3/client_builder.rs` (7 / 642), and `src/config/args/mod.rs` (7 / 304).

#### Findings

No code path was found that modifies S3 data, runs `unsafe` in production, or leaks secrets through `s3ls`'s own logging or `--help` output. No defect was found in standard full recursive or non-recursive listings of well-formed Amazon S3 responses without `--max-depth`. Version 1.6.0 resolved two operational hazards present in v1.5.0: ambient environment variables can no longer silently alter listing, filtering, sorting, or display behavior (the 36 removed variables now fail closed with exit code 2), and `--aws-config-file` / `--aws-shared-credentials-file` are now honored without `--target-profile`. The following factual defects, edge-case behaviors, and verification gaps remain:

1. **Parallel vs. sequential `--max-depth` mismatch on directory-marker objects (confirmed locally).** For a bucket containing `top.txt`, `dir/`, and `dir/file.txt`, `s3ls -r --max-depth 1 --json --summarize` reports `TotalObjects: 1` (omitting `dir/`) under default parallel settings and `TotalObjects: 2` (emitting both `dir/` and `{"Prefix":"dir/"}`) with `--max-parallel-listings 1` (the default for Express One Zone buckets and access points). Both exit 0. Listings without `--max-depth` are unaffected.
2. **`--header` prints a header line to stdout on failed object listings (confirmed locally).** Against HTTP 403, `s3ls s3://err403/ --header` emits the header row before exiting 1.
3. **`--show-relative-path` collides distinct keys when the prefix lacks a trailing `/` (confirmed locally).** Listing `s3://rel-b/data` containing `data/x` and `datax` outputs `"Key":"x"` for both objects in both text and JSON modes.
4. **Unchecked `u64` addition in `--summarize` total size (`src/display/mod.rs:178, 196`, confirmed locally on both builds).** Three objects reporting `i64::MAX` bytes panicked with arithmetic overflow in `Aggregator` (exit 1) on the debug build and silently wrapped around to `TotalSize: 9223372036854775805` with exit 0 on the release build. Not reachable in practice on Amazon S3 (50 TiB per-object cap).
5. **Non-conforming S3 responses can yield silent partial listings with exit 0 (confirmed locally).** Missing `IsTruncated`, XML truncated at element/tag boundaries inside a complete HTTP 200 body without `</ListBucketResult>`, and entries missing `Key` or `LastModified` each returned partial output with exit 0 and empty stderr. Multi-step continuation-token cycles (length `>= 2`) are not detected.
6. **XML-forbidden characters in keys fail the listing with exit 1 (confirmed locally).** Because `s3ls` does not set `encoding-type=url`, a key containing an XML 1.0-disallowed character (e.g., `U+FFFE`) fails the listing.
7. **Text-mode escaping limits (confirmed locally).** Metadata columns (`ETag`, `VersionId`, `StorageClass`, checksum fields, `RestoreExpiryDate`, `BucketRegion`, `BucketArn`) are not escaped (a newline in `ETag` split a `--tsv` row across two lines); Unicode C1 (`U+0080`–`U+009F`) and bidi controls (`U+202E`) are not escaped; and `\xNN` escaping collides with literal `\xNN` (`a\tb` and `a\x09b` render identically in `-1`). JSON output avoids these issues.
8. **Empty-string target and silent `-qq` (confirmed locally).** `s3ls ""` lists buckets instead of returning an argument error, and `-qq` suppresses stderr error messages while keeping exit code 1. Separately, any environment that exports a removed variable name (such as `JSON`, `SORT`, or `HEADER`) for another tool now causes `s3ls` to exit 2 until unset.
9. **E2E suite verification gaps (from reading `tests/e2e_*.rs`).** The 16,082-object test (`tests/e2e_large_listing.rs`) compares `HashSet`s, which detects missing/extra keys but cannot detect duplicate rows. Four Express One Zone tests return early ("skipped") if directory-bucket creation fails or the region is unmapped. `--show-restore-status` tests use non-Glacier objects (never populating `RestoreStatus`), `--target-request-payer` runs as bucket owner, `--sort region` tests one region, and the two broken-pipe E2E tests assert `head`'s exit code rather than `s3ls`'s. No live-AWS test exercises access point ARNs or any non-Amazon S3-compatible service.
10. **Platform, signal-handling, and CI limits.** Process-level SIGINT tests are Unix-only; bucket listing installs no Ctrl+C handler; SIGINT does not interrupt an in-progress sort or blocked stdout write; `SIGTERM` is unhandled. CI test jobs do not pass `--locked` and run `clippy` without `--all-targets`.

#### Is the software reliable?

In plain language, without assuming a software engineering background:

- **Can `s3ls` delete, overwrite, or corrupt my S3 data?** No. Every source file in the program was read in full. The program contains only S3 "list" calls and has no instructions that write, modify, or delete buckets or objects.
- **Will it silently give me an incomplete or misleading list?** For a normal full listing on **Amazon S3** (with or without `--recursive`, and without `--max-depth`), the evidence indicates it will either return the full list or stop with a non-zero error code (1 or 130) when requests fail or are interrupted. Version 1.6.0 also eliminated two silent failure modes: stray environment variables (like `STORAGE_CLASS` or `JSON`) now stop the program with an explicit error instead of silently changing results, and custom AWS config/credential file paths now take effect even without `--target-profile`. However, specific cases can still mislead without returning an error:
  1. Combining `--recursive --max-depth` on a bucket that contains zero-byte "folder" objects (names ending in `/`) gives different object counts depending on whether parallel or sequential listing runs.
  2. Using `--show-relative-path` with a prefix that does not end in `/`, or reading plain text output when object names contain tabs/newlines or literal `\xNN` text, can make two different files display the same name.
  3. Passing an empty variable as the target (`s3ls "$BUCKET"` when `$BUCKET` is empty) switches to listing bucket names instead of failing.
  4. Against non-Amazon "S3-compatible" services, the repository contains no live tests, and damaged or non-standard responses from such a server can silently omit objects or stop early with exit code 0.
  5. If you pipe output to a command that stops reading early (like `head`), `s3ls` exits 0 by design; and if `--no-sort` or `--header` is used, a failed run can still leave partial lines or a header line in stdout.
- **Could it expose my AWS credentials?** `s3ls`'s own logs and `--help` output hide secret keys and session tokens, removed-environment-variable error messages omit variable values, and `AccessKeys` clears secrets from memory when dropped. Do not pass secrets directly on the command line (where other users on the same computer can see them); use an AWS profile or environment variables, and use `https://` endpoints.
- **Does being 100% AI-generated make it untrustworthy?** Authorship alone neither proves code is safe nor proves it is broken. What matters is verifiable evidence: all 6,132 non-test production Rust lines were inspected in full, 662 local tests pass (including 15 process-level CLI tests), 98.60% of non-test production `DA` lines executed in `lcov.info`, static checks and dependency advisory checks are clean, and edge cases were verified directly against the compiled release binary. At the same time, the 115 live-AWS tests are not run in CI (nor for this review), branch coverage is unmeasured, and no independent human security audit exists.

#### Conclusion: can s3ls be relied on?

**Yes, for routine interactive listing and standard full listings on Amazon S3 — with clear guardrails for automation, and not as a sole source of truth for irreversible decisions.** It cannot modify S3 data, no defect was found in full listings of well-formed Amazon S3 responses, and v1.6.0 closed the silent environment-variable and custom-config-file hazards.

**Rely on it under these conditions:**
- Check the exit code in scripts (`0` means finished or closed output pipe; `1`, `2`, and `130` mean failed, misconfigured, or interrupted).
- Use `--json` without `--show-relative-path` whenever another program consumes the output, so names are unambiguous and safely escaped.
- Do not rely on `--max-depth` object counts if the bucket may contain zero-byte folder-marker objects (`*/`).
- Guard against empty target variables in scripts (`s3ls "$VAR"` lists buckets when `$VAR` is empty), and unset any conflicting removed environment variables (such as `JSON`, `SORT`, `HEADER`) if another tool exports them.
- Discard stdout whenever the exit code is non-zero if using `--header` or `--no-sort`.
- Treat non-Amazon S3-compatible services and access point ARN paths as not live-tested by this repository.

**Do not rely on `s3ls` alone** when an error would be costly or irreversible (such as deciding what to delete or certifying a backup/migration as complete), especially on buckets that are changing while listed. Cross-check against an independent method (such as S3 Inventory), and note that `s3ls` reads listing metadata only and never verifies object file contents.

**Rating: 8 / 10.**

Scale (this assessment's judgment, not a statistical probability): 10 = no known correctness defects plus independent human audit and automated live-AWS verification; 8 = safe read-only design and accurate ordinary full listings on Amazon S3 with minor, documentable edge-case pitfalls and bounded test evidence; 5 = ordinary full listings cannot be trusted without double-checking.

- **Basis for the score:** strictly read-only S3 surface; zero `unsafe` in production; 662/662 local tests passing (plus 1 ignored child helper exercised via its parent); 98.60% of non-test production `DA` lines executed in `lcov.info` (100% of non-test lines in `removed_env.rs`); clean `rustfmt`, `clippy --all-features -- -D warnings`, and `cargo-deny` (`advisories.ignore = []`, rustls 0.23.49, tokio 1.55.0); and concrete v1.6.0 hardening that fails closed on all 36 removed environment variables and honors custom AWS config/credentials files without `--target-profile`.
- **Deductions (−2):** −1 for remaining behavioral edge cases that can return misleading output with exit 0 or emit stdout on error (findings 1–5, 7–8); −1 for verification boundaries (115 live-AWS E2E tests not run in CI or here, zero branch coverage and missing `lcov.report`, E2E test blind spots in finding 9, and no independent human audit).

</details>

## Scope

s3ls is a listing-only tool, and it targets **Amazon S3** as its primary platform. S3-compatible storage is supported on a best-effort basis — see [About testing](#about-testing). It is **not** intended to be a drop-in replacement for, or behaviorally compatible with, any other S3 client — examples include the AWS CLI (`aws s3`, `aws s3api`), `s5cmd`, `s3cmd`, `rclone`, `mc`, etc., but the same applies to any S3 listing or transfer tool. Its command-line flags, output columns, sort/filter semantics, and exit codes are designed around fast parallel listing and stable machine-readable output — not interoperability with another tool's interface. Output formats and flag names will not be adjusted to match any external tool, and scripts written against another S3 client should not be expected to work with s3ls unmodified. If you need full S3 functionality (copy, sync, presign, multipart upload, etc.) or compatibility with a specific tool's flag set, use that tool.

## Non-Goals

The following are outside s3ls's scope:

- Object or bucket modification (copy, sync, move, delete, presign, multipart upload, tagging, policy, etc.). s3ls is read-only; for transfers use [s3sync](https://github.com/nidor1998/s3sync) or [s3util](https://github.com/nidor1998/s3util-rs), and for general S3 operations use the [s7cmd](https://github.com/nidor1998/s7cmd).
- Per-object `HeadObject` or `GetObject` calls. All metadata in the output comes from the list response itself — s3ls will not issue a second request to enrich a single row.
- APIs other than `ListObjectsV2`, `ListObjectVersions`, and `ListBuckets`. s3ls intentionally restricts itself to these three list APIs; `ListMultipartUploads`, `HeadObject`, `GetObject`, and others are out of scope.
- Glob or wildcard expansion in S3 prefixes. The prefix you specify is passed to S3 as a literal string match. For pattern-based matching, use `--filter-include-regex` / `--filter-exclude-regex`, evaluated client-side after listing.
- Compatibility with other S3 clients — neither in flag names and behavior, nor in feature coverage. The presence of a feature, flag, or output format in `aws s3`, `aws s3api`, `s5cmd`, `s3cmd`, `rclone`, `mc`, or any other S3 tool is not, by itself, a reason to add or change it in s3ls. Each request is evaluated only against s3ls's own scope and design principles. If you need another tool's specific surface, use that tool.
- A plugin or extension mechanism.

## Contributing

- Bug reports are welcome, but responses are not guaranteed.
- Since this project is considered functionally complete, I will not accept any feature requests.
- If you find this project useful, feel free to fork and modify it as you wish.

**Dependency update policy**

The AWS SDK for Rust and the other dependencies are updated on a regular, roughly monthly cadence, and sooner when a security advisory requires it.

When an update introduces new S3 list-API features, response fields, or client settings, they are evaluated and adopted as needed — that is, when they matter for correctness, safety, or the existing feature set. Not every new SDK capability will be surfaced as an s3ls option; additions that fall outside the [Scope](#scope) above are intentionally left out.

Critical bug fixes are applied on a best-effort basis.

**Issue and PR lifecycle**

To keep the tracker focused, an issue or PR with no activity for 30 days is labeled `stale` and closed 7 days later unless a new comment (or, for PRs, a new commit) is added. Items labeled `pinned` or `security` are exempt; PRs are also exempt from `pinned`. Closed items can always be reopened.

## License

This project is licensed under the Apache-2.0 License.
