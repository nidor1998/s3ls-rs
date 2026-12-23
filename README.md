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
| 2 | Invalid command line arguments |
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
      --all-versions           List all versions including delete markers [env: LIST_ALL_VERSIONS=]
      --hide-delete-markers    Hide delete markers from version listing (requires --all-versions) [env: HIDE_DELETE_MARKERS=]
      --max-depth <MAX_DEPTH>  Maximum depth for recursive listing (requires --recursive)

Bucket Listing:
      --bucket-name-prefix <BUCKET_NAME_PREFIX>
          Filter buckets by name prefix (bucket listing only) [env: BUCKET_NAME_PREFIX=]
      --list-express-one-zone-buckets
          List only Express One Zone directory buckets (bucket listing only) [env: LIST_EXPRESS_ONE_ZONE_BUCKETS=]
      --show-bucket-arn
          Show bucket ARN column (bucket listing only) [env: SHOW_BUCKET_ARN=]

Filtering:
      --filter-include-regex <FILTER_INCLUDE_REGEX>
          List only objects whose key matches this regex [env: FILTER_INCLUDE_REGEX=]
      --filter-exclude-regex <FILTER_EXCLUDE_REGEX>
          Skip objects whose key matches this regex [env: FILTER_EXCLUDE_REGEX=]
      --filter-mtime-before <FILTER_MTIME_BEFORE>
          List only objects modified before this time [env: FILTER_MTIME_BEFORE=]
      --filter-mtime-after <FILTER_MTIME_AFTER>
          List only objects modified at or after this time [env: FILTER_MTIME_AFTER=]
      --filter-smaller-size <FILTER_SMALLER_SIZE>
          List only objects smaller than this size [env: FILTER_SMALLER_SIZE=]
      --filter-larger-size <FILTER_LARGER_SIZE>
          List only objects larger than or equal to this size [env: FILTER_LARGER_SIZE=]
      --storage-class <STORAGE_CLASS>
          Comma-separated list of storage classes to include [env: STORAGE_CLASS=]

Sort:
      --sort <SORT>  Sort results by field(s), comma-separated (default: key for objects, bucket for bucket listing) [possible values: key, size, date, bucket, region]
      --reverse      Reverse the sort order
      --no-sort      Disable sorting and stream results directly in arbitrary order (reduces memory usage) [env: NO_SORT=]

Display:
      --summarize                Append summary line (total count, total size) [env: SUMMARIZE=]
      --human-readable           Human-readable sizes (e.g. 1.2KiB) [env: HUMAN_READABLE=]
      --show-relative-path       Show key relative to prefix instead of full path [env: SHOW_RELATIVE_PATH=]
      --show-etag                Show ETAG column [env: SHOW_ETAG=]
      --show-storage-class       Show STORAGE_CLASS column [env: SHOW_STORAGE_CLASS=]
      --show-checksum-algorithm  Show CHECKSUM_ALGORITHM column [env: SHOW_CHECKSUM_ALGORITHM=]
      --show-checksum-type       Show CHECKSUM_TYPE column [env: SHOW_CHECKSUM_TYPE=]
      --show-is-latest           Show IS_LATEST column (requires --all-versions) [env: SHOW_IS_LATEST=]
      --show-owner               Show OWNER_DISPLAY_NAME and OWNER_ID columns [env: SHOW_OWNER=]
      --show-restore-status      Show IS_RESTORE_IN_PROGRESS and RESTORE_EXPIRY_DATE columns [env: SHOW_RESTORE_STATUS=]
      --show-local-time          Display timestamps in local time instead of UTC [env: SHOW_LOCAL_TIME=]
      --header                   Add a header row to each column
      --json                     Output as NDJSON (one JSON object per line)
      --show-objects-only        Show only objects, hiding common prefixes (directory markers) from output [env: SHOW_OBJECTS_ONLY=]
      --raw-output               Emit raw S3 key/prefix bytes without escaping control characters [env: RAW_OUTPUT=]
      --tsv                      Emit tab-separated text (TSV) instead of the default whitespace-aligned columns
  -1, --one                      Display only the key (or bucket name), one per line, with no other columns. All `--show-*` options are ignored. For object listings, common prefixes are emitted unless `--show-objects-only` is set [env: ONE_LINE=]

Tracing/Logging:
      --json-tracing           Output structured logs in JSON format [env: JSON_TRACING=]
      --aws-sdk-tracing        Include AWS SDK internal traces in log output [env: AWS_SDK_TRACING=]
      --span-events-tracing    Include span open/close events in log output [env: SPAN_EVENTS_TRACING=]
      --disable-color-tracing  Disable colored output in logs [env: DISABLE_COLOR_TRACING=]

AWS Configuration:
      --aws-config-file <AWS_CONFIG_FILE>
          Path to the AWS config file [env: AWS_CONFIG_FILE=]
      --aws-shared-credentials-file <AWS_SHARED_CREDENTIALS_FILE>
          Path to the AWS shared credentials file [env: AWS_SHARED_CREDENTIALS_FILE=]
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
          Maximum number of objects returned in a single list object request (1-1000) [env: MAX_KEYS=] [default: 1000]
      --auto-complete-shell <AUTO_COMPLETE_SHELL>
          Generate shell completions for the given shell [env: AUTO_COMPLETE_SHELL=] [possible values: bash, elvish, fish, powershell, zsh]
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

Measurements below are taken at v1.5.0 (commit `844203d`, 2026-12-21). The coverage figures are computed from `lcov.info` (the LCOV artifact of a `cargo llvm-cov` run on the maintainer's machine, generated 2026-12-21, after that commit; the files under `src/` and `tests/` and `Cargo.lock` are unchanged since that run). `lcov.info` carries line and function records only, so region and branch coverage are not reported, and the file does not record which test targets produced it — the figures are therefore not attributed to a specific unit/e2e combination. Everything else in the table was re-measured on the commit above (rustc 1.100.1).

| Metric                         | Value                                                         |
|--------------------------------|---------------------------------------------------------------|
| Production code                | ~18,000 lines of Rust across 40 source files in `src/`        |
| Unit tests (in `src/`)         | 642 `#[test]` / `#[tokio::test]` annotations (`cargo test --all-targets`: 641 passed, 1 ignored — a helper that another test runs in an isolated time zone) |
| Process-level CLI tests        | 8 annotations across 3 `tests/cli_*.rs` files (spawn the built binary; no AWS access needed; all 8 passed) |
| E2E integration tests          | 115 annotations across 8 `tests/e2e_*.rs` files (gated behind `--cfg e2e_test`; run only by the maintainer against live AWS) |
| Code coverage (`lcov.info`)    | 98.90% lines (116 / 10,528 missed), 98.53% functions (15 / 1,022 missed), over the 37 source files with instrumented code |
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

> Assessment date: 2026-12-17.
>
> Assessed version: 1.4.3 (commit `4872faf`). Relative to the `v1.4.3` tag, this commit changes only `Cargo.toml` / `Cargo.lock` (dependency updates), `.cargo/` configuration, the removal of `.github/dependabot.yml`, and `README.md`. The files under `src/`, `tests/`, and `build.rs` were last changed on 2026-11-29.
>
> Method and scope of evidence: this assessment was written from scratch for this version; no statement was carried over from an earlier assessment without being re-checked against the current code. Read in full: all 40 Rust files under `src/` (17,028 lines, of which about 5,800 are non-test code and the rest are in-file test modules), `build.rs`, all 12 Rust files under `tests/` (9,336 lines: 3 process-level test files, 8 live-AWS test files, and the shared harness), `Cargo.toml`, `deny.toml`, the `.cargo/` configuration, `Dockerfile`, `SECURITY.md`, and the 5 GitHub Actions workflows. `Cargo.lock` (342 packages) was queried for resolved versions rather than read line by line. Commands run for this assessment, on macOS with rustc 1.100.1: `cargo test --all-targets` (611 unit tests passed, 0 failed, 1 ignored; all 8 process-level tests passed), `cargo fmt --all --check` (clean), `cargo clippy --all-features` and `cargo clippy -- -D warnings` (both clean), and `cargo deny -L error check` with cargo-deny 0.20.2 (advisories, bans, licenses, sources: all ok). The one ignored unit test is a helper that another test re-runs in a child process with a fixed time zone. One additional manual check was run against a local fake HTTP endpoint (described under "Operational semantics").
>
> Limits of the evidence: this assessment cannot show that the code has no bugs. It includes no fuzzing, no sanitizer or Miri runs, no formal verification, and no penetration test. The 115 live-AWS tests were **not** run for this assessment (they need the maintainer's AWS account); the only evidence here that they were executed is the coverage file `lcov.info`. No S3-compatible service other than Amazon S3 was tested by anyone, as far as the repository shows. Dependencies (the AWS SDK, rustls, tokio, and the rest) were not audited; only their versions and advisory status were checked. This assessment was produced by an AI model and is not a substitute for a human audit.

**Question addressed.** s3ls only lists; it has no code that writes to S3. The ways it could harm a user are therefore: (1) a listing that is silently incomplete, duplicated, or wrongly filtered, and that a script then treats as complete; (2) output that an attacker-chosen object name can distort; (3) leaked credentials; (4) an exit code that does not match what happened; (5) unbounded time, memory, or request volume. Each is examined below.

#### Surface

The non-test code contains exactly four S3 API calls: `ListObjectsV2` (`src/storage/s3/mod.rs:93`), `ListObjectVersions` (`src/storage/s3/mod.rs:175`), `ListBuckets` (`src/bucket_lister.rs:336`), and `ListDirectoryBuckets` (`src/bucket_lister.rs:397`). There is no put, delete, copy, get-object, or restore call anywhere under `src/`. Calls that create or delete buckets and objects exist only in the test harness `tests/common/mod.rs`, which builds and removes test fixtures. Non-test code does not write files, start processes, or open network connections other than through the AWS SDK; it writes the listing to stdout and logs to stderr.

There are four `unsafe` blocks in the repository. All four set or remove environment variables inside tests that run in a forked child process (`src/bin/s3ls/tracing_init.rs:99`, `:133`; `src/config/args/tests.rs:2260`, `:2298`). Non-test code contains no `unsafe`. The crate does not declare `#![forbid(unsafe_code)]`, so this is a property of the current code, not something the compiler enforces.

The target argument is used literally: after `s3://bucket/`, the rest is the prefix with no percent-decoding and no `.` / `..` normalization (unit tests, a property test over arbitrary printable strings, and a live test with decoy objects). `?` or `#` directly after the bucket name is rejected with exit code 2. Options that only apply to the other mode are rejected, not ignored: 19 object-listing options in bucket-listing mode and 3 bucket-listing options in object-listing mode, each with a unit test. An empty-string target is accepted and selects bucket-listing mode, so `s3ls "$UNSET_VARIABLE"` lists buckets.

#### Listing completeness

- **Pagination guards.** A page marked truncated with no continuation token (or no next key marker for versions) is an error, and so is a page that returns the same token or marker that was just sent (`src/storage/s3/mod.rs:542`, `:675`; `src/bucket_lister.rs:379`, `:430`). Thirteen unit tests cover these guards (sequential and parallel, objects and versions, general-purpose and directory bucket listing). The guard detects only an immediate repeat; an endpoint that cycled through two or more tokens would be followed until interrupted. Amazon S3 does not do this.
- **Missing `IsTruncated`.** A response without the `IsTruncated` field is treated as the last page (`src/storage/s3/mod.rs:149`, `:241`). Against an endpoint that omits the field on a truncated page, the listing would end early with exit code 0.
- **Dropped entries.** An entry with no key, or with no `LastModified`, is dropped with no message (`convert_object`, `convert_object_version`, `convert_delete_marker`, `entry_last_modified`). An entry whose `LastModified` is outside years -9999 to 9999 is dropped with a warning. A missing size is shown as 0 and a missing version ID as `null`. Amazon S3 always returns these fields; the behavior matters for non-conforming endpoints.
- **Parallel listing.** Sub-prefixes are listed by concurrent tasks limited by a semaphore (default 64). A unit test measures that the number of concurrent requests never exceeds the limit. An error or panic in any task cancels the others and is returned as an error (unit tests for both). Unit tests with mock pages compare the exact list of returned keys, so they would detect both a missing and a duplicated entry.
- **Live tests (as written; not run here).** One test uploads 16,082 objects in a 6–7 level hierarchy and compares the listed key set with the expected set under four configurations (full recursive, prefix-scoped, `--max-depth 3`, `--max-parallel-listing-max-depth 1`). Because it compares sets, it detects missing or unexpected keys but not a key printed twice. Two tests list 1,000 objects in 100 pages (`--max-keys 10`), for objects and for versions, and assert exactly 1,000 output lines. Two smaller tests page through a versioned bucket (`--max-keys 3`), once with default parallel listing and once with `--max-parallel-listings 1`, and compare the count of each (key, delete-marker) pair, which detects both missing and repeated rows.
- **Filters.** Boundary behavior is fixed by tests: `--filter-larger-size` is `>=`, `--filter-smaller-size` is `<`, `--filter-mtime-after` is `>=`, `--filter-mtime-before` is `<`. Delete markers pass the size and storage-class filters and are subject to the regex and time filters. Common-prefix rows pass every filter. A regex that fails at match time (for example by exceeding the backtracking limit) stops the run with an error instead of skipping the key (unit tests). A size suffix ending in lowercase `b` means bits (`8mb` is 1 MB); this is documented in the help text and fixed by a test.
- **Sorted versus streaming output.** By default all entries are collected and sorted before anything is printed; if the run fails or is cancelled, no entry is printed. With `--no-sort`, entries are printed as they arrive, so a run that later fails can leave partial output; the exit code is still non-zero.

#### Output integrity

In text output, `escape_control_chars` (`src/display/mod.rs:78`) replaces bytes `0x00`–`0x1f` and `0x7f` with `\xNN` in object keys, common prefixes, owner display names, owner IDs, and bucket names. Unit tests and a live test with uploaded keys containing a tab and a newline confirm that such a key cannot start a new row or add a column. `--raw-output` turns this off. JSON output is produced with `serde_json`, one object per line, and keys are preserved exactly; a unit test confirms that a newline in a key does not produce a second line.

Not escaped in text output: the ETag, version ID, storage class, checksum algorithm, and checksum type columns (`src/display/columns.rs`), and the region and ARN columns of bucket listings (`src/bucket_lister.rs:68`, `:89`). On Amazon S3 these values come from fixed sets or restricted character sets. A hostile or non-conforming endpoint could place control characters in them. Also not escaped anywhere: C1 control characters (U+0080–U+009F) and Unicode formatting characters such as the right-to-left override (U+202E), which some terminals interpret. JSON output is not affected by either point.

In the default aligned format, a value wider than its column is printed in full and shifts the rest of that row; it is not truncated (unit test). Timestamp formatting uses checked conversions and falls back to UTC when the local offset cannot be determined (`src/types/datetime.rs`).

#### Credential handling

`AccessKeys` zeroizes its memory on drop. Its `Debug` output shows only the first and last four characters of the access key ID (fully redacted if shorter than 8) and redacts the secret key and session token (unit tests). The only place the binary logs its configuration is a trace-level line that goes through this redacting `Debug`. `--help` does not print the values of the three credential environment variables, and a test proves the check is meaningful by confirming that a non-secret variable's value does appear.

Limits: a secret given as a command-line argument is visible to other processes on the same machine through the process list; the environment variables or an AWS profile avoid this. The raw argument struct `CLIArgs` holds the secrets as ordinary strings and derives an unredacted `Debug`; the binary never prints it, but a program using s3ls as a library could. The AWS SDK keeps its own copy of the credentials, which s3ls does not zeroize. `--target-endpoint-url` accepts `http://` as well as `https://`; with `http://`, requests and responses travel unencrypted.

#### Operational semantics

- **Exit codes.** 0 on success; 2 for argument errors; 1 for listing errors; 130 when Ctrl+C interrupts an object listing. The Ctrl+C code is tested at process level against a local fake endpoint for plain, versioned, and recursive listings; those three tests are compiled only on Unix. If the reader of a pipe closes early (`s3ls ... | head -1`), s3ls exits 0 without an error message.
- **Broken-pipe check run for this assessment.** `lcov.info` shows that the two broken-pipe branches for listing modes in `src/bin/s3ls/main.rs` (lines 92–94 and 131–133) were not executed in the coverage run, although two live tests target them (`tests/e2e_edge_cases.rs:870`, `:925`). Those tests list 10 objects (or the account's buckets), so s3ls can finish writing before `head` closes the pipe. They also check the exit status of `sh -c "s3ls ... | head -1"`, which is the status of `head`, not of s3ls, so they would pass even if s3ls exited non-zero. To check the behavior directly, a debug build was run against a local fake HTTP endpoint serving 20,000 objects and piped to `head -1`, in default, `--no-sort`, and `--json` modes. All three runs exited 0 with empty stderr, and an unpiped run printed 20,000 lines.
- **Ctrl+C limits.** Cancellation interrupts a request in flight and a wait on the rate limiter (unit tests). It does not interrupt a sort already in progress or a blocked write to stdout. Only the first Ctrl+C is acted on. Bucket-listing mode installs no handler, so there Ctrl+C terminates the process through the operating system's default action.
- **`-qq`.** This disables all logging, including error messages. A failed run is then visible only through its exit code.
- **Environment variables.** Every long option can also be set by an environment variable, and many names are generic (`RECURSIVE`, `JSON`, `SORT`, `HEADER`, `MAX_KEYS`, `MAX_DEPTH`, `SUMMARIZE`, ...). An unrelated variable with one of these names in the environment changes s3ls's behavior. The target itself cannot be set this way (test).
- **Time and memory.** s3ls sets no operation, attempt, connect, or read timeout unless the corresponding option is given; the AWS SDK's defaults apply, with up to 10 attempts per request. In the default sorted mode, memory use grows with the number of listed entries because all of them are held until the listing ends; `--no-sort` avoids this and uses bounded queues (200,000 entries each by default).
- **Panics.** Release builds use `panic = "abort"`. Non-test code has 11 `unwrap`/`expect` sites: 2 on a semaphore that is never closed, 2 on a column list that always has at least three elements, 5 on JSON serialization of string-keyed maps, and 2 that re-parse a value the argument parser already accepted. None depends on data returned by S3.

#### Supply chain and CI

Resolved versions in `Cargo.lock`: aws-sdk-s3 1.163.0, tokio 1.54.1, rustls 0.23.47 with aws-lc-rs 1.19.0 as the TLS provider. The lockfile contains no `openssl`, `openssl-sys`, or `native-tls` package. `deny.toml` has an empty advisory ignore list, bans `openssl-sys`, and denies unknown registries and git sources; `cargo deny` passed on this commit on the assessment date. `.cargo/min-publish-age.toml` sets a 3-day minimum age for newly published dependency versions.

CI (`.github/workflows/ci.yml`) builds and runs `cargo test` on 7 targets (Linux gnu and musl on x86_64 and aarch64, Windows on x86_64 and aarch64, macOS on aarch64), and runs `cargo fmt --check`, `cargo clippy -- -D warnings`, and `cargo deny`. A separate workflow runs `cargo deny` daily. Release builds use `--locked`, attach build-provenance attestations, and publish to crates.io through OIDC trusted publishing.

What CI does not do: it does not run the 115 live-AWS tests and does not produce or check coverage; both depend on the maintainer running them locally. CI test and lint jobs do not pass `--locked`. Actions are referenced by version tag, not commit hash, except one. `cargo clippy --all-features --all-targets` (not a CI command) reports two style warnings in test code (`src/display/aligned.rs:154`, `src/display/tsv.rs:540`).

#### Coverage measurement

`lcov.info` (generated 2026-12-08, from a combined unit and live-AWS run on the maintainer's machine) records, in its per-file summary lines, 9,806 of 9,920 lines executed (98.85%) and 931 of 946 functions executed (98.41%) across 37 files. The three files without records contain only module declarations or test code. Fifteen files have every line executed. The largest gaps are `src/storage/s3/mod.rs` (32 of 2,859 lines), `src/display/json.rs` (10 of 490), `src/lister.rs` (9 of 278), and `src/bin/s3ls/main.rs` (8 of 85).

Facts needed to read these figures correctly:

- The file contains no branch records, so it does not show whether both outcomes of each condition were tested.
- The percentages include the in-file test modules, which are the larger part of `src/`.
- The file's per-line records (9,497 lines, 56 never executed) do not add up to its own summary lines (9,920 / 114). This assessment quotes the summary lines, which give the lower percentage.
- Non-test lines never executed include: the error-logging closure for a failed `ListObjectVersions` call, the warning branches for out-of-range timestamps, the write-error branch of the completion-script printer, and the broken-pipe branches noted above.
- `Cargo.lock` was last changed on 2026-12-15, after the coverage run, so that run used an earlier dependency set.
- Coverage shows which lines ran, not that their results were checked.

#### Known limitations and findings of this assessment

No defect was found that causes a wrong or incomplete listing against Amazon S3, a write to S3, or a credential leak in the binary's own output. The following were found or confirmed:

1. **Non-conforming endpoints fail quietly in three cases**: missing `IsTruncated`, entries missing a key or `LastModified`, and token cycles longer than one. All three end with exit code 0 or run until interrupted. None applies to Amazon S3's documented behavior.
2. **Some text columns are not escaped** (ETag, version ID, storage class, checksum fields, bucket region, bucket ARN), and C1 and Unicode formatting characters are not escaped in any column. JSON output is unaffected.
3. **Generic environment variable names** can change behavior unintentionally.
4. **An empty-string target lists buckets** instead of reporting an error.
5. **`-qq` hides error messages**; only the exit code remains.
6. **The broken-pipe branches for listing modes were not executed by the test suite's coverage run**; the two live tests that target them check the exit status of `head`, not of s3ls. The behavior was confirmed manually for this assessment, but no automated test verifies s3ls's own exit code after a broken pipe in listing mode. (The completion-script broken-pipe path is verified by `tests/cli_broken_pipe.rs`.)
7. **Some live tests cannot fail for the feature they name.** Four S3 Express One Zone tests return early as "skipped" if the directory bucket cannot be created. The `--show-restore-status` tests use only objects that have no restore status. The `--target-request-payer` test runs as the bucket owner, for whom S3 ignores the header. The region sort test uses buckets in one region. For these, a passing run shows that the option is accepted, not that its effect is correct against live S3.
8. **Comment drift in tests.** Several test comments cite source locations or values that have since changed (for example, comments in `tests/e2e_display.rs` cite formatting code at `src/aggregate.rs:264-265` and `:338-342`, but that code is now in `src/display/` and those lines of `src/aggregate.rs` are test code; a comment gives the size column width as 20 where the constant `W_SIZE` is 14). The assertions themselves match the current code.
9. **Platform gaps.** The Ctrl+C exit-code tests are Unix-only. Live tests run only against Amazon S3 in the maintainer's account.

Items resolved since earlier versions and re-checked here: Ctrl+C now exits 130 instead of 0 (v1.3.0, process-level tests); Ctrl+C interrupts a request in flight (v1.4.3, unit tests); out-of-range timestamps produce a warning (v1.4.0).

#### Is the software reliable?

In plain terms, for a reader who is not a software engineer:

- **Can it damage or delete my data?** No. The program contains no instruction that changes anything in S3. It can only read lists of names, sizes, and dates. This was checked by reading every source file.
- **Will the list it prints be complete and correct?** On Amazon S3, the evidence says yes: the code stops with an error when the service's answers do not fit together, automated tests cover these situations, and the maintainer's tests compare listings of up to 16,082 objects against the known contents. This assessment found no case on Amazon S3 where the list would be silently wrong. On other "S3-compatible" services, no test has been run, and three specific kinds of faulty answers from such a service would produce a short list without an error.
- **Can it leak my keys?** The program's own messages hide them. Typing a secret key directly on the command line exposes it to other users of the same computer, which is true of any command-line program.
- **How do I know a run worked?** By the exit code, not by whether something was printed. 0 means it finished (or the reading program stopped early); 1, 2, and 130 mean it did not.
- **What is not known?** Whether undiscovered bugs exist. No amount of reading and testing can prove their absence, and this assessment did not use fuzzing, formal proof, or an external human audit. The 115 tests against real Amazon S3 are run by the maintainer, not by the automated checks on each change, and were not re-run here.

Conclusion: for its stated purpose — listing objects and buckets on Amazon S3 — s3ls is reliable to the extent that reading all of its code, 611 passing unit tests, 8 passing process-level tests, and the recorded coverage of the live tests can establish. That is a judgment based on the facts above, not a guarantee. It holds under these conditions: check the exit code; prefer JSON output when another program reads the result; do not leave environment variables with s3ls option names set by accident; and treat results from non-Amazon services as unverified.

</details>

### AI assessment of safety and correctness (by Codex)

<details>
<summary>Click to expand the full assessment</summary>

**Is s3ls reliable?** For routine browsing of a stable bucket, yes. For proving that every object is present, a listing alone is insufficient. In local tests, two successful runs gave different object counts at the same depth limit, and two distinct names could appear identical. If a missing entry would affect a backup, migration, or deletion decision, compare the full names and counts with an independent inventory before acting.

#### What the command can do

The CLI requests lists of buckets, directory buckets, objects, versions, and delete markers. Its listing code has no operation to download object contents, upload data, delete objects, or change bucket settings. The separate live AWS test suite creates and deletes resources.

The CLI accepts both HTTP and HTTPS endpoints. Its configuration log redacts explicit secret keys and session tokens, but trace output can include the endpoint URL, bucket, prefix, and pagination information. Debug logs can include individual object names. Use a trusted HTTPS endpoint and keep sensitive values out of URLs and command arguments. The [credential code](src/types/mod.rs) clears its `AccessKeys` fields on drop. The [argument parser](src/config/args/mod.rs) also holds separate copies as ordinary strings.

#### What affects completeness

The [listing engine](src/storage/s3/mod.rs) follows pages and reports an error if a truncated object page lacks a continuation token or a truncated version page lacks a next key marker. It rejects an immediately repeated token or key/version marker pair. [Bucket listings](src/bucket_lister.rs) also reject immediately repeated tokens. These checks compare consecutive pages only. Separate requests can observe changes made during a listing.

The following results came from the CLI against a local server with simulated S3 responses. Each command exited with status 0.

| Case | Observed result |
| --- | --- |
| A bucket contained an object named `dir/` and another named `dir/file`. Both runs used `-r --max-depth 1 --json --summarize`. | With `--max-parallel-listings 1`, the CLI printed `dir/` as both an object and a prefix and counted one object. With 64 workers, it printed only the prefix and counted zero objects. The parallel traversal stopped before opening that prefix. |
| One of two object records lacked `LastModified`. | Only the dated object appeared. There was no warning. The conversion code also skips records without a key and treats missing or negative sizes as zero. |
| The target prefix was `data` and the keys were `data/x` and `datax`. | With `--json --show-relative-path`, both keys appeared as `x`. |
| One key contained a newline between `a` and `b`. The other contained the literal characters `a\x0ab`. | One-per-line output displayed both as `a\x0ab`. JSON preserved the distinction. |

For exact names, use `--json` without `--show-relative-path`. For a full current-object listing, use `--recursive` without a depth limit or filters. A `Prefix` row groups names and contributes nothing to the object count. With `--all-versions`, the summary counts each returned object version separately and reports delete markers separately.

Sorting holds all matching entries in memory. With `--no-sort`, output can start before the last request succeeds, so a failure can leave a partial file. Check the exit status and confirm that the receiving program read the entire output. The [CLI](src/bin/s3ls/main.rs) treats a closed output pipe as success. A handled Ctrl+C during object or version listing returns 130.

#### Review and test evidence

On 2026-12-17, Codex reviewed version 1.4.3 at commit `f271358`, covering all 40 Rust files under `src/`, including embedded tests, all 12 Rust files under `tests/`, and `build.rs`. The review did not audit third-party dependency source or verify distributed binaries.

- `cargo test --all-features --locked --offline --quiet` reported **619 passed, 0 failed, 1 ignored**. The passing time-zone test runs the ignored helper in a separate process.
- The eight E2E suites contain 115 tests. They were type-checked with `--cfg e2e_test` during this review. No live AWS tests were run. The [large-listing test](tests/e2e_large_listing.rs) compares sets of names for a 16,082-object fixture. Set equality detects missing or unexpected names but cannot detect duplicate rows.

The supplied `lcov.info` contains 37 source records, including test code. It has no per-suite labels, branch measurements, or commit identifier. Separate unit and E2E coverage rates cannot be recovered from it. Its summary counters and individual records give different totals.

| Coverage measure | Sum of file summaries | Individual records with a positive execution count |
| --- | ---: | ---: |
| Lines | 9,806 / 9,920 (98.85%) | 9,441 / 9,497 (99.41%) |
| Functions | 931 / 946 (98.41%) | 1,215 / 1,364 (89.08%) |

The summaries use `LH/LF` and `FNH/FNF`. The individual counts use `DA` and `FNDA`. The file does not explain the discrepancy. These percentages measure which code ran. They do not estimate the chance that a listing is complete.

</details>

### AI assessment of safety and correctness (by Gemini)

<details>
<summary>Click to expand the full assessment</summary>

> Assessment date: 2026-12-17.
>
> Assessed version: 1.4.3 (commit `98c40a3`; all files under `src/`, `tests/`, and `build.rs` were last modified at commit `1c41c50` on 2026-11-29; `Cargo.lock` was last modified at commit `f27059f` on 2026-12-15).
>
> Method and scope of evidence: written from scratch for v1.4.3 with no claims carried forward unverified from the earlier v1.2.0 assessment. Read in full: all 40 Rust files under `src/` (17,028 lines total: 5,703 lines of non-test production code and 11,325 lines of in-file test modules and test helpers), `build.rs`, all 12 Rust files under `tests/` (9,336 lines) plus `tests/README.md`, `Cargo.toml`, `deny.toml`, `.cargo/config.toml`, `.cargo/min-publish-age.toml`, `Dockerfile`, `SECURITY.md`, and all 5 files under `.github/workflows/`. `Cargo.lock` (342 packages) and `lcov.info` (37 file records; no `lcov.report` file is present in the repository) were parsed programmatically. Commands executed on macOS with `rustc 1.100.1` / `cargo 1.100.1`:
> - `cargo test --all-targets --locked --offline`: 619 passed, 0 failed, 1 ignored (598 library unit tests passed + 1 ignored child-process helper re-executed by `local_offset_honors_dst_in_isolated_tz`, 13 binary unit tests passed, 8 process-level CLI tests passed across `tests/cli_*.rs`; the 8 `tests/e2e_*.rs` targets compile to 0 tests without `--cfg e2e_test`).
> - `RUSTFLAGS='--cfg e2e_test' cargo test --test 'e2e_*' --no-run --locked --offline`: compiled all 8 E2E test binaries (115 test annotations) without errors.
> - `cargo fmt --all --check`: 0 diffs.
> - `cargo clippy --all-features -- -D warnings`: 0 warnings. `cargo clippy --all-features --all-targets`: 2 style warnings in unit test code (`src/display/aligned.rs:154`, `src/display/tsv.rs:540`).
> - `cargo deny --offline -L error check` (`cargo-deny 0.20.2`): `advisories ok, bans ok, licenses ok, sources ok`.
> - Local behavioral verification against an in-process HTTP server emulating S3 XML responses using the debug build `target/debug/s3ls` (results detailed below).
>
> Limits of the evidence: code inspection and test runs cannot prove the absence of bugs. This assessment did not run fuzzing, sanitizers, Miri, formal verification, or penetration testing. The 115 live-AWS E2E tests were read and compiled, not executed against AWS; the only record in the repository that those code paths executed is `lcov.info` (timestamped 2026-12-08). No third-party S3-compatible server (MinIO, Ceph, R2, etc.) was tested. Third-party dependencies in `Cargo.lock` were checked only for resolved versions and RustSec advisories, not audited at source level. This assessment was written by an AI model and is not a human security audit.

**Failure modes examined.** Because `s3ls` is a listing-only CLI, its potential harms are: (1) modifying or deleting data, (2) producing a silently incomplete, duplicated, or mismatched listing that downstream automation trusts, (3) allowing untrusted S3 object names or metadata to inject fake rows or terminal control sequences, (4) exposing AWS credentials, (5) returning misleading exit codes or unexpected stdout on failure, and (6) unbounded resource or API usage.

#### Surface and read-only boundary

- **S3 API calls:** Non-test code under `src/` invokes exactly four S3 operations: `ListObjectsV2` (`src/storage/s3/mod.rs:93`), `ListObjectVersions` (`src/storage/s3/mod.rs:175`), `ListBuckets` (`src/bucket_lister.rs:336`), and `ListDirectoryBuckets` (`src/bucket_lister.rs:397`). No write, delete, copy, download, or bucket-mutation call exists in `src/`. Mutating SDK calls (`CreateBucket`, `DeleteBucket`, `PutBucketVersioning`, `PutObject`, `DeleteObject`, `DeleteObjects`) exist solely in the E2E fixture harness `tests/common/mod.rs`.
- **Host side effects:** Non-test code writes listing output to stdout and logs to stderr. It does not write files, modify environment variables, spawn child processes, or open network connections outside the AWS SDK client.
- **Unsafe code:** Zero `unsafe` blocks exist in non-test code. All 4 `unsafe` blocks in the repository are test-only `std::env::{set_var, remove_var}` calls inside `rusty_fork_test!` child processes (`src/bin/s3ls/tracing_init.rs:99, 133`; `src/config/args/tests.rs:2260, 2298`). The crate does not set `#![forbid(unsafe_code)]`, so this relies on review rather than compiler enforcement.
- **Panic surface:** Non-test code contains zero `panic!`, `unreachable!`, `unimplemented!`, or `todo!` macros and 11 `.unwrap()`/`.expect()` sites: 2 on fixed non-empty column vectors (`src/bucket_lister.rs:114, 173`), 5 on `serde_json::to_string` over `serde_json::Map<String, Value>` (`src/bucket_lister.rs:313`; `src/display/json.rs:24, 106, 146, 170`), 2 re-parsing CLI values already validated by clap `value_parser` (`src/config/args/mod.rs:619`; `src/config/args/value_parser/human_bytes.rs:16`), and 2 acquiring permits from a semaphore that is never closed (`src/storage/s3/mod.rs:464, 764`). Release profiles set `panic = "abort"`. One arithmetic overflow site exists in summary totals and is documented under "Known limitations and findings".
- **CLI mode and URI parsing:** Bucket-listing mode rejects 19 object-only flags and object-listing mode rejects 3 bucket-only flags (`src/config/args/mod.rs:728-805`). Target prefixes after `s3://<bucket>/` are passed literally with no percent-decoding and no `.`/`..` normalization; `?` or `#` directly after the bucket name is rejected with exit code 2 (`src/types/mod.rs:133-138`; `src/config/args/mod.rs:48-53`). An empty-string target (`s3ls ""`) is accepted and enters bucket-listing mode (`src/config/args/mod.rs:37-39, 605-610`).

#### Listing completeness and accuracy

- **Pagination loop guards:** All pagination loops (`list_sequential`, `list_with_parallel`, `list_general_buckets`, `list_directory_buckets`) error out if a truncated object page lacks `NextContinuationToken`, if a truncated version page lacks `NextKeyMarker`, or if a response repeats the exact token or `(key_marker, version_id_marker)` pair just sent (`src/storage/s3/mod.rs:542-588, 675-719`; `src/bucket_lister.rs:373-386, 424-437`). These guards compare consecutive pages only; a non-conforming endpoint cycling across two or more distinct tokens would loop until interrupted.
- **Non-conforming response handling:**
  - A missing `IsTruncated` field defaults to `false` (`src/storage/s3/mod.rs:149, 241`), terminating pagination early with exit code 0.
  - Entries missing `Key` or missing `LastModified` are dropped silently with no log message (`src/storage/s3/mod.rs:1012-1128`).
  - Entries with `LastModified` outside years `-9999..=9999` log a `tracing::warn!` and are dropped (`src/storage/s3/mod.rs:955-978`); out-of-range `RestoreExpiryDate` or bucket `CreationDate` log a warning and omit the timestamp (`src/storage/s3/mod.rs:984-1009`; `src/bucket_lister.rs:12-26`).
  - Missing or negative object sizes clamp to `0`; missing version IDs default to `"null"`; missing `IsLatest` defaults to `false` (`src/storage/s3/mod.rs:1014, 1059-1063, 1109-1111`).
  - Amazon S3 always populates `Key`, `LastModified`, `IsTruncated`, and non-negative `Size`; these behaviors affect non-conforming S3-compatible endpoints.
- **Parallel listing concurrency and error propagation:** Recursive listing discovers sub-prefixes with delimiter `"/"` up to `--max-parallel-listing-max-depth` (default 2) and falls back to sequential delimiter-free listing beyond that depth (`src/storage/s3/mod.rs:628-634`). The worker semaphore permit (`--max-parallel-listings`, default 64) is released before awaiting children and held across leaf sequential scans; unit tests verify peak concurrency does not exceed the limit (`src/storage/s3/mod.rs:2333-2399`). Any sub-task error or panic cancels the shared `CancellationToken`, drops the `JoinSet`, and returns an error (`src/storage/s3/mod.rs:778-790`). `ObjectLister` drops its intermediate receiver before awaiting the storage task to avoid channel-full deadlocks (`src/lister.rs:74`), and `ListingPipeline::join_stages` propagates errors and panics from all three stages (`src/pipeline.rs:80-127`).
- **`--max-depth` divergence on directory-marker objects (confirmed locally):** When a bucket contains both a zero-byte directory-marker object `dir/` and an object `dir/file.txt`, running `s3ls -r --max-depth 1 --json --summarize` against a local fake S3 server gave different results depending on parallelism (both exited 0):
  - Default parallel mode (`--max-parallel-listings 64`): emitted only `{"Prefix":"dir/"}` and `TotalObjects: 0`. Because depth-0 discovery uses `delimiter = "/"`, S3 folds `dir/` into `CommonPrefixes`, and `list_with_parallel` stops at `depth + 1 >= max_depth` without recursing into `dir/` (`src/storage/s3/mod.rs:731-748`).
  - Sequential mode (`--max-parallel-listings 1`, also used by default for Express One Zone buckets): emitted both `{"Key":"dir/", ...}` and `{"Prefix":"dir/"}` and `TotalObjects: 1`, because `key_depth` strips a trailing `/` and classifies `dir/` as depth 1 while `dir/file.txt` synthesizes `CommonPrefix("dir/")` (`src/storage/s3/mod.rs:371-388, 412`).
  - Without `--max-depth`, parallel mode recurses into `dir/` and emits the object, matching sequential mode.
- **Filtering semantics:** `FilterChain` applies logical AND (`src/filters/mod.rs:35-46`). `CommonPrefix` entries bypass all filters. Delete markers bypass size and storage-class filters and are evaluated by regex and mtime filters. Boundaries are `>=` for `--filter-larger-size` and `--filter-mtime-after`, and strict `<` for `--filter-smaller-size` and `--filter-mtime-before`. Absent `StorageClass` is treated as `"STANDARD"`. Runtime `fancy-regex` errors (such as backtracking limit exhaustion) fail closed: they cancel the pipeline and exit 1 (`src/filters/include_regex.rs:31-48`, `exclude_regex.rs:31-48`; `src/lister.rs:62-66`). Size filter suffixes ending in lowercase `b` denote bits (`8mb` = 1,000,000 bytes), as documented in `--help` (`src/config/args/mod.rs:208, 218`).
- **Sorting and streaming:** Default mode collects all matched entries in memory and runs a stable sort (`slice::sort_by`, or `rayon::par_sort_by` at `>= 1,000,000` entries by default; `src/aggregate.rs:144-169`). `--no-sort` streams entries through bounded channels (default 200,000 entries), so a mid-listing error can leave partial output on stdout before exiting 1.

#### Output integrity

- **Control-character escaping:** In default text modes (aligned, `--tsv`, `-1`/`--one`), `escape_control_chars` (`src/display/mod.rs:78-99`) replaces ASCII C0 control bytes (`0x00`–`0x1f`) and DEL (`0x7f`) with `\xNN` on object keys, common prefixes, owner display names, owner IDs, and bucket names. Multi-byte UTF-8 is preserved by iterating `char`s on the slow path. `--raw-output` disables this escaping and conflicts with `--json`. JSON mode serializes with `serde_json` (one object per line) and preserves exact key bytes without line injection.
- **Unescaped text fields and Unicode controls:** Text output does not pass ETag, VersionId, StorageClass, ChecksumAlgorithm, ChecksumType, RestoreExpiryDate (`src/display/columns.rs:124-201, 249-253`), bucket `Region`, or `BucketArn` (`src/bucket_lister.rs:68, 90`) through `escape_control_chars`. Amazon S3 restricts these values, but a hostile or non-conforming S3-compatible endpoint could place control bytes in them. Additionally, `escape_control_chars` does not escape Unicode C1 control characters (`U+0080`–`U+009F`, including 8-bit CSI `U+009B`) or bidirectional formatting characters (such as `U+202E`), which can appear in Amazon S3 object keys and affect terminal display. JSON output is unaffected.
- **Name collisions in text and relative-path modes:**
  - Because `escape_control_chars` maps a literal newline (`0x0a`) to `\x0a` without escaping literal backslashes, two distinct keys (`"a\nb"` and `"a\\x0ab"`) render identically in text modes (JSON preserves the distinction).
  - Under `--show-relative-path`, when the target prefix does not end with `/`, `format_key_display` strips the prefix and then strips one leading `/` (`src/display/mod.rs:148-158`). Verified locally against the fake server: listing `s3://rel-bucket/data` containing `data/x` and `datax` with `--show-relative-path --json` emitted `"Key":"x"` for both objects.

#### Credential handling

- **In-memory clearing and redaction:** `AccessKeys` derives `Zeroize` and `ZeroizeOnDrop` (`src/types/mod.rs:46-51`). Its `Debug` implementation masks `access_key` to the first and last 4 characters (fully redacting keys shorter than 8 characters) and completely redacts `secret_access_key` and `session_token` (`src/types/mod.rs:68-91`). The binary's configuration log (`src/bin/s3ls/main.rs:37`, trace level) formats `Config` through this redacting `Debug`. `--target-access-key`, `--target-secret-access-key`, and `--target-session-token` set `hide_env_values = true`, verified by a forked test (`src/config/args/tests.rs:2255-2292`). `--target-no-sign-request` disables credential loading and request signing (`src/storage/s3/client_builder.rs:120-123`).
- **Remaining exposure paths:** (1) Passing secrets as CLI flags exposes them in the OS process list; environment variables or `--target-profile` avoid this. (2) `CLIArgs` (`src/config/args/mod.rs:92, 465-473`) holds secrets in ordinary `Option<String>` fields with derived unredacted `Debug` (the binary never prints `CLIArgs` and drops it during startup conversion to `Config`, though its heap memory is not zeroized on drop). (3) The AWS SDK retains its own credential copy in memory outside `AccessKeys`. (4) `--target-endpoint-url` accepts plaintext `http://` (`src/config/args/value_parser/url.rs:5-11`), transmitting requests unencrypted if chosen. (5) `-vv`/`-vvv` logs bucket names, prefixes, keys, and pagination tokens to stderr.

#### Operational semantics

- **Exit codes:** 0 on success or `BrokenPipe`; 1 on S3/listing errors; 2 on CLI argument/URI validation errors; 130 on Ctrl+C during object or version listing (`src/bin/s3ls/main.rs:21, 91-97, 116-144`).
- **Ctrl+C (SIGINT) handling:** Unlike v1.2.0, v1.4.3 sets an atomic flag before cancelling the token (`src/bin/s3ls/ctrl_c_handler/mod.rs:33-34`) and exits 130 (`src/bin/s3ls/main.rs:116-120`), racing cancellation against both rate-limiter waits and in-flight HTTP requests (`src/storage/s3/mod.rs:308-355`). Verified by 3 Unix-only process-level tests (`tests/cli_sigint_exit_code.rs`). Limits: Ctrl+C does not interrupt an in-progress sort or a blocked stdout write; bucket-listing mode installs no Ctrl+C handler and relies on default OS signal termination (`src/bin/s3ls/main.rs:87-100`); `SIGTERM` is unhandled (default OS termination).
- **Broken pipe (`EPIPE`) verified directly:** In `lcov.info`, the listing broken-pipe branches (`src/bin/s3ls/main.rs:92, 94, 131, 133`) were unexecuted because the two live E2E tests (`tests/e2e_edge_cases.rs:870, 925`) use small fixtures and check the exit code of `sh -c "s3ls ... | head -1"` (which is `head`'s exit status). Against the local fake server serving 20,000 objects and 5,000 buckets while closing stdout after the first line, `target/debug/s3ls` itself exited 0 with empty stderr in sorted, `--no-sort`, `--json`, and bucket-listing modes.
- **`--header` on failed object listing (confirmed locally):** `DisplayWriter::run` writes the header row before waiting on the entry channel (`src/display_writer.rs:43-47`) and flushes when the channel closes. Against the local fake server returning HTTP 403 `AccessDenied`, `s3ls s3://err-bucket/ --header` printed `DATE                       SIZE            KEY` to stdout before exiting 1. (Bucket-listing mode fetches all buckets before writing the header, so it does not print a header on fetch error.)
- **Environment variables:** Every long option carries `#[arg(..., env)]`, binding generic names including `RECURSIVE`, `JSON`, `SORT`, `REVERSE`, `NO_SORT`, `HEADER`, `SUMMARIZE`, `TSV`, `MAX_KEYS`, and `MAX_DEPTH`. Any matching variable in the shell environment silently changes behavior. The positional target does not read `TARGET` (`src/config/args/tests.rs:2295-2310`).
- **Quiet mode, timeouts, and rate limits:** `-qq` disables tracing entirely (`src/config/args/mod.rs:695-705`), suppressing error messages on stderr (exit code remains non-zero). No operation, attempt, connect, or read timeout is set by default (`src/storage/s3/client_builder.rs:164-173`); default retry config is 10 attempts with 100 ms initial backoff. `--rate-limit-api` selects an exact divisor of 1,000 ms (`src/storage/s3/mod.rs:918-934`), verified across `10..=65_535` rps by unit test.

#### Supply chain and CI

- **Dependencies and TLS:** `Cargo.lock` resolves 342 packages, including `aws-sdk-s3 1.163.0`, `aws-config 1.13.4`, `tokio 1.54.1`, `rustls 0.23.47` with `aws-lc-rs 1.19.0`, `fancy-regex 0.21.0`, `time 0.3.55`, and `ecdsa 0.17.1` (updated at commit `f27059f` for RUSTSEC-2026-0675). Zero `openssl`, `openssl-sys`, or `native-tls` crates appear in `Cargo.lock`. `deny.toml` sets `advisories.ignore = []`, bans `openssl-sys`, and denies unknown registries and git sources. `.cargo/min-publish-age.toml` sets `global-min-publish-age = "3 days"`.
- **CI/CD workflows:** `.github/workflows/ci.yml` builds and runs `cargo test` on 7 targets (Linux x86_64/aarch64 gnu and musl, Windows x86_64/aarch64 msvc, macOS aarch64), plus `cargo fmt --all --check`, `cargo clippy -- -D warnings`, and `cargo deny -L error check`. `.github/workflows/cargo-deny.yml` runs `cargo deny` daily; `.github/workflows/rust-clippy.yml` uploads SARIF weekly (`continue-on-error: true`). `.github/workflows/cd.yml` builds release artifacts with `--locked`, writes SHA-256 checksums, attaches `actions/attest-build-provenance@v4`, and publishes to crates.io via OIDC (`rust-lang/crates-io-auth-action@v1`) with `--locked`.
- **CI gaps:** CI does not execute the 115 live-AWS E2E tests, does not generate or gate on coverage, does not pass `--locked` in `ci.yml`, and runs `cargo clippy` without `--all-targets` (omitting the 2 style warnings in test modules). Workflow actions are referenced by major version tags rather than commit SHAs, except `actions-rs/toolchain` in `rust-clippy.yml`.

#### Coverage measurement (`lcov.info`)

Only `lcov.info` (generated 2026-12-08) is present in the repository; no `lcov.report` file exists. `lcov.info` records 37 of the 40 files under `src/` (omitting `src/lib.rs`, `src/config/args/value_parser/mod.rs`, and `src/config/args/tests.rs`), contains no branch records (`BRDA` count = 0), does not identify which test targets produced the run, and predates the 2026-12-15 `Cargo.lock` dependency update (though `src/` and `tests/` have not changed since 2026-11-29).

`lcov.info` exhibits an internal discrepancy between its per-file summary counters (`LH`/`LF`, `FNH`/`FNF`) and its individual execution records (`DA`, `FNDA`), and mixes production code with in-file unit tests (which make up 11,325 of `src/`'s 17,028 lines):

| Scope | Metric | Executed / Total | Coverage | Missed |
| --- | --- | ---: | ---: | ---: |
| All 37 files (summary `LH`/`LF`) | Lines | 9,806 / 9,920 | 98.85% | 114 |
| All 37 files (summary `FNH`/`FNF`) | Functions | 931 / 946 | 98.41% | 15 |
| All 37 files (raw `DA` records) | Lines | 9,441 / 9,497 | 99.41% | 56 |
| All 37 files (raw `FNDA` records) | Function instances | 1,215 / 1,364 | 89.08% | 149 |
| **Non-test production code only (raw `DA`)** | **Lines** | **2,950 / 2,994** | **98.53%** | **44** |
| In-file test code only (raw `DA`) | Lines | 6,491 / 6,503 | 99.82% | 12 |

Breakdown of the 44 unexecuted non-test `DA` lines:
- **25 lines** are `tracing::warn!`/`tracing::error!` field-formatting bodies (skipped when unit tests run without an active tracing subscriber at those levels): `src/bucket_lister.rs:20-22`, `src/filters/include_regex.rs:36-39`, `src/filters/exclude_regex.rs:36-39`, `src/storage/s3/mod.rs:205-209, 967-968, 972-973, 992, 995-996, 1000-1001`.
- **10 lines** are `BrokenPipe` / `PipeSafeWriter` paths: `src/bin/s3ls/main.rs:92, 94, 131, 133`; `src/bin/s3ls/tracing_init.rs:20, 24-27, 29`.
- **9 lines** are defensive, OS-error, or unreachable fallback paths: `src/bin/s3ls/ctrl_c_handler/mod.rs:37`, `src/bin/s3ls/main.rs:55, 81, 137-138`, `src/config/args/mod.rs:628, 634`, `src/display/mod.rs:122`, `src/storage/s3/mod.rs:933`.

By summary counters (`LH`/`LF`), 15 files are at 100%, and the largest line gaps are `src/storage/s3/mod.rs` (32 / 2,859), `src/display/json.rs` (10 / 490), `src/lister.rs` (9 / 278), and `src/bin/s3ls/main.rs` (8 / 85).

#### Known limitations and findings of this assessment

No code path was found that writes to S3, runs `unsafe` in production, or leaks credentials through `s3ls`'s own logging or `--help` output. The following factual defects, edge-case behaviors, and verification gaps were identified or confirmed:

1. **Parallel vs. sequential `--max-depth` mismatch on directory-marker objects.** With `-r --max-depth 1` on a bucket containing both `dir/` and `dir/file.txt`, default parallel listing omits the `dir/` object and counts 0 objects, while `--max-parallel-listings 1` emits both `dir/` and `PRE dir/` and counts 1 object (both exit 0). Confirmed locally.
2. **`--header` writes a header line to stdout even when object listing fails (exit 1).** Confirmed locally against an HTTP 403 error.
3. **`--show-relative-path` maps distinct keys to the same output name when the prefix lacks a trailing `/`.** With prefix `data`, both `data/x` and `datax` output as `x` (including in JSON). Confirmed locally.
4. **Unchecked `u64` addition in `--summarize` total size (`src/display/mod.rs:178, 196`).** Three objects each reporting `i64::MAX` bytes from a non-conforming endpoint caused a panic in `Aggregator` (exit 1) on the debug build and will silently wrap around with exit 0 in release builds. Not practically reachable on Amazon S3 (which caps single objects at 50 TiB).
5. **Non-conforming S3 endpoints can cause silent truncation or dropped rows.** Missing `IsTruncated` ends pagination early with exit 0; missing `Key` or `LastModified` drops the entry without warning; multi-step continuation-token cycles (length `>= 2`) are not detected.
6. **Text-mode escaping limits.** Metadata columns (`ETag`, `VersionId`, `StorageClass`, checksum fields, `RestoreExpiryDate`, `BucketRegion`, `BucketArn`) are not escaped; Unicode C1 (`U+0080`–`U+009F`) and bidi controls are not escaped in any column; and `\xNN` escaping collides with literal `\xNN` text in keys. JSON mode avoids these issues.
7. **Generic environment variable bindings and empty-string target.** Ambient env vars like `RECURSIVE`, `JSON`, `SORT`, or `HEADER` silently alter CLI behavior; an empty-string target (`s3ls "$UNSET_VAR"`) lists buckets instead of failing.
8. **`-qq` hides error messages** on stderr, leaving only the exit code.
9. **E2E suite verification gaps (from reading `tests/e2e_*.rs`).** The 16,082-object completeness test (`tests/e2e_large_listing.rs`) compares `HashSet`s, which detects missing/extra keys but cannot detect duplicate rows. Four Express One Zone tests return early ("skipped") if directory-bucket creation fails or the region is unmapped. `--show-restore-status` tests use non-Glacier objects (never populating `RestoreStatus`), `--target-request-payer` runs as the bucket owner (where S3 ignores the header), `--sort region` tests buckets in one region, and the two broken-pipe E2E tests check `head`'s exit code rather than `s3ls`'s. Several test comments reference stale line numbers or constants from earlier refactors, though the test assertions match the current code.
10. **Platform and signal-handling gaps.** Process-level SIGINT exit-code tests are Unix-only; bucket-listing mode installs no Ctrl+C handler; SIGINT does not interrupt an in-progress sort or blocked stdout write.

Resolved since the v1.2.0 assessment and confirmed in this codebase: Ctrl+C during object/version listing now exits 130 instead of 0 and interrupts in-flight requests (`src/bin/s3ls/main.rs:116-120`; `src/storage/s3/mod.rs:331-355`), and out-of-range timestamps now emit a warning (`src/storage/s3/mod.rs:962-1005`; `src/bucket_lister.rs:18-24`).

#### Is the software reliable?

In plain language, without assuming software engineering background:

- **Can `s3ls` modify, corrupt, or delete my S3 data?** No. Every source file in the program was read in full; the program contains only S3 "list" operations and has no code that creates, overwrites, or deletes objects or buckets.
- **Will it silently give me an incomplete list?** For standard full listings on **Amazon S3** (listing a bucket or prefix without `--max-depth`), the evidence supports that it will either return the full list or fail with an error: pagination errors, stuck tokens, worker failures, regex runtime errors, and Ctrl+C interruptions all produce non-zero exit codes (1 or 130). However, there are concrete caveats you must account for:
  1. If you combine `--recursive --max-depth` on a bucket with zero-byte "folder marker" objects (keys ending in `/`), the default parallel mode and single-worker sequential mode disagree on whether those marker objects are included and counted.
  2. If you use `--show-relative-path` with a prefix that does not end in `/`, or read text output for buckets containing unusual control characters, two different object names can appear identical.
  3. On non-Amazon "S3-compatible" services, no live testing exists in the repository, and malformed responses from such services can silently drop items or stop early.
  4. If a listing is piped to a program that stops reading early (like `head`), `s3ls` exits 0 by design, and if `--no-sort` or `--header` is used, a failed run can still leave partial lines or a header line in stdout.
- **Could it leak my AWS credentials?** Its own logs and `--help` output redact secrets, and explicit keys are cleared from `s3ls`'s own `AccessKeys` struct on drop. Typing secret keys directly on the command line exposes them to other users on the same machine (standard OS behavior); use an AWS profile or environment variables instead, and use `https://` endpoints.
- **What does "100% AI-generated" mean for trust here?** Inspection of all 5,703 lines of non-test Rust code, 619 passing local tests (with 98.53% of non-test lines executed in `lcov.info`), clean `cargo clippy` / `cargo deny` results, and direct local fault-injection checks provide strong factual evidence of how the code behaves — but they are not a mathematical proof of zero bugs, and the 115 live-AWS tests are run manually by the maintainer rather than automatically in CI.

**Conclusion:** For everyday interactive browsing and standard Amazon S3 listings (full `--recursive` or non-recursive listings without `--max-depth`), `s3ls` is reliable to the extent that full-codebase inspection and the test evidence above can establish — with zero risk of mutating S3 data. If you use `s3ls` in automated scripts or for high-stakes decisions (such as verifying backups or deciding what to delete), rely on it only under these practices: (1) always check the exit code (`0` = complete unless piped to a reader that closed early; `1`/`2`/`130` = failed or interrupted), (2) use `--json` without `--show-relative-path` so object names are unambiguous and safely escaped, (3) avoid `--max-depth` if folder-marker objects matter, (4) avoid relying on a single listing without independent verification (e.g., S3 Inventory) if a bucket is changing during the run or if an error would be costly, (5) keep generic environment variables (`RECURSIVE`, `JSON`, `SORT`, etc.) unset and guard against empty shell variables (`s3ls "$VAR"`), and (6) treat non-Amazon S3-compatible services as untested.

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
