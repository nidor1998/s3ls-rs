use std::ffi::OsString;

/// Environment variables that were read into options in v1.5.0 or earlier, and the options.
///
/// Ignoring them could silently change what s3ls lists (e.g. without `FILTER_EXCLUDE_REGEX` or
/// `STORAGE_CLASS`), so they are rejected instead.
///
/// `AWS_CONFIG_FILE` and `AWS_SHARED_CREDENTIALS_FILE` are not included, because the AWS SDK still
/// reads them.
const REMOVED_ENV_VARS: &[(&str, &str)] = &[
    // Not read since v1.5.0.
    ("RECURSIVE", "--recursive"),
    ("MAX_DEPTH", "--max-depth"),
    ("SORT", "--sort"),
    ("REVERSE", "--reverse"),
    ("HEADER", "--header"),
    ("JSON", "--json"),
    ("TSV", "--tsv"),
    // Read up to v1.5.0.
    ("LIST_ALL_VERSIONS", "--all-versions"),
    ("HIDE_DELETE_MARKERS", "--hide-delete-markers"),
    ("BUCKET_NAME_PREFIX", "--bucket-name-prefix"),
    (
        "LIST_EXPRESS_ONE_ZONE_BUCKETS",
        "--list-express-one-zone-buckets",
    ),
    ("FILTER_INCLUDE_REGEX", "--filter-include-regex"),
    ("FILTER_EXCLUDE_REGEX", "--filter-exclude-regex"),
    ("FILTER_MTIME_BEFORE", "--filter-mtime-before"),
    ("FILTER_MTIME_AFTER", "--filter-mtime-after"),
    ("FILTER_SMALLER_SIZE", "--filter-smaller-size"),
    ("FILTER_LARGER_SIZE", "--filter-larger-size"),
    ("STORAGE_CLASS", "--storage-class"),
    ("NO_SORT", "--no-sort"),
    ("SUMMARIZE", "--summarize"),
    ("HUMAN_READABLE", "--human-readable"),
    ("SHOW_RELATIVE_PATH", "--show-relative-path"),
    ("SHOW_ETAG", "--show-etag"),
    ("SHOW_STORAGE_CLASS", "--show-storage-class"),
    ("SHOW_CHECKSUM_ALGORITHM", "--show-checksum-algorithm"),
    ("SHOW_CHECKSUM_TYPE", "--show-checksum-type"),
    ("SHOW_IS_LATEST", "--show-is-latest"),
    ("SHOW_OWNER", "--show-owner"),
    ("SHOW_RESTORE_STATUS", "--show-restore-status"),
    ("SHOW_BUCKET_ARN", "--show-bucket-arn"),
    ("SHOW_LOCAL_TIME", "--show-local-time"),
    ("SHOW_OBJECTS_ONLY", "--show-objects-only"),
    ("RAW_OUTPUT", "--raw-output"),
    ("ONE_LINE", "--one"),
    ("MAX_KEYS", "--max-keys"),
    ("AUTO_COMPLETE_SHELL", "--auto-complete-shell"),
];

/// Return an error if any removed environment variable is set, whatever its value is.
///
/// Values are not included in the error, because they may be sensitive.
pub(super) fn check_removed_env_vars(
    get_env: impl Fn(&str) -> Option<OsString>,
) -> Result<(), String> {
    let specified: Vec<String> = REMOVED_ENV_VARS
        .iter()
        .filter(|(name, _)| get_env(name).is_some())
        .map(|(name, option)| format!("  {name} ({option})"))
        .collect();

    if specified.is_empty() {
        return Ok(());
    }

    Err(format!(
        "the following environment variables are no longer supported:\n{}\n\n\
         Unset them, and specify the options on the command line instead if needed.\n",
        specified.join("\n")
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn no_removed_env_var_is_accepted() {
        assert!(check_removed_env_vars(|_| None).is_ok());
    }

    #[test]
    fn each_removed_env_var_is_rejected() {
        for (name, option) in REMOVED_ENV_VARS {
            let error =
                check_removed_env_vars(|env| (env == *name).then(|| OsString::from("false")))
                    .unwrap_err();
            assert!(error.contains(&format!("  {name} ({option})\n")));
        }
    }

    // The error message tells the user to use these options.
    #[test]
    fn removed_env_vars_match_options_not_read_from_env() {
        use crate::config::args::CLIArgs;
        use clap::CommandFactory;

        let command = CLIArgs::command();
        for (name, option) in REMOVED_ENV_VARS {
            let arg = command
                .get_arguments()
                .find(|arg| arg.get_long() == option.strip_prefix("--"))
                .unwrap_or_else(|| panic!("option {option} not found"));
            assert!(arg.get_env().is_none(), "{option} is read from {name}");
        }
    }
}
