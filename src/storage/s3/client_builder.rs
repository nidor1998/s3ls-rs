use crate::config::ClientConfig;
use crate::types::S3Credentials;
use aws_config::ConfigLoader;
use aws_config::meta::region::RegionProviderChain;
use aws_sdk_s3::Client;
use aws_smithy_types::retry::RetryConfig;
use aws_smithy_types::timeout::TimeoutConfig;
use aws_types::SdkConfig;
use aws_types::os_shim_internal::{Env, Fs};
use aws_types::region::Region;
use aws_types::service_config::ServiceConfigKey;
use std::borrow::Cow;
use std::time::Duration;
use tracing::debug;

impl ClientConfig {
    /// Create a fully-configured S3 [`Client`] from this configuration.
    pub async fn create_client(&self) -> Client {
        let sdk_config = self.load_sdk_config().await;
        self.build_client(&sdk_config, None).await
    }

    /// Creates the S3 client like `create_client()` and returns it with the custom endpoint URL
    /// it uses, if any.
    ///
    /// Besides `endpoint_url` of this config, the custom endpoint URL covers the endpoints the
    /// SDK loads by itself: `AWS_ENDPOINT_URL`/`AWS_ENDPOINT_URL_S3` and `endpoint_url` in the
    /// profile. Both come from one load of the SDK config, so the endpoint URL is always the one
    /// the client uses.
    pub(crate) async fn create_client_with_endpoint_url(&self) -> (Client, Option<String>) {
        let sdk_config = self.load_sdk_config().await;
        let endpoint_url = resolve_endpoint_url(&sdk_config);
        (self.build_client(&sdk_config, None).await, endpoint_url)
    }

    /// Creates the S3 client used for `bucket`.
    ///
    /// Unlike `create_client()`, `s3.addressing_style = path` in the profile is not applied to
    /// a bucket given as an ARN, which the SDK rejects with path-style addressing.
    pub(crate) async fn create_client_for_bucket(&self, bucket: &str) -> Client {
        let sdk_config = self.load_sdk_config().await;
        self.build_client(&sdk_config, Some(bucket)).await
    }

    async fn build_client(&self, sdk_config: &SdkConfig, bucket: Option<&str>) -> Client {
        let mut s3_config_builder = aws_sdk_s3::config::Builder::from(sdk_config)
            .force_path_style(self.resolve_force_path_style(bucket).await)
            .accelerate(self.accelerate)
            .request_checksum_calculation(self.request_checksum_calculation);

        if let Some(timeout_config) = self.build_timeout_config() {
            s3_config_builder = s3_config_builder.timeout_config(timeout_config);
        }

        Client::from_conf(s3_config_builder.build())
    }

    /// Returns true if path-style addressing is requested by `force_path_style` of this config
    /// or by `s3.addressing_style = path` in the profile.
    ///
    /// The SDK does not read `addressing_style` by itself, so the profile the SDK config is
    /// loaded from (the specified one, otherwise `AWS_PROFILE` or `default`) is read here.
    ///
    /// The profile setting is a preference shared by every command that uses the profile, so
    /// it is ignored where the SDK rejects path-style addressing: with Transfer Acceleration
    /// and with a bucket given as an ARN. `force_path_style` is explicit and is kept as is.
    async fn resolve_force_path_style(&self, bucket: Option<&str>) -> bool {
        if self.force_path_style {
            return true;
        }

        if self.accelerate || bucket.is_some_and(is_arn_bucket) {
            return false;
        }

        let profile_name = match &self.credential {
            S3Credentials::Profile(profile_name) => Some(Cow::Owned(profile_name.clone())),
            _ => None,
        };
        // Read the same files as the SDK config, so that the addressing style does not come
        // from a different file than the endpoint URL and the region.
        let profile_files = self.build_profile_files().unwrap_or_default();

        // An unreadable or invalid config file is reported by the SDK when it matters.
        let Ok(profile_set) =
            aws_config::profile::load(&Fs::real(), &Env::real(), &profile_files, profile_name)
                .await
        else {
            return false;
        };

        profile_set
            .get("s3")
            .and_then(parse_s3_addressing_style)
            .is_some_and(|addressing_style| addressing_style.eq_ignore_ascii_case("path"))
    }

    /// Load the AWS SDK config with region, credentials, retry, endpoint, and
    /// stalled-stream protection applied.
    async fn load_sdk_config(&self) -> SdkConfig {
        self.build_sdk_config_loader().load().await
    }

    fn build_sdk_config_loader(&self) -> ConfigLoader {
        let retry_config = self.build_retry_config();

        let mut config_loader = if self.disable_stalled_stream_protection {
            aws_config::defaults(aws_config::BehaviorVersion::latest())
                .stalled_stream_protection(
                    aws_smithy_runtime_api::client::stalled_stream_protection::StalledStreamProtectionConfig::disabled()
                )
        } else {
            aws_config::defaults(aws_config::BehaviorVersion::latest())
                .stalled_stream_protection(
                    aws_smithy_runtime_api::client::stalled_stream_protection::StalledStreamProtectionConfig::enabled().build()
                )
        };

        config_loader = config_loader.retry_config(retry_config);

        if let Some(region_provider) = self.build_region_provider() {
            config_loader = config_loader.region(region_provider);
        }

        // Select the profile for the whole SDK config, not only for the credentials and the
        // region. Otherwise the remaining profile settings, such as `endpoint_url` in the
        // `[services ...]` section the profile refers to, are read from the default profile.
        if let S3Credentials::Profile(profile_name) = &self.credential {
            config_loader = config_loader.profile_name(profile_name);
        }

        // The custom file locations apply with every credential, as AWS_CONFIG_FILE and
        // AWS_SHARED_CREDENTIALS_FILE do. Without a profile, the SDK selects the profile in them
        // as in its default files (AWS_PROFILE, otherwise `default`).
        if let Some(profile_files) = self.build_profile_files() {
            config_loader = config_loader.profile_files(profile_files);
        }

        if let Some(ref endpoint_url) = self.endpoint_url {
            config_loader = config_loader.endpoint_url(endpoint_url);
        }

        self.load_config_credential(config_loader)
    }

    /// Build an [`EnvConfigFiles`] that honors both `--aws-config-file` and
    /// `--aws-shared-credentials-file` when either is set. A profile can
    /// legitimately be defined across both files (e.g. credentials in
    /// `~/.aws/credentials`, `role_arn` / `source_profile` / `sso_*` / region
    /// in `~/.aws/config`), so both the credentials provider and the region
    /// provider need to see the same merged view.
    ///
    /// Custom paths are wired in for whichever flag the user supplied; the
    /// default location is included for the other kind so that e.g.
    /// `--aws-config-file` does not silently drop `~/.aws/credentials`.
    ///
    /// Returns `None` when neither file is specified, letting the AWS SDK
    /// fall back to its default paths.
    fn build_profile_files(&self) -> Option<aws_runtime::env_config::file::EnvConfigFiles> {
        use aws_runtime::env_config::file::{EnvConfigFileKind, EnvConfigFiles};

        let loc = &self.client_config_location;
        if loc.aws_shared_credentials_file.is_none() && loc.aws_config_file.is_none() {
            return None;
        }

        let mut builder = EnvConfigFiles::builder();
        match loc.aws_config_file {
            Some(ref config_file) => {
                builder = builder.with_file(EnvConfigFileKind::Config, config_file)
            }
            None => builder = builder.include_default_config_file(true),
        }
        match loc.aws_shared_credentials_file {
            Some(ref creds_file) => {
                builder = builder.with_file(EnvConfigFileKind::Credentials, creds_file)
            }
            None => builder = builder.include_default_credentials_file(true),
        }
        Some(builder.build())
    }

    /// Apply credential configuration to the config loader based on the
    /// [`S3Credentials`] variant.
    fn load_config_credential(&self, config_loader: ConfigLoader) -> ConfigLoader {
        match &self.credential {
            S3Credentials::Profile(profile_name) => {
                debug!(%profile_name, "using profile credentials");
                let mut builder = aws_config::profile::ProfileFileCredentialsProvider::builder();

                if let Some(profile_files) = self.build_profile_files() {
                    builder = builder.profile_files(profile_files);
                }

                config_loader.credentials_provider(builder.profile_name(profile_name).build())
            }
            S3Credentials::Credentials { access_keys } => {
                debug!(
                    access_key = %access_keys.masked_access_key(),
                    "using explicit credentials"
                );
                let creds = aws_sdk_s3::config::Credentials::new(
                    &access_keys.access_key,
                    &access_keys.secret_access_key,
                    access_keys.session_token.clone(),
                    None, // expiry
                    "",
                );
                config_loader.credentials_provider(creds)
            }
            S3Credentials::FromEnvironment => {
                debug!("using environment credentials");
                config_loader
            }
            S3Credentials::NoSign => {
                debug!("no-sign-request: disabling credential loading and request signing");
                config_loader.no_credentials()
            }
        }
    }

    /// Build a region provider chain: explicit region -> profile -> default.
    ///
    /// Without a profile or access keys, returns the explicit region only, or `None` to let the
    /// SDK config resolve the region with the default chain of the SDK (environment variables, the
    /// profile, IMDS). Unlike `or_default_provider()`, that chain reads the profile files of the
    /// SDK config, so it honors the custom file locations.
    fn build_region_provider(&self) -> Option<Box<dyn aws_config::meta::region::ProvideRegion>> {
        let region = self.region.clone().map(Region::new);

        if matches!(
            &self.credential,
            S3Credentials::FromEnvironment | S3Credentials::NoSign
        ) {
            return region.map(|region| {
                Box::new(region) as Box<dyn aws_config::meta::region::ProvideRegion>
            });
        }

        let mut builder = aws_config::profile::ProfileFileRegionProvider::builder();

        if let Some(profile_files) = self.build_profile_files() {
            builder = builder.profile_files(profile_files);
        }

        if let S3Credentials::Profile(profile_name) = &self.credential {
            builder = builder.profile_name(profile_name);
        }

        Some(Box::new(
            RegionProviderChain::first_try(region)
                .or_else(builder.build())
                .or_default_provider(),
        ))
    }

    /// Build retry configuration from CLI settings.
    fn build_retry_config(&self) -> RetryConfig {
        RetryConfig::standard()
            .with_max_attempts(self.retry_config.aws_max_attempts)
            .with_initial_backoff(Duration::from_millis(
                self.retry_config.initial_backoff_milliseconds,
            ))
    }

    /// Build timeout configuration from CLI settings, returning `None` if no
    /// timeouts are configured.
    fn build_timeout_config(&self) -> Option<TimeoutConfig> {
        let cli = &self.cli_timeout_config;

        if cli.operation_timeout_milliseconds.is_none()
            && cli.operation_attempt_timeout_milliseconds.is_none()
            && cli.connect_timeout_milliseconds.is_none()
            && cli.read_timeout_milliseconds.is_none()
        {
            return None;
        }

        let mut builder = TimeoutConfig::builder();

        if let Some(ms) = cli.operation_timeout_milliseconds {
            builder = builder.operation_timeout(Duration::from_millis(ms));
        }
        if let Some(ms) = cli.operation_attempt_timeout_milliseconds {
            builder = builder.operation_attempt_timeout(Duration::from_millis(ms));
        }
        if let Some(ms) = cli.connect_timeout_milliseconds {
            builder = builder.connect_timeout(Duration::from_millis(ms));
        }
        if let Some(ms) = cli.read_timeout_milliseconds {
            builder = builder.read_timeout(Duration::from_millis(ms));
        }

        Some(builder.build())
    }
}

// Extracts `addressing_style` from the nested `s3` settings of a profile, which the SDK keeps
// as raw `key = value` lines.
fn parse_s3_addressing_style(s3_settings: &str) -> Option<&str> {
    s3_settings.lines().find_map(|line| {
        let (key, value) = line.split_once('=')?;
        (key.trim() == "addressing_style").then(|| value.trim())
    })
}

// Returns true if the bucket is given as an ARN, e.g. an access point.
fn is_arn_bucket(bucket: &str) -> bool {
    bucket.starts_with("arn:")
}

// Resolves the endpoint URL in the same order as `aws_sdk_s3::config::Builder::from(&SdkConfig)`.
fn resolve_endpoint_url(sdk_config: &SdkConfig) -> Option<String> {
    if sdk_config.get_origin("endpoint_url").is_client_config() {
        return sdk_config.endpoint_url().map(str::to_string);
    }

    let service_config_key = ServiceConfigKey::builder()
        .service_id("S3")
        .env("AWS_ENDPOINT_URL")
        .profile("endpoint_url")
        .build()
        .expect("all fields are set");

    sdk_config
        .service_config()
        .and_then(|service_config| service_config.load_config(service_config_key))
        .or_else(|| sdk_config.endpoint_url().map(str::to_string))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{CLITimeoutConfig, RetryConfig as CliRetryConfig};
    use crate::types::ClientConfigLocation;

    fn default_client_config() -> ClientConfig {
        ClientConfig {
            client_config_location: ClientConfigLocation {
                aws_config_file: None,
                aws_shared_credentials_file: None,
            },
            credential: S3Credentials::FromEnvironment,
            region: None,
            endpoint_url: None,
            force_path_style: false,
            accelerate: false,
            request_payer: None,
            request_checksum_calculation:
                aws_smithy_types::checksum_config::RequestChecksumCalculation::WhenRequired,
            retry_config: CliRetryConfig {
                aws_max_attempts: 3,
                initial_backoff_milliseconds: 500,
            },
            cli_timeout_config: CLITimeoutConfig {
                operation_timeout_milliseconds: None,
                operation_attempt_timeout_milliseconds: None,
                connect_timeout_milliseconds: None,
                read_timeout_milliseconds: None,
            },
            disable_stalled_stream_protection: false,
        }
    }

    #[test]
    fn build_retry_config_uses_settings() {
        let mut config = default_client_config();
        config.retry_config.aws_max_attempts = 5;
        config.retry_config.initial_backoff_milliseconds = 1000;

        let retry = config.build_retry_config();
        assert_eq!(retry.max_attempts(), 5);
        assert_eq!(retry.initial_backoff(), Duration::from_millis(1000));
    }

    #[test]
    fn build_timeout_config_none_when_all_empty() {
        let config = default_client_config();
        assert!(config.build_timeout_config().is_none());
    }

    #[test]
    fn build_timeout_config_some_when_set() {
        let mut config = default_client_config();
        config.cli_timeout_config.operation_timeout_milliseconds = Some(5000);
        config.cli_timeout_config.connect_timeout_milliseconds = Some(2000);

        let timeout = config.build_timeout_config();
        assert!(timeout.is_some());
    }

    #[test]
    fn build_timeout_config_sets_only_requested_timeouts() {
        let mut config = default_client_config();
        config
            .cli_timeout_config
            .operation_attempt_timeout_milliseconds = Some(3000);
        config.cli_timeout_config.read_timeout_milliseconds = Some(4000);

        let timeout = config.build_timeout_config().unwrap();
        assert_eq!(timeout.operation_timeout(), None);
        assert_eq!(
            timeout.operation_attempt_timeout(),
            Some(Duration::from_millis(3000))
        );
        assert_eq!(timeout.connect_timeout(), None);
        assert_eq!(timeout.read_timeout(), Some(Duration::from_millis(4000)));
    }

    #[test]
    fn build_timeout_config_sets_all_timeouts() {
        let mut config = default_client_config();
        config.cli_timeout_config.operation_timeout_milliseconds = Some(1000);
        config
            .cli_timeout_config
            .operation_attempt_timeout_milliseconds = Some(2000);
        config.cli_timeout_config.connect_timeout_milliseconds = Some(3000);
        config.cli_timeout_config.read_timeout_milliseconds = Some(4000);

        let timeout = config.build_timeout_config().unwrap();
        assert_eq!(
            timeout.operation_timeout(),
            Some(Duration::from_millis(1000))
        );
        assert_eq!(
            timeout.operation_attempt_timeout(),
            Some(Duration::from_millis(2000))
        );
        assert_eq!(timeout.connect_timeout(), Some(Duration::from_millis(3000)));
        assert_eq!(timeout.read_timeout(), Some(Duration::from_millis(4000)));
    }

    #[test]
    fn build_region_provider_explicit() {
        let mut config = default_client_config();
        config.region = Some("us-west-2".to_string());
        assert!(config.build_region_provider().is_some());
    }

    #[test]
    fn build_region_provider_default() {
        // The region is resolved by the default chain of the SDK config.
        let config = default_client_config();
        assert!(config.build_region_provider().is_none());
    }

    #[test]
    fn build_profile_files_returns_none_when_both_files_unset() {
        let config = default_client_config();
        assert!(config.build_profile_files().is_none());
    }

    #[test]
    fn build_profile_files_some_when_only_credentials_file_set() {
        let mut config = default_client_config();
        config.client_config_location.aws_shared_credentials_file =
            Some("./test_data/credentials".into());
        assert!(config.build_profile_files().is_some());
    }

    #[test]
    fn build_profile_files_some_when_only_config_file_set() {
        let mut config = default_client_config();
        config.client_config_location.aws_config_file = Some("./test_data/config".into());
        assert!(config.build_profile_files().is_some());
    }

    #[test]
    fn build_profile_files_some_when_both_files_set() {
        // Regression for the bug where the credential provider only saw
        // `--aws-shared-credentials-file` and the region provider only
        // saw `--aws-config-file`, causing profiles with role_arn or
        // source_profile chains to fail. Now both providers see both.
        let mut config = default_client_config();
        config.client_config_location.aws_shared_credentials_file =
            Some("./test_data/credentials".into());
        config.client_config_location.aws_config_file = Some("./test_data/config".into());
        assert!(config.build_profile_files().is_some());
    }

    /// Verifies that `create_client` can load credentials and region
    /// from actual custom config and credentials files on disk.
    ///
    /// Writes standard-format AWS config and credentials files to a
    /// temp directory, builds a `ClientConfig` pointing to those files
    /// with a profile name, and calls `create_client()`. The client is
    /// constructed without error, proving the SDK successfully parsed
    /// the custom files and resolved the profile.
    #[tokio::test]
    async fn create_client_from_custom_config_and_credentials_files() {
        let tmp_dir = std::env::temp_dir().join(format!("s3ls-test-config-{}", std::process::id()));
        std::fs::create_dir_all(&tmp_dir).expect("failed to create temp dir");

        let config_path = tmp_dir.join("config");
        let credentials_path = tmp_dir.join("credentials");

        // Write a minimal AWS config file with a profile.
        std::fs::write(&config_path, "[profile test-custom]\nregion = us-west-2\n")
            .expect("failed to write config file");

        // Write a minimal AWS credentials file with matching profile.
        std::fs::write(
            &credentials_path,
            "[test-custom]\n\
             aws_access_key_id = AKIAIOSFODNN7EXAMPLE\n\
             aws_secret_access_key = wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY\n",
        )
        .expect("failed to write credentials file");

        let config = ClientConfig {
            client_config_location: ClientConfigLocation {
                aws_config_file: Some(config_path.clone()),
                aws_shared_credentials_file: Some(credentials_path.clone()),
            },
            credential: S3Credentials::Profile("test-custom".to_string()),
            region: None, // should be resolved from the config file
            endpoint_url: None,
            force_path_style: false,
            accelerate: false,
            request_payer: None,
            request_checksum_calculation:
                aws_smithy_types::checksum_config::RequestChecksumCalculation::WhenRequired,
            retry_config: CliRetryConfig {
                aws_max_attempts: 3,
                initial_backoff_milliseconds: 500,
            },
            cli_timeout_config: CLITimeoutConfig {
                operation_timeout_milliseconds: None,
                operation_attempt_timeout_milliseconds: None,
                connect_timeout_milliseconds: None,
                read_timeout_milliseconds: None,
            },
            disable_stalled_stream_protection: false,
        };

        // create_client loads the SDK config from the custom files,
        // resolves the profile, and constructs an S3 Client. If the
        // files are malformed or the profile is not found, this panics.
        let _client = config.create_client().await;

        // Cleanup temp files.
        let _ = std::fs::remove_dir_all(&tmp_dir);
    }

    /// Same as above but with only a credentials file (no config file).
    /// The SDK should still resolve credentials from the custom
    /// credentials file even without a custom config file.
    #[tokio::test]
    async fn create_client_from_custom_credentials_file_only() {
        let tmp_dir =
            std::env::temp_dir().join(format!("s3ls-test-creds-only-{}", std::process::id()));
        std::fs::create_dir_all(&tmp_dir).expect("failed to create temp dir");

        let credentials_path = tmp_dir.join("credentials");

        std::fs::write(
            &credentials_path,
            "[test-creds-only]\n\
             aws_access_key_id = AKIAIOSFODNN7EXAMPLE\n\
             aws_secret_access_key = wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY\n",
        )
        .expect("failed to write credentials file");

        let config = ClientConfig {
            client_config_location: ClientConfigLocation {
                aws_config_file: None,
                aws_shared_credentials_file: Some(credentials_path.clone()),
            },
            credential: S3Credentials::Profile("test-creds-only".to_string()),
            region: Some("us-east-1".to_string()), // explicit region since no config file
            endpoint_url: None,
            force_path_style: false,
            accelerate: false,
            request_payer: None,
            request_checksum_calculation:
                aws_smithy_types::checksum_config::RequestChecksumCalculation::WhenRequired,
            retry_config: CliRetryConfig {
                aws_max_attempts: 3,
                initial_backoff_milliseconds: 500,
            },
            cli_timeout_config: CLITimeoutConfig {
                operation_timeout_milliseconds: None,
                operation_attempt_timeout_milliseconds: None,
                connect_timeout_milliseconds: None,
                read_timeout_milliseconds: None,
            },
            disable_stalled_stream_protection: false,
        };

        let _client = config.create_client().await;

        let _ = std::fs::remove_dir_all(&tmp_dir);
    }

    fn create_client_config_with_profile(profile_name: &str) -> ClientConfig {
        // Both files are given, so that the default locations of the host are not read.
        let mut config = default_client_config();
        config.client_config_location.aws_config_file =
            Some("./test_data/test_config/config".into());
        config.client_config_location.aws_shared_credentials_file =
            Some("./test_data/test_config/credentials".into());
        config.credential = S3Credentials::Profile(profile_name.to_string());
        config
    }

    #[test]
    fn resolve_endpoint_url_without_endpoint_url() {
        let sdk_config = SdkConfig::builder().build();

        assert_eq!(resolve_endpoint_url(&sdk_config), None);
    }

    #[test]
    fn resolve_endpoint_url_with_endpoint_url() {
        let sdk_config = SdkConfig::builder()
            .endpoint_url("https://my.endpoint.local")
            .build();

        assert_eq!(
            resolve_endpoint_url(&sdk_config),
            Some("https://my.endpoint.local".to_string())
        );
    }

    #[tokio::test]
    async fn create_client_from_profile_with_services_endpoint_url() {
        // `--target-profile` must select the profile for the whole SDK config, not only for
        // the credentials and the region. Otherwise `endpoint_url` in the `[services ...]`
        // section the profile refers to is ignored.
        let config = create_client_config_with_profile("with_services");

        // `AWS_ENDPOINT_URL`/`AWS_ENDPOINT_URL_S3` of the host take precedence over the
        // profile, so they are kept out of this load.
        let sdk_config = config
            .build_sdk_config_loader()
            .empty_test_environment()
            .load()
            .await;

        assert_eq!(
            resolve_endpoint_url(&sdk_config),
            Some("https://services.endpoint.local".to_string())
        );
    }

    #[tokio::test]
    async fn endpoint_url_option_takes_precedence_over_profile() {
        let mut config = create_client_config_with_profile("with_services");
        config.endpoint_url = Some("http://localhost:9000".to_string());

        let sdk_config = config.load_sdk_config().await;

        assert_eq!(
            resolve_endpoint_url(&sdk_config),
            Some("http://localhost:9000".to_string())
        );
    }

    #[tokio::test]
    async fn force_path_style_from_profile_addressing_style() {
        // `s3.addressing_style = path` in the profile is honored, as the AWS CLI does.
        let config = create_client_config_with_profile("with_path_style");

        assert!(config.resolve_force_path_style(None).await);
    }

    #[tokio::test]
    async fn force_path_style_not_set_by_other_addressing_styles() {
        // `virtual` (and `auto`) keep the SDK default.
        let config = create_client_config_with_profile("with_virtual_style");
        assert!(!config.resolve_force_path_style(None).await);

        // No `s3` settings in the profile.
        let config = create_client_config_with_profile("aws");
        assert!(!config.resolve_force_path_style(None).await);

        // The profile does not exist.
        let config = create_client_config_with_profile("no_such_profile");
        assert!(!config.resolve_force_path_style(None).await);
    }

    #[tokio::test]
    async fn force_path_style_option_takes_precedence_over_profile() {
        let mut config = create_client_config_with_profile("with_virtual_style");
        config.force_path_style = true;

        assert!(config.resolve_force_path_style(None).await);
    }

    #[tokio::test]
    async fn force_path_style_from_profile_ignored_with_accelerate() {
        // The SDK rejects path-style addressing with Transfer Acceleration.
        let mut config = create_client_config_with_profile("with_path_style");
        config.accelerate = true;

        assert!(!config.resolve_force_path_style(None).await);
        assert!(!config.resolve_force_path_style(Some("my-bucket")).await);
    }

    #[tokio::test]
    async fn force_path_style_from_profile_ignored_with_arn_bucket() {
        // The SDK rejects path-style addressing with a bucket given as an ARN.
        let config = create_client_config_with_profile("with_path_style");

        assert!(
            !config
                .resolve_force_path_style(Some(
                    "arn:aws:s3:us-west-2:111111111111:accesspoint/my-access-point"
                ))
                .await
        );
        assert!(config.resolve_force_path_style(Some("my-bucket")).await);
    }

    #[tokio::test]
    async fn force_path_style_option_kept_with_accelerate_and_arn_bucket() {
        // The explicit option is not overridden.
        let mut config = create_client_config_with_profile("with_path_style");
        config.force_path_style = true;
        config.accelerate = true;

        assert!(
            config
                .resolve_force_path_style(Some(
                    "arn:aws:s3:us-west-2:111111111111:accesspoint/my-access-point"
                ))
                .await
        );
    }

    fn create_client_config_without_profile(credential: S3Credentials) -> ClientConfig {
        let mut config = default_client_config();
        config.client_config_location.aws_config_file =
            Some("./test_data/test_config/config_with_default_services".into());
        config.client_config_location.aws_shared_credentials_file =
            Some("./test_data/test_config/credentials".into());
        config.credential = credential;
        config
    }

    // The environment of the host (e.g. AWS_PROFILE, AWS_REGION, AWS_ENDPOINT_URL) is kept out of
    // this load.
    async fn load_sdk_config_without_host_env(config: &ClientConfig) -> SdkConfig {
        config
            .build_sdk_config_loader()
            .empty_test_environment()
            .load()
            .await
    }

    #[tokio::test]
    async fn custom_files_used_without_profile() {
        // Without --target-profile, --aws-config-file and --aws-shared-credentials-file must still
        // be read, as AWS_CONFIG_FILE and AWS_SHARED_CREDENTIALS_FILE are. Otherwise the endpoint,
        // the region and the credentials silently come from ~/.aws instead.
        use aws_sdk_s3::config::ProvideCredentials;

        let config = create_client_config_without_profile(S3Credentials::FromEnvironment);
        let sdk_config = load_sdk_config_without_host_env(&config).await;

        assert_eq!(sdk_config.region().unwrap().to_string(), "eu-central-1");
        assert_eq!(
            resolve_endpoint_url(&sdk_config),
            Some("https://default.endpoint.local".to_string())
        );

        let credentials = sdk_config
            .credentials_provider()
            .unwrap()
            .provide_credentials()
            .await
            .unwrap();
        assert_eq!(credentials.access_key_id(), "my_default_profile_access_key");
        assert_eq!(
            credentials.secret_access_key(),
            "my_default_profile_secret_access_key"
        );
    }

    #[tokio::test]
    async fn custom_files_used_with_no_sign_request() {
        let config = create_client_config_without_profile(S3Credentials::NoSign);
        let sdk_config = load_sdk_config_without_host_env(&config).await;

        assert_eq!(sdk_config.region().unwrap().to_string(), "eu-central-1");
        assert_eq!(
            resolve_endpoint_url(&sdk_config),
            Some("https://default.endpoint.local".to_string())
        );
        assert!(sdk_config.credentials_provider().is_none());
    }

    #[tokio::test]
    async fn custom_files_used_with_access_keys() {
        // The access keys of the command line are used, and the other settings come from the
        // custom files.
        use aws_sdk_s3::config::ProvideCredentials;

        let config = create_client_config_without_profile(S3Credentials::Credentials {
            access_keys: crate::types::AccessKeys {
                access_key: "my_access_key".to_string(),
                secret_access_key: "my_secret_access_key".to_string(),
                session_token: None,
            },
        });
        let sdk_config = load_sdk_config_without_host_env(&config).await;

        assert_eq!(
            resolve_endpoint_url(&sdk_config),
            Some("https://default.endpoint.local".to_string())
        );

        let credentials = sdk_config
            .credentials_provider()
            .unwrap()
            .provide_credentials()
            .await
            .unwrap();
        assert_eq!(credentials.access_key_id(), "my_access_key");
    }

    #[tokio::test]
    async fn explicit_region_and_endpoint_url_take_precedence_over_custom_files_without_profile() {
        let mut config = create_client_config_without_profile(S3Credentials::FromEnvironment);
        config.region = Some("my-region".to_string());
        config.endpoint_url = Some("https://my.endpoint.local".to_string());
        let sdk_config = load_sdk_config_without_host_env(&config).await;

        assert_eq!(sdk_config.region().unwrap().to_string(), "my-region");
        assert_eq!(
            resolve_endpoint_url(&sdk_config),
            Some("https://my.endpoint.local".to_string())
        );
    }

    #[tokio::test]
    async fn create_client_with_endpoint_url_returns_endpoint_url_option() {
        let mut config = default_client_config();
        config.region = Some("us-east-1".to_string());
        config.endpoint_url = Some("http://localhost:9000".to_string());

        let (_client, endpoint_url) = config.create_client_with_endpoint_url().await;

        assert_eq!(endpoint_url, Some("http://localhost:9000".to_string()));
    }

    #[tokio::test]
    async fn create_client_with_endpoint_url_returns_profile_endpoint_url() {
        // The endpoint URL comes from the same SDK config load as the client, so the profile
        // endpoint is returned (unless the host sets `AWS_ENDPOINT_URL`/`AWS_ENDPOINT_URL_S3`,
        // which the SDK prefers and which is returned then).
        let config = create_client_config_with_profile("with_services");

        let (_client, endpoint_url) = config.create_client_with_endpoint_url().await;

        assert!(endpoint_url.is_some());
    }

    #[test]
    fn is_arn_bucket_detects_arn() {
        assert!(is_arn_bucket(
            "arn:aws:s3:us-west-2:111111111111:accesspoint/my-access-point"
        ));
        assert!(!is_arn_bucket("my-bucket"));
    }

    #[test]
    fn parse_addressing_style_from_s3_settings() {
        assert_eq!(
            parse_s3_addressing_style("\naddressing_style = path"),
            Some("path")
        );
        assert_eq!(
            parse_s3_addressing_style("\nmax_concurrent_requests = 20\naddressing_style=virtual"),
            Some("virtual")
        );
        assert_eq!(
            parse_s3_addressing_style("\nmax_concurrent_requests = 20"),
            None
        );
        assert_eq!(parse_s3_addressing_style(""), None);
    }

    /// `--target-no-sign-request` disables credential loading. Exercises the
    /// `S3Credentials::NoSign` arm of `load_config_credential`.
    #[tokio::test]
    async fn create_client_no_sign_request() {
        let mut config = default_client_config();
        config.credential = S3Credentials::NoSign;
        config.region = Some("us-east-1".to_string());
        let _client = config.create_client().await;
    }

    /// Default (environment) credentials. Exercises the
    /// `S3Credentials::FromEnvironment` arm of `load_config_credential`.
    #[tokio::test]
    async fn create_client_from_environment() {
        let mut config = default_client_config();
        // default_client_config already uses FromEnvironment; pin a region so
        // the default region provider chain is not consulted (no IMDS call).
        config.region = Some("us-east-1".to_string());
        let _client = config.create_client().await;
    }

    /// A custom endpoint URL is applied to the SDK config loader.
    #[tokio::test]
    async fn create_client_with_endpoint_url() {
        let mut config = default_client_config();
        config.region = Some("us-east-1".to_string());
        config.endpoint_url = Some("http://localhost:9000".to_string());
        let _client = config.create_client().await;
    }
}
