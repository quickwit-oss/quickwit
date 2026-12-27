// Copyright 2021-Present Datadog, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! AWS IAM database authentication for Amazon RDS and Aurora.
//!
//! A signed token takes the place of the password. The database only checks it when a connection
//! opens, so open connections outlive the token they were opened with.
//!
//! See <https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/UsingWithRDS.IAMDBAuth.html>.

use std::time::Duration;

use aws_config::SdkConfig;
use aws_sdk_rds::auth_token::{AuthTokenGenerator, Config};
use aws_sdk_rds::error::BoxError;
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use sqlx::postgres::{PgConnectOptions, PgSslMode};
use sqlx::{Pool, Postgres};
use tokio_util::task::AbortOnDropHandle;
use tracing::error;

/// Tokens are valid for 15 minutes, or until the credentials that signed them expire if that comes
/// first. EC2 can hand out credentials that expire in 5 minutes, so this must stay well below that.
const TOKEN_REFRESH_INTERVAL: Duration = Duration::from_mins(1);

/// Everything but the characters that SigV4 leaves unencoded.
const USERNAME_ENCODE_SET: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'.')
    .remove(b'_')
    .remove(b'~');

/// Returns `connect_options` with a newly signed token as the password.
pub(super) async fn with_auth_token(
    connect_options: PgConnectOptions,
    aws_config: &SdkConfig,
) -> Result<PgConnectOptions, BoxError> {
    // Without a region, `AuthTokenGenerator` signs for `us-east-1`, and the database rejects the
    // token without saying why.
    if aws_config.region().is_none() {
        return Err("AWS region is not set".into());
    }
    // `AuthTokenGenerator` inserts the username in a URL as is, and panics if the URL is invalid.
    let username = utf8_percent_encode(connect_options.get_username(), USERNAME_ENCODE_SET);
    let token_config = Config::builder()
        .hostname(connect_options.get_host())
        .port(connect_options.get_port().into())
        .username(username.to_string())
        .build()?;
    let auth_token = AuthTokenGenerator::new(token_config)
        .auth_token(aws_config)
        .await?;

    // The token is sent as is, so always encrypt the connection, and verify the server unless
    // `sslmode` explicitly asks for less.
    let ssl_mode = match connect_options.get_ssl_mode() {
        PgSslMode::Disable | PgSslMode::Allow | PgSslMode::Prefer => PgSslMode::VerifyFull,
        ssl_mode => ssl_mode,
    };
    Ok(connect_options
        .password(auth_token.as_str())
        .ssl_mode(ssl_mode))
}

/// Keeps a valid token in the pool for the connections it opens later, until the returned handle is
/// dropped.
pub(super) fn spawn_auth_token_refresh(
    pool: Pool<Postgres>,
    connect_options: PgConnectOptions,
    aws_config: SdkConfig,
) -> AbortOnDropHandle<()> {
    AbortOnDropHandle::new(tokio::spawn(async move {
        loop {
            tokio::time::sleep(TOKEN_REFRESH_INTERVAL).await;

            match with_auth_token(connect_options.clone(), &aws_config).await {
                Ok(connect_options) => pool.set_connect_options(connect_options),
                Err(error) => error!(error=?error, "failed to refresh AWS IAM database token"),
            }
        }
    }))
}

#[cfg(test)]
mod tests {
    use std::str::FromStr;

    use aws_sdk_rds::config::{Credentials, Region};
    use percent_encoding::percent_decode_str;
    use quickwit_aws::aws_behavior_version;
    use sqlx::ConnectOptions;

    use super::super::metrics::MetastoreKind;
    use super::super::pool::TrackedPool;
    use super::*;

    async fn aws_config_for_test() -> SdkConfig {
        let credentials = Credentials::new(
            "test-key-id",
            "test-secret-key",
            Some("test-session-token".to_string()),
            None,
            "test",
        );
        aws_config::defaults(aws_behavior_version())
            .credentials_provider(credentials)
            .region(Region::new("eu-west-1"))
            .load()
            .await
    }

    // `PgConnectOptions` has no getter for the password.
    fn password(connect_options: &PgConnectOptions) -> String {
        let connection_url = connect_options.to_url_lossy();
        percent_decode_str(connection_url.password().unwrap())
            .decode_utf8()
            .unwrap()
            .into_owned()
    }

    #[tokio::test]
    async fn test_with_auth_token_sets_token_as_password() {
        let connect_options = PgConnectOptions::from_str(
            "postgres://quickwit:password@metastore.example.com:5433/quickwit",
        )
        .unwrap();
        let connect_options = with_auth_token(connect_options, &aws_config_for_test().await)
            .await
            .unwrap();
        assert_eq!(connect_options.get_host(), "metastore.example.com");
        assert_eq!(connect_options.get_username(), "quickwit");
        assert_eq!(connect_options.get_database(), Some("quickwit"));

        let auth_token = password(&connect_options);
        assert!(
            auth_token.starts_with("metastore.example.com:5433/?Action=connect&DBUser=quickwit&")
        );
        assert!(auth_token.contains("%2Feu-west-1%2Frds-db%2Faws4_request"));
        assert!(auth_token.contains("&X-Amz-Security-Token=test-session-token"));
    }

    #[tokio::test]
    async fn test_with_auth_token_encodes_username() {
        let connect_options =
            PgConnectOptions::from_str("postgres://quick%20wit%26co@metastore.example.com")
                .unwrap();
        let connect_options = with_auth_token(connect_options, &aws_config_for_test().await)
            .await
            .unwrap();
        assert_eq!(connect_options.get_username(), "quick wit&co");
        assert!(password(&connect_options).contains("&DBUser=quick%20wit%26co&"));
    }

    #[tokio::test]
    async fn test_with_auth_token_requires_tls() {
        let aws_config = aws_config_for_test().await;

        for (query, expected_ssl_mode) in [
            ("", "VerifyFull"),
            ("?sslmode=disable", "VerifyFull"),
            ("?sslmode=require", "Require"),
            ("?sslmode=verify-ca", "VerifyCa"),
            ("?sslmode=verify-full", "VerifyFull"),
        ] {
            let connection_uri =
                format!("postgres://quickwit@metastore.example.com/quickwit{query}");
            let connect_options = PgConnectOptions::from_str(&connection_uri).unwrap();
            let connect_options = with_auth_token(connect_options, &aws_config).await.unwrap();
            let ssl_mode = format!("{:?}", connect_options.get_ssl_mode());
            assert_eq!(ssl_mode, expected_ssl_mode, "{connection_uri}");
        }
    }

    #[tokio::test]
    async fn test_with_auth_token_requires_region() {
        let aws_config = SdkConfig::builder().build();
        let error = with_auth_token(PgConnectOptions::new(), &aws_config)
            .await
            .unwrap_err();
        assert_eq!(error.to_string(), "AWS region is not set");
    }

    #[tokio::test]
    async fn test_auth_token_refresh() {
        let aws_config = aws_config_for_test().await;
        let connect_options =
            PgConnectOptions::from_str("postgres://quickwit:expired@metastore.example.com")
                .unwrap();
        let pool = Pool::connect_lazy_with(connect_options.clone());

        tokio::time::pause();
        let _refresh_handle = spawn_auth_token_refresh(pool.clone(), connect_options, aws_config);

        tokio::time::sleep(TOKEN_REFRESH_INTERVAL - Duration::from_secs(1)).await;
        assert_eq!(password(&pool.connect_options()), "expired");

        tokio::time::sleep(Duration::from_secs(2)).await;
        assert!(password(&pool.connect_options()).starts_with("metastore.example.com:5432/?"));
    }

    #[tokio::test]
    async fn test_auth_token_refresh_stops_with_pool() {
        let aws_config = aws_config_for_test().await;
        let connect_options = PgConnectOptions::new();
        let pool = Pool::connect_lazy_with(connect_options.clone());
        let close_event = pool.close_event();
        let refresh_handle = spawn_auth_token_refresh(pool.clone(), connect_options, aws_config);

        drop(TrackedPool::new(
            pool,
            MetastoreKind::Primary,
            Some(refresh_handle),
        ));
        tokio::time::timeout(Duration::from_secs(5), close_event)
            .await
            .expect("the refresh task should not keep the pool open");
    }
}
