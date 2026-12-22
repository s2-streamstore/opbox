use crate::app::control::{DaemonWarning, StreamRetentionSummary};
use crate::types::WorkspaceId;
use eyre::eyre;
use s2_sdk::error::{AppendError, ReadError, RequestError, ServerError};
use s2_sdk::types::{
    BasinConfig, BasinName, CreateStreamInput, RetentionPolicy, RetryConfig, S2Config, S2Endpoints,
    StreamConfig, StreamName,
};
use s2_sdk::{S2, S2Basin};
use std::str::FromStr;
use tracing::warn;

use super::user_config::UserConfig;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct S2ConnectionConfig {
    pub access_token: String,
    pub account_endpoint: Option<String>,
    pub basin_endpoint: Option<String>,
}

impl S2ConnectionConfig {
    pub fn from_user_config(user_config: &UserConfig) -> eyre::Result<Self> {
        Self::from_workspace_or_user_config(&UserConfig::default(), None, None, user_config)
    }

    pub fn from_workspace_or_user_config(
        workspace_config: &UserConfig,
        metadata_account_endpoint: Option<&str>,
        metadata_basin_endpoint: Option<&str>,
        user_config: &UserConfig,
    ) -> eyre::Result<Self> {
        let access_token = workspace_config
            .access_token
            .clone()
            .or_else(|| user_config.access_token.clone())
            .ok_or_else(|| {
                eyre!(
                    "no S2 access token configured; run `ob config set access-token <token>` \
                     or `ob config --workspace set access-token <token>`"
                )
            })?;
        Ok(Self {
            access_token,
            account_endpoint: workspace_config
                .account_endpoint
                .clone()
                .or_else(|| metadata_account_endpoint.map(str::to_owned))
                .or_else(|| user_config.account_endpoint.clone()),
            basin_endpoint: workspace_config
                .basin_endpoint
                .clone()
                .or_else(|| metadata_basin_endpoint.map(str::to_owned))
                .or_else(|| user_config.basin_endpoint.clone()),
        })
    }

    pub fn endpoint_pair_for_metadata(&self) -> (Option<String>, Option<String>) {
        match (&self.account_endpoint, &self.basin_endpoint) {
            (Some(account_endpoint), Some(basin_endpoint)) => {
                (Some(account_endpoint.clone()), Some(basin_endpoint.clone()))
            }
            _ => (None, None),
        }
    }
}

pub fn s2_client_from_config(connection: &S2ConnectionConfig) -> eyre::Result<S2> {
    let mut config =
        S2Config::new(&connection.access_token).with_retry(RetryConfig::new().with_max_attempts(5));

    match (&connection.account_endpoint, &connection.basin_endpoint) {
        (Some(account_endpoint), Some(basin_endpoint)) => {
            config = config.with_endpoints(S2Endpoints::new(account_endpoint, basin_endpoint)?);
        }
        (Some(_), None) => {
            warn!(
                "S2 account endpoint is set but basin endpoint is not; using default S2 endpoints"
            );
        }
        (None, Some(_)) => {
            warn!(
                "S2 basin endpoint is set but account endpoint is not; using default S2 endpoints"
            );
        }
        (None, None) => {}
    }

    Ok(S2::new(config)?)
}

fn server_error_is_connectivity(err: &ServerError) -> bool {
    err.is_retryable()
        || matches!(
            err.code.as_deref(),
            Some(
                "client_hangup"
                    | "hot_server"
                    | "other"
                    | "rate_limited"
                    | "request_timeout"
                    | "storage"
                    | "transaction_conflict"
                    | "unavailable"
                    | "upstream_timeout"
            )
        )
}

#[allow(unreachable_patterns)]
pub fn request_error_is_connectivity(error: &RequestError) -> bool {
    match error {
        RequestError::Connect(_) | RequestError::ConnectionLost(_) | RequestError::Timeout(_) => {
            true
        }
        RequestError::Server(err) => server_error_is_connectivity(err),
        RequestError::AccessTokenProvider(_) => error.is_retryable(),
        RequestError::Validation(_)
        | RequestError::Protocol(_)
        | RequestError::ClientClosed(_)
        | RequestError::Aborted(_) => false,
        _ => false,
    }
}

#[allow(unreachable_patterns)]
pub fn read_error_is_connectivity(error: &ReadError) -> bool {
    match error {
        ReadError::Connect(_) | ReadError::ConnectionLost(_) | ReadError::Timeout(_) => true,
        ReadError::Server(err) => server_error_is_connectivity(err),
        ReadError::AccessTokenProvider(_) => error.is_retryable(),
        ReadError::ReadUnwritten(_)
        | ReadError::Validation(_)
        | ReadError::Protocol(_)
        | ReadError::ClientClosed(_)
        | ReadError::Aborted(_) => false,
        _ => false,
    }
}

#[allow(unreachable_patterns)]
pub fn append_error_is_connectivity(error: &AppendError) -> bool {
    match error {
        AppendError::Connect(_) | AppendError::ConnectionLost(_) | AppendError::Timeout(_) => true,
        AppendError::Server(err) => server_error_is_connectivity(err),
        AppendError::IndefiniteAppend(err) => {
            append_error_is_connectivity(err.final_attempt_error())
        }
        AppendError::SessionClosed(err) => err.failure().is_some_and(append_error_is_connectivity),
        AppendError::AccessTokenProvider(_) => error.is_retryable(),
        AppendError::SeqNumMismatch(_)
        | AppendError::FencingTokenMismatch(_)
        | AppendError::Validation(_)
        | AppendError::Protocol(_)
        | AppendError::ClientClosed(_)
        | AppendError::Aborted(_) => false,
        _ => false,
    }
}

pub fn report_is_s2_connectivity(error: &eyre::Report) -> bool {
    error
        .downcast_ref::<RequestError>()
        .is_some_and(request_error_is_connectivity)
        || error
            .downcast_ref::<ReadError>()
            .is_some_and(read_error_is_connectivity)
}

pub async fn s2_basin_from_config(
    basin: BasinName,
    connection: &S2ConnectionConfig,
) -> eyre::Result<S2Basin> {
    let s2 = s2_client_from_config(connection)?;
    Ok(s2.basin(basin))
}

pub fn ops_stream_name(workspace_id: &WorkspaceId) -> eyre::Result<StreamName> {
    StreamName::from_str(&format!("{}/ops", workspace_id.0)).map_err(|err| {
        eyre!(
            "invalid ops stream name for workspace {}: {err}",
            workspace_id.0
        )
    })
}

pub async fn create_workspace_stream(
    s2_basin: &S2Basin,
    workspace_id: &WorkspaceId,
) -> eyre::Result<()> {
    let stream_name = ops_stream_name(workspace_id)?;
    match s2_basin
        .create_stream(CreateStreamInput::new(stream_name))
        .await
    {
        Ok(_) => Ok(()),
        Err(RequestError::Server(err))
            if err.code.as_deref() == Some("resource_already_exists") =>
        {
            Err(eyre!("workspace {} already exists", workspace_id.0))
        }
        Err(err) => Err(err.into()),
    }
}

pub async fn ensure_workspace_stream_exists(
    s2_basin: &S2Basin,
    workspace_id: &WorkspaceId,
) -> eyre::Result<()> {
    let stream_name = ops_stream_name(workspace_id)?;
    let stream = s2_basin.stream(stream_name);
    match stream.check_tail().await {
        Ok(_) => Ok(()),
        Err(ReadError::Server(err)) if err.code.as_deref() == Some("stream_not_found") => {
            Err(eyre!("workspace {} does not exist", workspace_id.0))
        }
        Err(err) => Err(err.into()),
    }
}

pub async fn workspace_stream_retention_warning(
    s2_basin: &S2Basin,
    workspace_id: &WorkspaceId,
) -> eyre::Result<Option<DaemonWarning>> {
    let stream_name = ops_stream_name(workspace_id)?;
    let config = s2_basin.get_stream_config(stream_name).await?;
    Ok(stream_config_retention_warning(&config))
}

pub fn stream_config_retention_warning(config: &StreamConfig) -> Option<DaemonWarning> {
    retention_warning_summary(config.retention_policy())
        .map(|retention| DaemonWarning::OpsStreamRetentionNotInfinite { retention })
}

pub async fn basin_default_stream_retention_warning(
    s2: &S2,
    basin: BasinName,
) -> eyre::Result<Option<DaemonWarning>> {
    let config = s2.get_basin_config(basin).await?;
    Ok(basin_config_retention_warning(&config))
}

pub fn basin_config_retention_warning(config: &BasinConfig) -> Option<DaemonWarning> {
    let retention_policy = config
        .default_stream_config()
        .and_then(StreamConfig::retention_policy);

    retention_warning_summary(retention_policy)
        .map(|retention| DaemonWarning::BasinDefaultStreamRetentionNotInfinite { retention })
}

fn retention_warning_summary(
    retention_policy: Option<&RetentionPolicy>,
) -> Option<StreamRetentionSummary> {
    match retention_policy {
        Some(RetentionPolicy::Infinite) => None,
        Some(RetentionPolicy::AgeSecs(seconds)) => {
            Some(StreamRetentionSummary::Age { seconds: *seconds })
        }
        Some(_) | None => Some(StreamRetentionSummary::Unspecified),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn connection_config_prefers_workspace_then_metadata_then_user_config() -> eyre::Result<()> {
        let user_config = UserConfig {
            access_token: Some("global-token".to_string()),
            account_endpoint: Some("global-account.s2.test".to_string()),
            basin_endpoint: Some("{basin}.global.s2.test".to_string()),
            ..UserConfig::default()
        };
        let workspace_config = UserConfig {
            access_token: Some("workspace-token".to_string()),
            account_endpoint: Some("workspace-account.s2.test".to_string()),
            ..UserConfig::default()
        };

        let connection = S2ConnectionConfig::from_workspace_or_user_config(
            &workspace_config,
            Some("metadata-account.s2.test"),
            Some("{basin}.metadata.s2.test"),
            &user_config,
        )?;

        assert_eq!(connection.access_token, "workspace-token");
        assert_eq!(
            connection.account_endpoint.as_deref(),
            Some("workspace-account.s2.test")
        );
        assert_eq!(
            connection.basin_endpoint.as_deref(),
            Some("{basin}.metadata.s2.test")
        );

        Ok(())
    }

    #[test]
    fn connection_config_requires_access_token() {
        let error = S2ConnectionConfig::from_workspace_or_user_config(
            &UserConfig::default(),
            None,
            None,
            &UserConfig::default(),
        )
        .expect_err("missing access token should fail");

        assert!(
            error.to_string().contains("no S2 access token configured"),
            "unexpected error: {error}"
        );
    }

    #[test]
    fn stream_config_retention_warning_flags_non_infinite_retention() {
        assert_eq!(
            stream_config_retention_warning(
                &StreamConfig::new().with_retention_policy(RetentionPolicy::Infinite)
            ),
            None
        );

        assert_eq!(
            stream_config_retention_warning(
                &StreamConfig::new().with_retention_policy(RetentionPolicy::AgeSecs(86_400))
            ),
            Some(DaemonWarning::OpsStreamRetentionNotInfinite {
                retention: StreamRetentionSummary::Age { seconds: 86_400 }
            })
        );

        assert_eq!(
            stream_config_retention_warning(&StreamConfig::new()),
            Some(DaemonWarning::OpsStreamRetentionNotInfinite {
                retention: StreamRetentionSummary::Unspecified
            })
        );
    }

    #[test]
    fn basin_config_retention_warning_flags_non_infinite_default_stream_retention() {
        assert_eq!(
            basin_config_retention_warning(&BasinConfig::new().with_default_stream_config(
                StreamConfig::new().with_retention_policy(RetentionPolicy::Infinite)
            )),
            None
        );

        assert_eq!(
            basin_config_retention_warning(&BasinConfig::new().with_default_stream_config(
                StreamConfig::new().with_retention_policy(RetentionPolicy::AgeSecs(3_600))
            )),
            Some(DaemonWarning::BasinDefaultStreamRetentionNotInfinite {
                retention: StreamRetentionSummary::Age { seconds: 3_600 }
            })
        );

        assert_eq!(
            basin_config_retention_warning(&BasinConfig::new()),
            Some(DaemonWarning::BasinDefaultStreamRetentionNotInfinite {
                retention: StreamRetentionSummary::Unspecified
            })
        );
    }
}
