use axum::{
    Json,
    extract::{Path, State},
    response::IntoResponse,
};

use super::ApiState;
use crate::{
    api::{EmptyJsonResponse, Result},
    limits::LimitsConfig,
};

pub async fn h_update_session_ratelimits(
    State(state): State<ApiState>,
    Json(limits): Json<LimitsConfig>,
) -> Result<impl IntoResponse> {
    state
        .api
        .session()
        .ratelimits
        .set_upload_bps(limits.upload_bps);
    state
        .api
        .session()
        .ratelimits
        .set_download_bps(limits.download_bps);
    Ok(Json(EmptyJsonResponse {}))
}

pub async fn h_get_session_ratelimits(State(state): State<ApiState>) -> Result<impl IntoResponse> {
    let config = state.api.session().ratelimits.get_config();
    Ok(Json(config))
}

pub async fn h_get_torrent_limits(
    State(state): State<ApiState>,
    Path(id): Path<crate::api::TorrentIdOrHash>,
) -> Result<impl IntoResponse> {
    Ok(Json(state.api.mgr_handle(id)?.limits()))
}

pub async fn h_set_torrent_limits(
    State(state): State<ApiState>,
    Path(id): Path<crate::api::TorrentIdOrHash>,
    Json(limits): Json<crate::limits::TorrentLimits>,
) -> Result<impl IntoResponse> {
    let torrent = state.api.mgr_handle(id)?;
    torrent.set_limits(limits);
    state
        .api
        .session()
        .try_update_persistence_metadata(&torrent)
        .await;
    Ok(Json(torrent.limits()))
}

pub async fn h_scrape_tracker(
    State(state): State<ApiState>,
    Path(id): Path<crate::api::TorrentIdOrHash>,
) -> Result<impl IntoResponse> {
    use crate::ScrapeError;
    use axum::http::StatusCode;
    let counts = state
        .api
        .mgr_handle(id)?
        .scrape_tracker()
        .await
        .map_err(|err| match err {
            ScrapeError::Inactive => (StatusCode::CONFLICT, "No active tracker"),
            ScrapeError::Unsupported => (
                StatusCode::UNPROCESSABLE_ENTITY,
                "The active tracker has no scrape endpoint",
            ),
            ScrapeError::Timeout => (
                StatusCode::GATEWAY_TIMEOUT,
                "The tracker did not respond in time",
            ),
            ScrapeError::Transport | ScrapeError::Response => (
                StatusCode::BAD_GATEWAY,
                "The tracker could not return peer counts",
            ),
        })?;
    Ok(Json(counts))
}

pub async fn h_reannounce(
    State(state): State<ApiState>,
    Path(id): Path<crate::api::TorrentIdOrHash>,
) -> Result<impl IntoResponse> {
    if !state.api.mgr_handle(id)?.reannounce() {
        return Err((axum::http::StatusCode::CONFLICT, "No active tracker").into());
    }
    Ok((axum::http::StatusCode::ACCEPTED, Json(EmptyJsonResponse {})))
}

pub async fn h_force_recheck(
    State(state): State<ApiState>,
    Path(id): Path<crate::api::TorrentIdOrHash>,
) -> Result<impl IntoResponse> {
    use axum::http::StatusCode;
    state
        .api
        .mgr_handle(id)?
        .force_recheck()
        .await
        .map_err(|err| match err {
            crate::RecheckError::Busy => {
                (StatusCode::CONFLICT, "Wait for initialization to finish")
            }
            _ => (
                StatusCode::INTERNAL_SERVER_ERROR,
                "Could not start the integrity check",
            ),
        })?;
    Ok((axum::http::StatusCode::ACCEPTED, Json(EmptyJsonResponse {})))
}

pub async fn h_get_file_priorities(
    State(state): State<ApiState>,
    Path(id): Path<crate::api::TorrentIdOrHash>,
) -> Result<impl IntoResponse> {
    Ok(Json(state.api.mgr_handle(id)?.file_priorities()))
}

pub async fn h_update_file_priorities(
    State(state): State<ApiState>,
    Path(id): Path<crate::api::TorrentIdOrHash>,
    Json(levels): Json<Vec<crate::FilePriority>>,
) -> Result<impl IntoResponse> {
    let torrent = state.api.mgr_handle(id)?;
    state
        .api
        .session()
        .update_file_priorities(&torrent, levels)
        .await
        .map_err(|_| {
            (
                axum::http::StatusCode::UNPROCESSABLE_ENTITY,
                "Send one priority per file",
            )
        })?;
    Ok(Json(torrent.file_priorities()))
}

pub async fn h_replace_trackers(
    State(state): State<ApiState>,
    Path(id): Path<crate::api::TorrentIdOrHash>,
    Json(tiers): Json<Option<Vec<Vec<url::Url>>>>,
) -> Result<impl IntoResponse> {
    use crate::TrackerEditError;
    use axum::http::StatusCode;
    let torrent = state.api.mgr_handle(id)?;
    state
        .api
        .session()
        .replace_tracker_tiers(&torrent, tiers)
        .await
        .map_err(|error| match error {
            TrackerEditError::Interrupted => (
                StatusCode::INTERNAL_SERVER_ERROR,
                "Tracker update interrupted",
            ),
            TrackerEditError::Missing => (StatusCode::NOT_FOUND, "Torrent removed"),
            TrackerEditError::Private => (
                StatusCode::CONFLICT,
                "Private torrents keep their original announce list",
            ),
            _ => (StatusCode::UNPROCESSABLE_ENTITY, "Invalid tracker tiers"),
        })?;
    Ok(Json(EmptyJsonResponse {}))
}

pub async fn h_get_activity_limits(State(state): State<ApiState>) -> Result<impl IntoResponse> {
    Ok(Json(state.api.session().activity_limits()))
}

pub async fn h_set_activity_limits(
    State(state): State<ApiState>,
    Json(limits): Json<crate::ActivityLimits>,
) -> Result<impl IntoResponse> {
    state.api.session().set_activity_limits(limits);
    Ok(Json(limits))
}

pub async fn h_get_seed_limits(
    State(state): State<ApiState>,
    Path(id): Path<crate::api::TorrentIdOrHash>,
) -> Result<impl IntoResponse> {
    Ok(Json(state.api.mgr_handle(id)?.seed_limits()))
}

pub async fn h_set_seed_limits(
    State(state): State<ApiState>,
    Path(id): Path<crate::api::TorrentIdOrHash>,
    Json(limits): Json<crate::SeedLimits>,
) -> Result<impl IntoResponse> {
    use axum::http::StatusCode;
    let torrent = state.api.mgr_handle(id)?;
    state
        .api
        .session()
        .update_seed_limits(&torrent, limits)
        .await
        .map_err(|e| match e {
            crate::SeedLimitError::Ratio => {
                (StatusCode::UNPROCESSABLE_ENTITY, "Choose a positive ratio")
            }
            crate::SeedLimitError::Missing => (StatusCode::NOT_FOUND, "Torrent removed"),
        })?;
    Ok(Json(limits))
}

pub async fn h_get_labels(
    State(state): State<ApiState>,
    Path(id): Path<crate::api::TorrentIdOrHash>,
) -> Result<impl IntoResponse> {
    Ok(Json(state.api.mgr_handle(id)?.labels()))
}

pub async fn h_set_labels(
    State(state): State<ApiState>,
    Path(id): Path<crate::api::TorrentIdOrHash>,
    Json(labels): Json<crate::TorrentLabels>,
) -> Result<impl IntoResponse> {
    use axum::http::StatusCode;
    let torrent = state.api.mgr_handle(id)?;
    state
        .api
        .session()
        .update_labels(&torrent, labels)
        .await
        .map_err(|e| match e {
            crate::SeedRuleError::Limit(crate::SeedLimitError::Missing) => {
                (StatusCode::NOT_FOUND, "Torrent removed")
            }
            _ => (StatusCode::UNPROCESSABLE_ENTITY, "Invalid category or tag"),
        })?;
    Ok(Json(torrent.labels()))
}

pub async fn h_get_seed_rules(State(state): State<ApiState>) -> Result<impl IntoResponse> {
    Ok(Json(state.api.session().seed_rules()))
}

pub async fn h_set_seed_rules(
    State(state): State<ApiState>,
    Json(rules): Json<crate::SeedRules>,
) -> Result<impl IntoResponse> {
    state.api.session().set_seed_rules(rules).map_err(|_| {
        (
            axum::http::StatusCode::UNPROCESSABLE_ENTITY,
            "Invalid category, tracker hostname or share limit",
        )
    })?;
    Ok(Json(state.api.session().seed_rules()))
}
