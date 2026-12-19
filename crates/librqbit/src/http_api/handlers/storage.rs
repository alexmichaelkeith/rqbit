use std::path::PathBuf;

use axum::{
    Json,
    extract::{Path, State},
    http::StatusCode,
    response::IntoResponse,
};
use serde::Deserialize;

use super::ApiState;
use crate::{
    StorageEditError,
    api::{EmptyJsonResponse, Result, TorrentIdOrHash},
};

fn status(error: StorageEditError) -> (StatusCode, &'static str) {
    use StorageEditError::*;
    match error {
        Missing => (StatusCode::NOT_FOUND, "Torrent removed"),
        InvalidFile | InvalidPath => (
            StatusCode::UNPROCESSABLE_ENTITY,
            "Choose a payload file and a valid relative path",
        ),
        Busy | Changed | Unsupported => (
            StatusCode::CONFLICT,
            "Storage unavailable or changed. Check the files before retrying",
        ),
        Conflict => (StatusCode::CONFLICT, "The destination already exists"),
        Persistence(_) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            "Could not save the location. Both copies were kept",
        ),
        Cleanup => (
            StatusCode::INTERNAL_SERVER_ERROR,
            "The location changed. Some originals remain",
        ),
        _ => (
            StatusCode::INTERNAL_SERVER_ERROR,
            "Could not finish the move. Check the current storage location",
        ),
    }
}

pub async fn get(
    State(state): State<ApiState>,
    Path(id): Path<TorrentIdOrHash>,
) -> Result<impl IntoResponse> {
    let handle = state.api.mgr_handle(id)?;
    let count = handle
        .metadata
        .load()
        .as_ref()
        .map_or(0, |m| m.file_infos.len());
    let paths = (0..count)
        .map(|idx| handle.file_path(idx))
        .collect::<Vec<_>>();
    Ok(Json(
        serde_json::json!({"output_folder":handle.output_folder(),"files":paths,"final_output_folder":handle.pending_output_folder(),"move_failed":handle.storage_move_failed()}),
    ))
}

#[derive(Deserialize)]
pub struct Folder {
    sub_folder: PathBuf,
}

pub async fn move_storage(
    State(state): State<ApiState>,
    Path(id): Path<TorrentIdOrHash>,
    Json(folder): Json<Folder>,
) -> Result<impl IntoResponse> {
    let torrent = state.api.mgr_handle(id)?;
    let session = state.api.session();
    let destination = session
        .storage_subfolder(&folder.sub_folder)
        .map_err(status)?;
    session
        .move_storage(&torrent, destination)
        .await
        .map_err(status)?;
    Ok(Json(EmptyJsonResponse {}))
}

#[derive(Deserialize)]
pub struct Rename {
    file_idx: usize,
    relative_path: PathBuf,
}

pub async fn rename(
    State(state): State<ApiState>,
    Path(id): Path<TorrentIdOrHash>,
    Json(edit): Json<Rename>,
) -> Result<impl IntoResponse> {
    let torrent = state.api.mgr_handle(id)?;
    state
        .api
        .session()
        .rename_file(&torrent, edit.file_idx, edit.relative_path)
        .await
        .map_err(status)?;
    Ok(Json(EmptyJsonResponse {}))
}
