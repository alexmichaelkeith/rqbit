mod configure;
mod dht;
mod logging;
mod other;
mod playlist;
mod storage;
mod streaming;
mod torrents;

use std::sync::Arc;

#[cfg(feature = "webui")]
use axum::response::Redirect;

use axum::{
    Router,
    response::IntoResponse,
    routing::{get, post},
};
use http::request::Parts;

use super::HttpApi;
type ApiState = Arc<HttpApi>;

#[allow(unused_variables)]
async fn h_api_root(parts: Parts) -> impl IntoResponse {
    // If browser, and webui enabled, redirect to web
    #[cfg(feature = "webui")]
    {
        if parts
            .headers
            .get("Accept")
            .and_then(|h| h.to_str().ok())
            .is_some_and(|h| h.contains("text/html"))
        {
            return Redirect::temporary("./web/").into_response();
        }
    }

    let apis = std::collections::BTreeMap::from([
        (
            "GET /torrents/{id_or_infohash}/storage",
            "Get current disk paths",
        ),
        (
            "POST /torrents/{id_or_infohash}/move",
            "Move storage into a session subfolder",
        ),
        (
            "POST /torrents/{id_or_infohash}/rename",
            "Rename a local file within its torrent directory",
        ),
        ("GET /", "list all available APIs"),
        ("GET /dht/stats", "DHT stats"),
        ("GET /dht/table", "DHT routing table"),
        ("GET /torrents", "List torrents"),
        ("GET /torrents/playlist", "Playlist for supported players"),
        ("GET /stats", "Global session stats"),
        ("GET /metrics", "Prometheus metrics"),
        ("GET /stream_logs", "Continuously stream logs"),
        ("GET /web/", "Web UI"),
        ("GET /torrents/{id_or_infohash}", "Torrent details"),
        (
            "GET /torrents/{id_or_infohash}/metadata",
            "Download the corresponding torrent file",
        ),
        (
            "GET /torrents/{id_or_infohash}/haves",
            "The bitfield of have pieces",
        ),
        (
            "GET /torrents/{id_or_infohash}/playlist",
            "Playlist for supported players",
        ),
        ("GET /torrents/{id_or_infohash}/stats/v1", "Torrent stats"),
        (
            "GET /torrents/{id_or_infohash}/peer_stats",
            "Per peer stats",
        ),
        (
            "GET /torrents/{id_or_infohash}/peer_stats/prometheus",
            "Per peer stats in prometheus format",
        ),
        (
            "GET /torrents/{id_or_infohash}/stream/{file_idx}",
            "Stream a file. Accepts Range header to seek.",
        ),
        (
            "POST /torrents",
            "Add a torrent here. magnet: or http:// or a local file.",
        ),
        (
            "POST /torrents/create",
            "Create a torrent and start seeding. Body should be a local folder",
        ),
        (
            "POST /torrents/resolve_magnet",
            "Resolve a magnet to torrent file bytes",
        ),
        (
            "GET /torrents/{id_or_infohash}/file_priorities",
            "List file priorities",
        ),
        (
            "POST /torrents/{id_or_infohash}/file_priorities",
            "Replace file priorities in metadata order",
        ),
        (
            "GET /torrents/{id_or_infohash}/labels",
            "Get the torrent category and tags",
        ),
        (
            "POST /torrents/{id_or_infohash}/labels",
            "Replace the torrent category and tags",
        ),
        (
            "GET /torrents/seed_rules",
            "Get category and tracker share limits",
        ),
        (
            "POST /torrents/seed_rules",
            "Replace category and tracker share limits",
        ),
        (
            "GET /torrents/{id_or_infohash}/seed_limits",
            "Get the torrent's share limits",
        ),
        (
            "POST /torrents/{id_or_infohash}/seed_limits",
            "Replace the torrent's share limits",
        ),
        (
            "GET /torrents/activity_limits",
            "Get the number of allowed active downloads and seeds",
        ),
        (
            "POST /torrents/activity_limits",
            "Set the number of allowed active downloads and seeds",
        ),
        (
            "GET /torrents/{id_or_infohash}/limits",
            "Get the torrent's peer and transfer limits",
        ),
        (
            "POST /torrents/{id_or_infohash}/limits",
            "Set the torrent's peer limit and transfer rates in bytes per second",
        ),
        (
            "POST /torrents/{id_or_infohash}/reannounce",
            "Request a fresh tracker announce",
        ),
        (
            "POST /torrents/{id_or_infohash}/recheck",
            "Reopen the files and check every piece",
        ),
        (
            "POST /torrents/{id_or_infohash}/tracker_tiers",
            "Replace a public torrent's tracker tiers or restore them with null",
        ),
        (
            "POST /torrents/{id_or_infohash}/scrape",
            "Request swarm counts from the active tracker",
        ),
        ("POST /torrents/{id_or_infohash}/pause", "Pause torrent"),
        ("POST /torrents/{id_or_infohash}/start", "Resume torrent"),
        (
            "POST /torrents/{id_or_infohash}/forget",
            "Forget about the torrent, keep the files",
        ),
        (
            "POST /torrents/{id_or_infohash}/delete",
            "Forget about the torrent, remove the files",
        ),
        (
            "POST /torrents/{id_or_infohash}/add_peers",
            "Add peers (newline-delimited)",
        ),
        (
            "POST /torrents/{id_or_infohash}/update_only_files",
            "Change the selection of files to download. You need to POST json of the following form {\"only_files\": [0, 1, 2]}",
        ),
        (
            "POST /rust_log",
            "Set RUST_LOG to this post launch (for debugging)",
        ),
    ]);
    let json = serde_json::json!({
        "apis":apis,
        "server": "rqbit",
        "version": env!("CARGO_PKG_VERSION"),
    });

    ([("Content-Type", "application/json")], axum::Json(json)).into_response()
}

pub fn make_api_router(state: ApiState) -> Router {
    let mut api_router = Router::new()
        .route("/", get(h_api_root))
        .route("/stream_logs", get(logging::h_stream_logs))
        .route("/rust_log", post(logging::h_set_rust_log))
        .route("/dht/stats", get(dht::h_dht_stats))
        .route("/dht/table", get(dht::h_dht_table))
        .route("/stats", get(torrents::h_session_stats))
        .route("/torrents", get(torrents::h_torrents_list))
        .route("/torrents/{id}/storage", get(storage::get))
        .route("/torrents/{id}/labels", get(configure::h_get_labels))
        .route("/torrents/seed_rules", get(configure::h_get_seed_rules))
        .route(
            "/torrents/{id}/seed_limits",
            get(configure::h_get_seed_limits),
        )
        .route(
            "/torrents/{id}/file_priorities",
            get(configure::h_get_file_priorities),
        )
        .route("/torrents/{id}", get(torrents::h_torrent_details))
        .route("/torrents/{id}/haves", get(torrents::h_torrent_haves))
        .route("/torrents/{id}/metadata", get(torrents::h_metadata))
        .route("/torrents/{id}/stats", get(torrents::h_torrent_stats_v0))
        .route("/torrents/{id}/stats/v1", get(torrents::h_torrent_stats_v1))
        .route("/torrents/{id}/peer_stats", get(torrents::h_peer_stats))
        .route(
            "/torrents/{id}/peer_stats/prometheus",
            get(torrents::h_peer_stats_prometheus),
        )
        .route("/torrents/{id}/playlist", get(playlist::h_torrent_playlist))
        .route("/torrents/playlist", get(playlist::h_global_playlist))
        .route("/torrents/resolve_magnet", post(other::h_resolve_magnet))
        .route(
            "/torrents/{id}/stream/{file_id}",
            get(streaming::h_torrent_stream_file),
        )
        .route(
            "/torrents/{id}/stream/{file_id}/{*filename}",
            get(streaming::h_torrent_stream_file),
        )
        .route(
            "/torrents/{id}/limits",
            get(configure::h_get_torrent_limits),
        )
        .route(
            "/torrents/activity_limits",
            get(configure::h_get_activity_limits),
        )
        .route("/torrents/limits", get(configure::h_get_session_ratelimits));

    if !state.opts.read_only {
        api_router = api_router
            .route("/torrents", post(torrents::h_torrents_post))
            .route("/torrents/{id}/move", post(storage::move_storage))
            .route("/torrents/{id}/rename", post(storage::rename))
            .route("/torrents/{id}/labels", post(configure::h_set_labels))
            .route("/torrents/seed_rules", post(configure::h_set_seed_rules))
            .route(
                "/torrents/{id}/seed_limits",
                post(configure::h_set_seed_limits),
            )
            .route(
                "/torrents/activity_limits",
                post(configure::h_set_activity_limits),
            )
            .route(
                "/torrents/{id}/tracker_tiers",
                post(configure::h_replace_trackers),
            )
            .route(
                "/torrents/{id}/file_priorities",
                post(configure::h_update_file_priorities),
            )
            .route("/torrents/{id}/recheck", post(configure::h_force_recheck))
            .route("/torrents/{id}/reannounce", post(configure::h_reannounce))
            .route("/torrents/{id}/scrape", post(configure::h_scrape_tracker))
            .route(
                "/torrents/{id}/limits",
                post(configure::h_set_torrent_limits),
            )
            .route(
                "/torrents/limits",
                post(configure::h_update_session_ratelimits),
            )
            .route(
                "/torrents/{id}/pause",
                post(torrents::h_torrent_action_pause),
            )
            .route(
                "/torrents/{id}/start",
                post(torrents::h_torrent_action_start),
            )
            .route(
                "/torrents/{id}/forget",
                post(torrents::h_torrent_action_forget),
            )
            .route(
                "/torrents/{id}/delete",
                post(torrents::h_torrent_action_delete),
            )
            .route(
                "/torrents/{id}/update_only_files",
                post(torrents::h_torrent_action_update_only_files),
            )
            .route("/torrents/{id}/add_peers", post(torrents::h_add_peers))
            .route("/torrents/create", post(torrents::h_create_torrent));
    }

    api_router.with_state(state)
}
