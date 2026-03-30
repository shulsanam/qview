use std::{
    net::SocketAddr,
    sync::Arc,
    time::{Duration, Instant},
};

use axum::{
    extract::{Json, State},
    http::StatusCode,
    routing::post,
    Router,
};
use dashmap::DashMap;
use uuid::Uuid;

use q_common::{
    core::alert::{AlertStatus, AlertsBatch},
    ApiEndpoint,
};

const FLASH_MS: u64 = 500;

/// Stored per detection ID.
#[derive(Clone)]
pub struct VisualState {
    pub status: AlertStatus,
    pub updated: Instant,
}

/// by_track :  track_id  -> VisualState        (used by the renderer)
/// id_to_track :  alert_id  -> track_id           (needed for PATCH) ---------
#[derive(Default)]
pub struct SharedState {
    pub by_track: DashMap<i64, VisualState>,
    pub id_to_track: DashMap<Uuid, i64>,
}

pub type StatePtr = Arc<SharedState>;

pub fn spawn(endpoint: ApiEndpoint, state: StatePtr) -> std::thread::JoinHandle<Result<(), ()>> {
    std::thread::Builder::new()
        .name("alert-api".into())
        .spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();

            let app = Router::new()
                .route(&format!("{}", endpoint.path), post(post_alerts))
                .with_state(state);

            let addr: SocketAddr = endpoint
                .addr
                .to_string()
                .parse()
                .expect("invalid server_endpoint.addr");

            spdlog::info!("QView alert-API listening on http://{addr}");

            rt.block_on(async move {
                axum::serve(tokio::net::TcpListener::bind(addr).await.unwrap(), app)
                    .await
                    .map_err(|_| ())
            })
        })
        .expect("failed to spawn alert-api thread")
}

async fn post_alerts(State(st): State<StatePtr>, Json(batch): Json<AlertsBatch>) -> StatusCode {
    let now = Instant::now();

    for alert in batch.alerts {
        spdlog::info!("Received alert: status={:?}", alert.status);

        // Detection is no longer Option
        let det = &alert.detection;
        if let Some(track_id) = det.track_info.as_ref().and_then(|ti| ti.id_assoc.or(ti.id)) {
            // Update visual state based on alert status (Active or Inactive)
            st.by_track.insert(
                track_id,
                VisualState {
                    status: alert.status.clone(),
                    updated: now,
                },
            );
            st.id_to_track.insert(alert.alert_id, track_id);
        }
    }

    StatusCode::ACCEPTED
}

pub fn color_for(tid: i64, st: &StatePtr, now: Instant) -> Option<[u8; 3]> {
    let Some(entry) = st.by_track.get(&tid) else {
        return None;
    };
    let status = entry.status.clone();
    let updated = entry.updated;
    drop(entry);

    match status {
        AlertStatus::Active => Some([255, 0, 0]), // red
        AlertStatus::Inactive => {
            if now.duration_since(updated) < Duration::from_millis(FLASH_MS) {
                Some([0, 255, 0]) // green flash
            } else {
                st.by_track.remove(&tid); // safe now
                None
            }
        }
    }
}

pub fn is_alerted(track_id: Option<i64>, map: Option<&StatePtr>) -> bool {
    match (track_id, map) {
        (Some(tid), Some(ptr)) => ptr
            .by_track
            .get(&tid)
            .map(|v| matches!(v.status, AlertStatus::Active))
            .unwrap_or(false),
        _ => false,
    }
}
