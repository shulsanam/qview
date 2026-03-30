use crate::alert_handlers;
use crate::overlay;
use crate::{prelude::*, types::*};
use core::ops::Deref;
use hashbrown::HashMap;
use once_cell::sync::OnceCell;
use reqwest::blocking::Client;
use rerun::{external::glam, RecordingStream, SpawnOptions, TimeCell};

static FRAME_SIZE: OnceCell<(u32, u32)> = OnceCell::new();
const FETCH_RULE_INTERVAL: std::time::Duration = std::time::Duration::from_secs(10);

#[derive(Clone, Debug, Derivative, Deserialize, PartialEq, Serialize)]
#[derivative(Default)]
pub struct ViewerConfig {
    /// Name of the rerun app
    #[derivative(Default(value = "\"QView\".into()"))]
    pub app_name: String,

    /// Connection type
    #[derivative(Default(value = "ViewerConnectionType::Native"))]
    pub connection_type: ViewerConnectionType,

    /// Port to use for web viewer (only used when connection_type is Web)
    #[derivative(Default(value = "8080"))]
    pub web_port: u16,

    /// Whether to group frames by stream_id into batches for visualization
    #[derivative(Default(value = "true"))]
    pub group_by_stream: bool,

    /// Maximum number of frames to keep in the batch buffer per stream
    #[derivative(Default(value = "30"))]
    pub max_frames_per_stream: usize,

    /// Time window in milliseconds to batch frames before visualization
    #[derivative(Default(value = "100"))]
    pub batch_window_ms: u64,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Serialize, Default)]
pub enum ViewerConnectionType {
    /// Connect to existing rerun viewer over TCP
    Tcp,
    /// Spawn a native rerun viewer
    #[default]
    Native,
}

#[derive(New)]
pub struct ViewerInitializer {
    pub receiver: RecyclingReceiver<QViewData>,
    pub running: Arc<AtomicBool>,
}

pub struct Viewer {
    config: ViewerConfig,
    receiver: RecyclingReceiver<QViewData>,
    running: Arc<AtomicBool>,
    state_map: Option<alert_handlers::StatePtr>,
    rule_endpoint: Option<ApiEndpoint>,
}

// Helper struct to track frame batches by stream
struct StreamBatcher {
    frames: Vec<CameraFrame>,
    last_update: u64, // timestamp of last update in nanoseconds
}

impl StreamBatcher {
    fn new() -> Self {
        Self {
            frames: Vec::new(),
            last_update: QViewDataEnvelope::<()>::get_timestamp_ns(),
        }
    }

    fn add_frame(&mut self, frame: CameraFrame, max_frames: usize) {
        // Update the timestamp
        self.last_update = QViewDataEnvelope::<()>::get_timestamp_ns();

        // Add the frame
        self.frames.push(frame);

        // Enforce maximum size
        if self.frames.len() > max_frames {
            // Remove oldest frames
            self.frames.drain(0..(self.frames.len() - max_frames));
        }
    }

    fn is_ready(&self, batch_window_ms: u64) -> bool {
        // Check if we've accumulated frames for enough time
        let now = QViewDataEnvelope::<()>::get_timestamp_ns();
        now - self.last_update >= batch_window_ms * 1000000
    }

    fn take_batch(&mut self) -> Option<CameraFrameBatch> {
        if self.frames.is_empty() {
            return None;
        }

        // Get the stream_id from the first frame
        let source_id = self
            .frames
            .first()
            .map(|f| f.metadata.stream_id)
            .unwrap_or(0);

        // Create a batch with all current frames
        let batch = CameraFrameBatch {
            frames: std::mem::take(&mut self.frames),
            source_id,
        };

        Some(batch)
    }
}

impl Viewer {
    /// Create a new Viewer with the given configuration and initializer
    ///
    /// * 'config' - Configuration for the viewer
    /// * 'init' - Initializer containing the receiver channel
    pub fn new(
        config: &ViewerConfig,
        init: ViewerInitializer,
        rule_endpoint: Option<ApiEndpoint>,
    ) -> Self {
        Self {
            config: config.clone(),
            receiver: init.receiver,
            running: init.running,
            state_map: None,
            rule_endpoint,
        }
    }

    pub fn into_tasks(
        mut self,
        alert_endpoint: Option<ApiEndpoint>,
    ) -> impl Iterator<Item = JoinHandle<Result<(), ()>>> {
        let mut handles: Vec<JoinHandle<Result<(), ()>>> = Vec::new();

        if alert_endpoint.is_some() {
            let map: alert_handlers::StatePtr = alert_handlers::StatePtr::default();
            self.state_map = Some(map.clone());
            handles.push(alert_handlers::spawn(alert_endpoint.unwrap(), map));
        }

        handles.push(self.display_task());
        handles.into_iter()
    }

    /// Initialize a rerun visualization stream based on the provided configuration
    ///
    /// * 'config' - Configuration for the viewer
    fn start_display(config: &ViewerConfig) -> Result<RecordingStream, ()> {
        match config.connection_type {
            ViewerConnectionType::Tcp => {
                rerun::RecordingStreamBuilder::new(config.app_name.as_str())
                    .recording_id(config.app_name.as_str())
                    .connect_grpc()
                    .map_err(|e| error!("Failed to create rerun TCP stream: {e:?}"))
            }
            ViewerConnectionType::Native => {
                rerun::RecordingStreamBuilder::new(config.app_name.as_str())
                    .recording_id(config.app_name.as_str())
                    .spawn_opts(
                        &SpawnOptions {
                            memory_limit: "10%".into(),
                            ..Default::default()
                        },
                        Default::default(),
                    )
                    .map_err(|e| error!("Failed to spawn rerun viewer: {e:?}"))
            }
        }
    }

    /// Create a display task that processes and visualizes incoming data
    fn display_task(self) -> JoinHandle<Result<(), ()>> {
        thread_spawn(move || {
            let color_map = self.state_map.clone();
            let client = Client::new();
            // initialize rerun using the start_display function
            let mut rec = Self::start_display(&self.config)?;
            let mut last_rules: Option<AlertRules> = None;
            let mut last_rule_tick = std::time::Instant::now();

            info!(
                "Rerun visualization initialized with app name: {} (connection type: {:?})",
                self.config.app_name, self.config.connection_type
            );

            // Initialize stream batcher if configured to group by stream
            let mut stream_batchers: HashMap<u32, StreamBatcher> = HashMap::new();
            let mut last_batch_check = QViewDataEnvelope::<()>::get_timestamp_ns();

            // display loop
            while self.running.load(Ordering::Relaxed) {
                // Try to receive data
                match self.receiver.recv_ref() {
                    Some(data) => {
                        // Handle the data based on type
                        match data.deref() {
                            QViewData::Frame(envelope) if self.config.group_by_stream => {
                                // Add frame to the appropriate batch
                                let stream_id = envelope.data.metadata.stream_id;
                                let batcher = stream_batchers
                                    .entry(stream_id)
                                    .or_insert_with(StreamBatcher::new);

                                batcher.add_frame(
                                    envelope.data.clone(),
                                    self.config.max_frames_per_stream,
                                );
                            }
                            _ => {
                                // Process other data types directly
                                if let Err(e) =
                                    Self::update_display(data.deref(), &mut rec, color_map.as_ref())
                                {
                                    error!("Failed to update display: {:?}", e);
                                }
                            }
                        }
                    }
                    None => {
                        warn!("Channel disconnected, shutting down viewer");
                        break;
                    }
                }

                // Check if it's time to process any batch
                let now = QViewDataEnvelope::<()>::get_timestamp_ns();
                if now - last_batch_check >= self.config.batch_window_ms * 1000000 {
                    last_batch_check = now;

                    // Check each batcher to see if any are ready
                    let mut ready_batches = Vec::new();

                    for (stream_id, batcher) in stream_batchers.iter_mut() {
                        if batcher.is_ready(self.config.batch_window_ms) {
                            if let Some(batch) = batcher.take_batch() {
                                if !batch.frames.is_empty() {
                                    ready_batches.push((*stream_id, batch));
                                }
                            }
                        }
                    }

                    // Process each ready batch
                    for (stream_id, batch) in ready_batches {
                        let envelope = QViewDataEnvelope::new(batch);
                        let batch_data = QViewData::FrameBatch(envelope);

                        if let Err(e) =
                            Self::update_display(&batch_data, &mut rec, color_map.as_ref())
                        {
                            error!("Failed to update batch for stream {}: {:?}", stream_id, e);
                        }
                    }
                }

                // Update the rule overlay if provided an argument
                if let (Some(ep), Some(&(w, h))) = (self.rule_endpoint.as_ref(), FRAME_SIZE.get()) {
                    if last_rule_tick.elapsed() >= FETCH_RULE_INTERVAL {
                        last_rule_tick = std::time::Instant::now();
                        overlay::refresh_if_changed(&client, ep, &rec, (w, h), &mut last_rules);
                    }
                }
            }

            info!("Viewer display task completed");
            Ok(())
        })
    }

    /// Process incoming data and update the visualization
    ///
    /// * 'data' - The QViewData to visualize
    /// * 'rec' - The rerun recording stream to update
    #[inline]
    fn update_display(
        data: &QViewData,
        rec: &mut RecordingStream,
        color_map: Option<&alert_handlers::StatePtr>,
    ) -> Result<(), ()> {
        match data {
            QViewData::Frame(envelope) => Self::visualize_frame(
                &envelope.data,
                envelope.processing_timestamp,
                rec,
                color_map,
            )?,
            QViewData::FrameBatch(envelope) => Self::visualize_frame_batch(
                &envelope.data,
                envelope.processing_timestamp,
                rec,
                color_map,
            )?,
            QViewData::Metrics(envelope) => {
                Self::visualize_metrics(&envelope.data, envelope.processing_timestamp, rec)?
            }
            QViewData::StateEvent(envelope) => {
                Self::visualize_state_event(&envelope.data, envelope.processing_timestamp, rec)?
            }
            QViewData::LogMessage(envelope) => {
                Self::visualize_log_message(&envelope.data, envelope.processing_timestamp, rec)?
            }
            QViewData::None => {
                debug!("Received empty data");
            }
        }

        Ok(())
    }

    /// Visualize a single camera frame with its detections
    ///
    /// * 'frame' - The camera frame to visualize
    /// * 'processing_time' - When this frame was processed
    /// * 'rec' - The rerun recording stream to update
    #[inline]
    fn visualize_frame(
        frame: &CameraFrame,
        processing_time: u64,
        rec: &mut RecordingStream,
        color_map: Option<&alert_handlers::StatePtr>,
    ) -> Result<(), ()> {
        FRAME_SIZE.get_or_init(|| (frame.metadata.width, frame.metadata.height));
        let stream_id = frame.metadata.stream_id;
        // let frame_id = frame.metadata.frame;
        let entity_path = format!("stream/{stream_id:#x}/frame");
        let entity_path_dets = format!("stream/{stream_id:#x}/detections");

        // Direction arrow stuff
        // tiniest arrow
        const MIN_PX: f32 = 5.0;
        // max len = 5% of image diagonal
        const MAX_PX_FRAC: f32 = 0.05;
        // “10 units/sec” is considered “full speed”
        const MAX_SPEED: f32 = 10.0;
        let diag = (frame.metadata.width as f32).hypot(frame.metadata.height as f32);
        let max_px = MAX_PX_FRAC * diag;

        // debug!("Visualizing frame: stream_id={}, frame={}, width={}, height={}, channels={}, data_len={}, compression={}",
        //     stream_id, frame_id, frame.metadata.width, frame.metadata.height,
        //     frame.metadata.channels, frame.metadata.data_len, frame.metadata.compression_type);

        // Set time sequence for this frame
        rec.set_time_sequence(
            "frame",
            i64::try_from(frame.metadata.frame).expect("Frame # is out of range for i64!"),
        );

        // Log timestamp for this frame
        rec.set_time(
            "frame",
            TimeCell::from_timestamp_nanos_since_epoch(
                i64::try_from(frame.metadata.timestamp).expect("timestamp out of range"),
            ),
        );

        // Log the processing timestamp as metadata
        rec.log(
            format!("{entity_path}/processing"),
            &rerun::TextLog::new(format!("Processed at: {processing_time} ms")),
        )
        .map_err(|err| {
            warn!("Logging failed: {}", err);
        })?;

        // Handle image visualization based on compression type
        if !frame.image_data.is_empty() {
            if frame.metadata.compression_type > 0 {
                // For compressed images (JPEG, etc.), use from_file_contents
                rec.log(
                    entity_path,
                    &rerun::EncodedImage::from_file_contents(frame.image_data.clone()),
                )
                .map_err(|e| {
                    warn!("Logging failed: {}", e);
                })?;
            } else if frame.metadata.width > 0 && frame.metadata.height > 0 {
                // For raw images, use color model and dimensions
                let color_model = match frame.metadata.channels {
                    1 => rerun::ColorModel::L,
                    3 => rerun::ColorModel::RGB,
                    4 => rerun::ColorModel::RGBA,
                    _ => {
                        error!("Unsupported channel count: {}", frame.metadata.channels);
                        return Err(());
                    }
                };

                rec.log(
                    entity_path,
                    &rerun::Image::from_color_model_and_bytes(
                        frame.image_data.as_slice(),
                        [frame.metadata.width, frame.metadata.height],
                        color_model,
                        rerun::ChannelDatatype::U8,
                    ),
                )
                .map_err(|e| {
                    warn!("Logging failed: {}", e);
                })?;
            }
        }

        // Visualize bounding boxes for detections
        if !frame.detections.is_empty() {
            let now_inst = std::time::Instant::now();
            let mut centers = Vec::with_capacity(frame.detections.len());
            let mut sizes = Vec::with_capacity(frame.detections.len());
            let mut colors = Vec::with_capacity(frame.detections.len());

            let mut label_pos = Vec::with_capacity(frame.detections.len());
            let mut label_texts = Vec::with_capacity(frame.detections.len());
            let mut label_colors = Vec::with_capacity(frame.detections.len());

            let mut arrow_origins = Vec::new();
            let mut arrow_vectors = Vec::new();
            let mut arrow_colors = Vec::new();

            let mut speed_labels = Vec::new();
            let mut speed_colors = Vec::new();

            for det in &frame.detections {
                let mut rgb = det.class.color_rgb();

                if alert_handlers::is_alerted(det.track_id, color_map) {
                    rgb = [255, 0, 0];
                } else if let (Some(map), Some(tid)) = (color_map, det.track_id) {
                    if let Some(track_rgb) = alert_handlers::color_for(tid, map, now_inst) {
                        rgb = track_rgb;
                    }
                }
                let col = rerun::Color::from_rgb(rgb[0], rgb[1], rgb[2]);

                // Calculate center from BoundingBox (x, y, width, height)
                let center_x = det.bbox.x + det.bbox.width / 2.0;
                let center_y = det.bbox.y + det.bbox.height / 2.0;
                centers.push(glam::Vec2::new(center_x, center_y));
                sizes.push(glam::Vec2::new(det.bbox.width, det.bbox.height));
                colors.push(col);

                let caption = if let Some(id) = det.track_id.as_ref() {
                    let mut track_id = id.unsigned_abs().to_string();
                    if track_id.len() > 5 {
                        track_id = track_id.split_off(track_id.len() - 5);
                    }

                    if let Some((vx, vy)) = det.track_vel_xy {
                        format!(
                            "{}: {:.2} ({}) ({:.1}, {:.1})",
                            det.class.to_string(),
                            det.conf,
                            track_id,
                            vx,
                            vy
                        )
                    } else {
                        format!("{}: {:.2} ({})", det.class.to_string(), det.conf, track_id)
                    }
                } else {
                    format!("{}: {:.2}", det.class.to_string(), det.conf)
                };

                label_pos.push(glam::vec2(center_x, det.bbox.y + det.bbox.height));
                label_texts.push(caption);
                label_colors.push(col);

                // Add direction arrows
                if let Some((vx, vy)) = det.track_vel_xy {
                    let origin = glam::vec2(
                        det.bbox.x + det.bbox.width * 0.5,
                        det.bbox.y + det.bbox.height,
                    );

                    let speed = glam::vec2(vx as f32, vy as f32).length();
                    let arrow_px = ((speed / MAX_SPEED) * max_px).clamp(MIN_PX, max_px);
                    let dir = if speed > 0.1 {
                        glam::vec2(vx as f32, vy as f32).normalize() * arrow_px
                    } else {
                        glam::Vec2::ZERO
                    };

                    arrow_origins.push(origin);
                    arrow_vectors.push(dir);
                    arrow_colors.push(col);

                    speed_labels.push(format!("{:.1}", speed));
                    speed_colors.push(col);
                }
            }

            if !arrow_origins.is_empty() {
                let origins_for_labels = arrow_origins.clone();
                let arrows = rerun::Arrows2D::from_vectors(std::mem::take(&mut arrow_vectors))
                    .with_origins(std::mem::take(&mut arrow_origins))
                    .with_colors(std::mem::take(&mut arrow_colors));

                rec.log(format!("{entity_path_dets}/velocity"), &arrows)
                    .map_err(|e| {
                        warn!("Logging arrows failed: {e}");
                    })?;
                rec.log(
                    format!("{entity_path_dets}/speed"),
                    &rerun::Points2D::new(origins_for_labels)
                        .with_labels(speed_labels)
                        .with_colors(speed_colors)
                        .with_radii([4.0])
                        .with_show_labels(true),
                )
                .map_err(|e| {
                    warn!("Logging speed labels failed: {e}");
                })?;
            }

            // Log the bounding boxes
            rec.log(
                format!("{entity_path_dets}/labels"),
                &rerun::Points2D::new(label_pos)
                    .with_labels(label_texts)
                    .with_colors(label_colors)
                    .with_radii([4.0])
                    .with_show_labels(true),
            )
            .map_err(|err| {
                warn!("Logging failed: {}", err);
            })?;
            rec.log(
                entity_path_dets,
                &rerun::Boxes2D::from_centers_and_sizes(centers, sizes).with_colors(colors),
            )
            .map_err(|err| {
                warn!("Logging failed: {}", err);
            })?;
        }

        Ok(())
    }

    /// Visualize a batch of camera frames
    ///
    /// * 'batch' - The batch of camera frames to visualize
    /// * 'processing_time' - Timestamp when the batch was processed
    /// * 'rec' - The rerun recording stream to update
    #[inline]
    fn visualize_frame_batch(
        batch: &CameraFrameBatch,
        processing_time: u64,
        rec: &mut RecordingStream,
        color_map: Option<&alert_handlers::StatePtr>,
    ) -> Result<(), ()> {
        if batch.frames.is_empty() {
            debug!("Received empty frame batch");
            return Ok(());
        }

        // Get stream ID from the batch source ID or first frame
        let stream_id = match batch.frames.first() {
            Some(frame) => frame.metadata.stream_id,
            None => batch.source_id,
        };

        // Log a batch marker for easier navigation in the viewer
        rec.log(
            format!("stream_{stream_id}/batch"),
            &rerun::TextLog::new(format!("Batch with {} frames", batch.frames.len())),
        )
        .map_err(|err| {
            warn!("Logging failed: {}", err);
        })?;

        // Process each frame in the batch
        for frame in &batch.frames {
            if let Err(e) = Self::visualize_frame(frame, processing_time, rec, color_map) {
                error!("Failed to visualize frame in batch: {:?}", e);
                // Continue processing other frames even if one fails
            }
        }

        Ok(())
    }

    /// Visualize metrics data
    #[inline]
    fn visualize_metrics(
        metrics: &MetricsData,
        processing_time: u64,
        rec: &mut RecordingStream,
    ) -> Result<(), ()> {
        // Create entity path for this metric
        let metric_path = format!("metrics/{}", metrics.metric_name);

        // Set time sequence for this metric update
        rec.set_time_sequence(
            metric_path.clone(),
            i64::try_from(processing_time).unwrap_or(0),
        );

        // Log the metric value as a scalar
        // rec.log(&metric_path, &rerun::Scalar::new(metrics.value));

        // Optional: Log source information
        // rec.log(
        //     format!("{}/source", metric_path),
        //     &rerun::TextLog::new(metrics.source.clone()),
        // ).map_err(|err| {
        //     warn!("Logging failed: {}", err);
        //     ()
        // })?;

        Ok(())
    }

    /// Visualize state change events
    #[inline]
    fn visualize_state_event(
        state: &StateEventData,
        processing_time: u64,
        rec: &mut RecordingStream,
    ) -> Result<(), ()> {
        // Create entity path for this state event
        let state_path = format!("states/{}", state.entity_id);

        // Set time sequence for this state event
        rec.set_time_sequence("state_events", i64::try_from(processing_time).unwrap_or(0));

        // Log the state transition
        let transition_message = format!("{} → {}", state.previous_state, state.new_state);
        rec.log(state_path, &rerun::TextLog::new(transition_message))
            .map_err(|err| {
                warn!("Logging failed: {}", err);
            })?;

        Ok(())
    }

    /// Visualize log messages
    #[inline]
    fn visualize_log_message(
        log: &LogData,
        processing_time: u64,
        rec: &mut RecordingStream,
    ) -> Result<(), ()> {
        // Set time sequence for this log message
        rec.set_time_sequence("logs", i64::try_from(processing_time).unwrap_or(0));

        // Format and log the message
        let log_level = match log.level.to_lowercase().as_str() {
            "trace" => rerun::TextLogLevel::TRACE,
            "debug" => rerun::TextLogLevel::DEBUG,
            "info" => rerun::TextLogLevel::INFO,
            "warn" | "warning" => rerun::TextLogLevel::WARN,
            "error" => rerun::TextLogLevel::ERROR,
            "critical" | "fatal" => rerun::TextLogLevel::ERROR,
            _ => rerun::TextLogLevel::INFO,
        };

        rec.log(
            format!("logs/{}", log.source),
            &rerun::TextLog::new(log.message.clone()).with_level(log_level),
        )
        .map_err(|err| {
            warn!("Logging failed: {}", err);
        })?;

        Ok(())
    }
}
