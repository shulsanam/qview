#[warn(dead_code)]
use crate::{prelude::*, types::*};
use core::ops::DerefMut;
use hashbrown::{HashMap, HashSet};
use iceoryx2::prelude::*;
use regex::Regex;
use spdlog::debug;
use std::fmt::Debug;
use std::time::Duration;

/// Configuration for a single iceoryx2 service connection
///
/// This defines how a receiver should connect to and process data from
/// an iceoryx2 service.
#[derive(Clone, Debug, Derivative, Deserialize, PartialEq, Serialize)]
pub struct ServiceConfig {
    /// Name of the iceoryx2 service to connect to
    pub service_name: String,

    /// Whether this service is enabled and should be connected to
    pub enabled: bool,

    /// The type of data expected from this service
    pub data_type: QViewDataType,

    /// Interval in seconds between connection attempts when service is not available
    #[derivative(Default(value = "1"))]
    pub retry_interval_seconds: u64,

    /// Whether to use pattern matching for service discovery
    #[derivative(Default(value = "false"))]
    pub dynamic_discovery: bool,
}

impl Default for ServiceConfig {
    fn default() -> Self {
        Self {
            service_name: "Camera/VideoFeed".into(),
            enabled: true,
            data_type: QViewDataType::Frame,
            retry_interval_seconds: 1,
            dynamic_discovery: true,
        }
    }
}

/// Configuration for the receiver component
#[derive(Clone, Debug, Derivative, Deserialize, PartialEq, Serialize)]
#[derivative(Default)]
pub struct ReceiverConfig {
    /// Node name for iceoryx2 communication
    #[derivative(Default(value = "\"qview\".into()"))]
    pub node_name: String,

    /// List of services to subscribe to
    #[derivative(Default(value = "vec![ServiceConfig::default()]"))]
    pub services: Vec<ServiceConfig>,
}

/// Initialization data for the Receiver
///
/// This provides the receiver with the channel sender it needs
/// to forward processed data to the viewer.
#[derive(New)]
pub struct ReceiverInitializer {
    /// Channel sender for forwarding data to the viewer
    pub sender: RecyclingSender<QViewData>,

    /// Shared running flag
    pub running: Arc<AtomicBool>,
}

/// Different types of subscribers that can be created
/// Decouples our different IPC's in case we have different hooks
enum Subscriber {
    /// Subscriber for ImageStream data (used for Frame and FrameBatch)
    ImageStream(iceoryx2::port::subscriber::Subscriber<ipc::Service, ImageStreamMessage, ()>),

    // Add other subscriber types as needed in the future
    #[allow(dead_code)]
    Metrics(iceoryx2::port::subscriber::Subscriber<ipc::Service, MetricsData, ()>),
}

/// A connected service with its node and subscriber
struct ServiceConnection {
    /// The specific subscriber for this service
    subscriber: Subscriber,

    /// The type of data expected from this service
    data_type: QViewDataType,

    /// The name of this service
    service_name: String,
}

impl ServiceConnection {
    /// Process data from this service connection
    ///
    /// * `sender` - thingbuf sender for forwarding data to the viewer
    fn process_data(&self, sender: &RecyclingSender<QViewData>) -> Result<(), ()> {
        match &self.subscriber {
            Subscriber::ImageStream(sub) => {
                match sub.receive() {
                    Ok(data) => {
                        if let Some(ref sample) = data {
                            // process based on the expected data type
                            match self.data_type {
                                QViewDataType::Frame | QViewDataType::FrameBatch => {
                                    // For images we need an extra transformation from the shared memory data
                                    // to the qview data type
                                    Receiver::process_image_stream_message(sample.payload(), sender)
                                }
                                _ => {
                                    warn!(
                                        "Received ImageStreamMessage data but expected {:?}",
                                        self.data_type
                                    );
                                    Ok(())
                                }
                            }
                        } else {
                            thread_sleep(Duration::from_millis(25));
                            // none available
                            Ok(())
                        }
                    }
                    Err(e) => {
                        error!(
                            "Failed at receiving data from {} due to {}",
                            self.service_name, e
                        );
                        thread_sleep(Duration::from_millis(25));
                        Err(())
                    }
                }
            }
            Subscriber::Metrics(_sub) => {
                warn!("Metrics unimplimented atm");
                Ok(())
            } // ass subscriber types as needed
        }
    }
}

/// Receiver component that connects to iceoryx2 services and processes data
/// Tracks node health state to cache it between threads
struct NodeHealthTracker {
    healthy: AtomicBool,
    last_check: AtomicU64,
    check_interval_ms: u64,
}

impl NodeHealthTracker {
    fn new(check_interval_ms: u64) -> Self {
        Self {
            healthy: AtomicBool::new(true),
            last_check: AtomicU64::new(0),
            check_interval_ms,
        }
    }

    fn check_health(&self, node: &Arc<Node<ipc::Service>>) -> bool {
        let now: u64 = Clock::new().now().as_millis() as u64;

        let last = self.last_check.load(Ordering::Acquire);

        // If we're due for a check and win
        if now - last > self.check_interval_ms
            && self
                .last_check
                .compare_exchange(last, now, Ordering::Acquire, Ordering::Acquire)
                .is_ok()
        {
            // We're the one thread that performs the actual check
            let is_healthy = Arc::as_ref(node).wait(Duration::ZERO).is_ok();
            self.healthy.store(is_healthy, Ordering::Relaxed);
            is_healthy
        } else {
            // Everyone else just reads the cached result
            self.healthy.load(Ordering::Acquire)
        }
    }
}

/// Receiver component that connects to iceoryx2 services and processes data
///
/// The Receiver is responsible for:
/// - Connecting to one or more iceoryx2 services defined in its configuration
/// - Processing data received from these services
/// - Forwarding processed data to the viewer
pub struct Receiver {
    /// Configuration for this receiver instance
    config: ReceiverConfig,

    /// Channel sender for forwarding data to the viewer
    sender: RecyclingSender<QViewData>,

    /// Running flag - when set to false, indicates shutdown
    running: Arc<AtomicBool>,

    /// Shared iceoryx2 node
    node: Arc<Node<ipc::Service>>,

    /// Shared node health tracker
    health_tracker: Arc<NodeHealthTracker>,
}

impl Receiver {
    /// Create a new Receiver with the given configuration and initializer
    ///
    /// * `config` - Configuration defining how to connect to iceoryx2 services
    /// * `init` - Initializer providing the channel sender
    pub fn new(config: &ReceiverConfig, init: ReceiverInitializer) -> Self {
        // create a single shared node for all subscribers
        let node = Arc::new(
            NodeBuilder::new()
                .name(&NodeName::new(&config.node_name).unwrap())
                .create::<ipc::Service>()
                .expect("Failed to create iceoryx2 node"),
        );

        // create health tracker with 500ms check interval
        let health_tracker = Arc::new(NodeHealthTracker::new(500));

        Self {
            config: config.clone(),
            sender: init.sender,
            running: init.running,
            node,
            health_tracker,
        }
    }

    /// Convert this receiver into a set of tasks that can be spawned
    ///
    /// Each enabled service in the configuration will result in a separate task.
    pub fn into_tasks(self) -> impl Iterator<Item = JoinHandle<Result<(), ()>>> {
        let mut tasks = Vec::new();

        // create a task for each enabled service
        for service_config in &self.config.services {
            if !service_config.enabled {
                continue;
            }

            let sender = self.sender.clone();
            let running = self.running.clone();
            let node = self.node.clone();
            let health_tracker = self.health_tracker.clone();
            let data_type = service_config.data_type.clone();
            let retry_interval = service_config.retry_interval_seconds;

            if service_config.dynamic_discovery {
                // dynamic discovery
                let service_pattern = service_config.service_name.clone();

                let task = thread_spawn(move || {
                    Self::dynamic_discovery_task(
                        node,
                        service_pattern,
                        data_type,
                        sender,
                        retry_interval,
                        running,
                        health_tracker,
                    )
                });

                tasks.push(task);
            } else {
                // direct service connection
                let service_name = service_config.service_name.clone();

                // spawn direct service task
                let task = thread_spawn(move || {
                    Self::direct_service_task(
                        node,
                        service_name,
                        data_type,
                        sender,
                        retry_interval,
                        running,
                        health_tracker,
                    )
                });

                tasks.push(task);
            }
        }

        tasks.into_iter()
    }

    /// Find services matching a pattern
    fn find_matching_services(pattern: &str) -> Result<Vec<String>, String> {
        let mut matching_services = Vec::new();

        // Convert pattern to regex
        let pattern_regex_str = pattern
            .replace(".", "\\.")
            .replace("*", ".*")
            .replace("?", ".");

        let pattern_regex = Regex::new(&format!("^{pattern_regex_str}$"))
            .map_err(|e| format!("Invalid pattern: {e}"))?;

        // List all services
        ipc::Service::list(Config::global_config(), |service_details| {
            let name = service_details.static_details.name().as_str();
            if pattern_regex.is_match(name) {
                matching_services.push(name.to_string());
            }
            CallbackProgression::Continue
        })
        .map_err(|e| format!("Failed to list services: {e:?}"))?;

        Ok(matching_services)
    }

    /// Create a subscriber for a service
    fn create_subscriber(
        node: &Arc<Node<ipc::Service>>,
        service_name: &str,
        data_type: &QViewDataType,
    ) -> Result<ServiceConnection, String> {
        // iceoryx2 service name
        let service_name_obj = ServiceName::new(service_name)
            .map_err(|e| format!("Invalid service name '{service_name}': {e:?}"))?;

        // find service details
        let mut found_service = None;
        ipc::Service::list(Config::global_config(), |service_details| {
            if service_details.static_details.name() == &service_name_obj {
                found_service = Some(service_details);
                return CallbackProgression::Stop;
            }
            CallbackProgression::Continue
        })
        .map_err(|e| format!("Failed to list services: {e:?}"))?;

        // check found
        let service_details =
            found_service.ok_or_else(|| format!("Service '{service_name}' not found"))?;

        // create iceoryx2 subscriber based on data type
        match data_type {
            QViewDataType::Frame | QViewDataType::FrameBatch => {
                // Service for ImageStreamMessage
                let service = Arc::as_ref(node)
                    .service_builder(service_details.static_details.name())
                    .publish_subscribe::<ImageStreamMessage>()
                    .subscriber_max_borrowed_samples(2)
                    .enable_safe_overflow(true)
                    .open_or_create()
                    .map_err(|e| format!("Failed to open service: {e:?}"))?;

                // Subscriber for ImageStreamMessage
                let subscriber = service
                    .subscriber_builder()
                    .create()
                    .map_err(|e| format!("Failed to create subscriber: {e:?}"))?;

                Ok(ServiceConnection {
                    subscriber: Subscriber::ImageStream(subscriber),
                    data_type: data_type.clone(),
                    service_name: service_name.to_string(),
                })
            }
            _ => Err(format!("{data_type:?} not yet implemented")),
        }
    }

    /// Direct connection to a specific service
    fn direct_service_task(
        node: Arc<Node<ipc::Service>>,
        service_name: String,
        data_type: QViewDataType,
        sender: RecyclingSender<QViewData>,
        retry_interval: u64,
        running: Arc<AtomicBool>,
        health_tracker: Arc<NodeHealthTracker>,
    ) -> Result<(), ()> {
        info!("Starting direct service task for: {}", service_name);

        while running.load(Ordering::Acquire) {
            match Self::create_subscriber(&node, &service_name, &data_type) {
                Ok(connection) => {
                    info!("Connected to service: {}", service_name);

                    // Process data from this connection until it fails
                    while running.load(Ordering::Acquire) {
                        let _ = connection.process_data(&sender);

                        // check node health
                        if !health_tracker.check_health(&node) {
                            error!("Node health check failed for service: {}", service_name);
                            break;
                        }
                    }

                    if !running.load(Ordering::Acquire) {
                        info!("Shutting down worker for service task: {}", service_name);
                        return Ok(());
                    }

                    warn!("Lost connection to service: {}, will retry", service_name);
                }
                Err(e) => {
                    warn!(
                        "Could not connect to service {}: {}, retrying in {} seconds",
                        service_name, e, retry_interval
                    );

                    // check for shutdown periodically during the retry delay
                    let start = std::time::Instant::now();
                    while start.elapsed() < Duration::from_secs(retry_interval) {
                        if !running.load(Ordering::Acquire) {
                            break;
                        }
                        thread_sleep(Duration::from_millis(100));
                    }
                }
            }
        }

        info!("Shutting down service task: {}", service_name);
        Ok(())
    }

    /// Dynamic service discovery task
    fn dynamic_discovery_task(
        node: Arc<Node<ipc::Service>>,
        service_pattern: String,
        data_type: QViewDataType,
        sender: RecyclingSender<QViewData>,
        retry_interval: u64,
        running: Arc<AtomicBool>,
        health_tracker: Arc<NodeHealthTracker>,
    ) -> Result<(), ()> {
        info!("Starting dynamic discovery task for: {}", service_pattern);

        // Track active worker threads
        let mut active_wrks: HashMap<String, JoinHandle<Result<(), ()>>> = HashMap::new();
        let mut done_wrks = HashSet::new();

        // discover loop
        while running.load(Ordering::Acquire) {
            // check node health
            if !health_tracker.check_health(&node) {
                error!(
                    "Node health check failed for pattern: {}, shutting down",
                    service_pattern
                );
                running.store(false, Ordering::Relaxed);
                break;
            }

            // find services matching our pattern
            let avail_services = match Self::find_matching_services(&service_pattern) {
                Ok(services) => services,
                Err(e) => {
                    warn!("Service discovery error: {}", e);
                    thread_sleep(Duration::from_secs(retry_interval));
                    continue;
                }
            };

            debug!(
                "Found {} services matching pattern: {}",
                avail_services.len(),
                service_pattern
            );

            // crate workers for new services
            for service_name in &avail_services {
                if active_wrks.contains_key(service_name) {
                    continue;
                }

                // if this service was previously completed allow it to be reconnected
                if done_wrks.contains(service_name) {
                    info!("Service reappeared, reconnecting: {}", service_name);
                    done_wrks.remove(service_name);
                } else {
                    info!("Discovered new service: {}", service_name);
                }

                // create worker for this service
                let wrkr_node = node.clone();
                let wrkr_service = service_name.clone();
                let wrkr_data_type = data_type.clone();
                let wrkr_sender = sender.clone();
                let wrkr_running = running.clone();
                let health_trkr = health_tracker.clone();
                let wrkr_retry = retry_interval;

                let handle = thread_spawn(move || {
                    Self::direct_service_task(
                        wrkr_node,
                        wrkr_service,
                        wrkr_data_type,
                        wrkr_sender,
                        wrkr_retry,
                        wrkr_running,
                        health_trkr,
                    )
                });

                active_wrks.insert(service_name.clone(), handle);
            }

            // clean up workers for services that no longer exist
            let curr_services: Vec<String> = active_wrks.keys().cloned().collect();
            for service_name in curr_services {
                if !avail_services.contains(&service_name) {
                    if let Some(_handle) = active_wrks.remove(&service_name) {
                        info!("Service no longer available: {}", service_name);
                        done_wrks.insert(service_name);
                    }
                }
            }

            // wait before next discovery scan
            thread_sleep(Duration::from_secs(1));
        }
        info!("Dynamic discovery task completed");

        // Join all worker threads
        for (service_name, handle) in active_wrks {
            if handle.is_finished() {
                match handle.join() {
                    Ok(_) => debug!("Worker thread for {} completed", service_name),
                    Err(_) => error!("Worker thread for {} panicked", service_name),
                }
            }
        }

        info!("Dynamic discovery task for {} completed", service_pattern);

        Ok(())
    }

    /// Process ImageStreams by sending each frame individually
    ///
    /// This extracts each frame from the ImageStreams data, creates a CameraFrame
    /// for each one, and sends them individually to the viewer.
    ///
    /// * `payload` - The payload containing ImageStreams data
    /// * `tx` - Channel sender for forwarding data to the viewer
    #[inline]
    fn process_image_stream_message(
        payload: &ImageStreamMessage,
        sender: &RecyclingSender<QViewData>,
    ) -> Result<(), ()> {
        if payload.image.metadata.data_len == 0 {
            return Ok(());
        }

        // Use non-blocking send - don't wait if buffer is full
        match sender.try_send_ref() {
            Ok(mut slot) => {
                // Optimize slot reuse
                match slot.deref_mut() {
                    QViewData::Frame(ref mut envelope) => {
                        // Update existing frame
                        envelope.processing_timestamp = QViewDataEnvelope::<()>::get_timestamp_ns();
                        envelope.data.metadata = payload.image.metadata;

                        envelope.data.image_data.clear();
                        envelope
                            .data
                            .image_data
                            .extend_from_slice(payload.image.data.as_slice());

                        envelope.data.detections.clear();
                        envelope
                            .data
                            .detections
                            .extend_from_slice(payload.detections.as_slice());
                    }
                    _ => {
                        // Create new frame
                        *slot = QViewData::Frame(QViewDataEnvelope {
                            data: CameraFrame {
                                image_data: Vec::from(payload.image.data.as_slice()),
                                metadata: payload.image.metadata,
                                detections: Vec::from(payload.detections.as_slice()),
                            },
                            processing_timestamp: QViewDataEnvelope::<()>::get_timestamp_ns(),
                        });
                    }
                }

                Ok(())
            }
            Err(_) => {
                debug!(
                    "Buffer full, skipped frame from stream_id={}",
                    payload.image.metadata.stream_id
                );
                Ok(())
            }
        }
    }
}
