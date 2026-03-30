use clap::Parser;
use mimalloc::MiMalloc;
use q_common::{channel_recycling, ApiEndpoint};
use qview::{
    qview_data_root, receiver::Receiver, string_to_log_level, types::QViewData, viewer::Viewer,
    QViewConfig,
};
use serde_json::from_reader;
use spdlog::{debug, error, info, warn};
use std::fs::File;
use std::sync::{atomic::AtomicBool, atomic::Ordering, Arc};

// Use `mimalloc` in place of the default glibc allocator.
//
// More information on mimalloc can be found [here](https://www.tweag.io/blog/2023-08-10-rust-static-link-with-mimalloc)
#[global_allocator]
static GLOBAL: MiMalloc = MiMalloc;

#[derive(Clone, Debug, Default, Parser, PartialEq)]
pub struct CliArgs {
    /// Endpoint path defining where to retrieve persisted rules from the web backend
    /// to visualize rule sets
    #[arg(
        long,
        num_args = 0..=1,
        default_missing_value = "http://127.0.0.1:4000/v1/alert-rules",
        value_name = "ENDPOINT",
        value_parser = clap::value_parser!(ApiEndpoint)
    )]
    rule_endpoint: Option<ApiEndpoint>,

    /// Endpoint path defining where alerts are posted to.
    /// Should be local since we start a server listening for alerts
    /// from qalert which points at qview
    #[arg(
        long,
        num_args = 0..=1,
        default_missing_value = "http://127.0.0.1:4000/v1/alerts",
        value_name = "ENDPOINT",
        value_parser = clap::value_parser!(ApiEndpoint)
    )]
    alert_endpoint: Option<ApiEndpoint>,

    /// Path to `QViewConfig` json within `QVIEW_CONFIG_ROOT`.
    #[clap(default_value = "config/qview.json")]
    pub config_path: String,
}

impl TryFrom<&CliArgs> for QViewConfig {
    type Error = ();
    fn try_from(args: &CliArgs) -> Result<Self, Self::Error> {
        let config_path = format!("{}/{}", qview_data_root(), &args.config_path);

        let mut config_file = match File::open(&config_path) {
            Ok(cf) => cf,
            Err(e) => {
                error!("Could not load config file at {config_path}: {e:?}");
                return Err(());
            }
        };

        from_reader::<_, QViewConfig>(&mut config_file).map_err(|e| {
            error!("Could not parse qview config from file {config_path}: {e:?}");
        })
    }
}

/// RAII module context wrapper.
struct QViewContext;

impl QViewContext {
    fn new(log_level_str: &str) -> Result<Self, ()> {
        use nix::sys::mman::{mlockall, MlockAllFlags};

        // Page-lock memory to prevent page faults
        if let Err(e) = mlockall(MlockAllFlags::all()) {
            warn!("Failed to page-lock memory: are you sudo?: {e:?}");
        }

        // Set process niceness
        let rc = unsafe { nix::libc::nice(-10) };
        if rc != -20 {
            spdlog::warn!("Failed to set process niceness. Are you sudo?")
        }

        // Convert string to appropriate log level
        let level = string_to_log_level(log_level_str);

        spdlog::default_logger().set_level_filter(spdlog::LevelFilter::MoreSevereEqual(level));
        Ok(Self)
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Parse command-line arguments
    let args = CliArgs::parse();
    spdlog::info!("{args:?}");

    // Load configuration, handling potential errors
    let config = QViewConfig::try_from(&args).map_err(|_| "Failed to load configuration")?;
    spdlog::info!("{config:?}");

    // Initialize the application context
    // This ensures proper setup before main processing begins
    let _context: QViewContext = QViewContext::new(&config.log_level)
        .map_err(|_| "Failed to initialize application context")?;

    // Create a shared running flag (true means the application should continue running)
    let running = Arc::new(AtomicBool::new(true));
    let running_clone = running.clone();

    // Set up Ctrl+C handler
    ctrlc::set_handler(move || {
        info!("Received Ctrl+C signal, initiating graceful shutdown...");
        running_clone.store(false, Ordering::Release);
    })?;

    // create a thingbuf between receiver and viewer
    let buffer_capacity = config.get_buffer_capacity();
    info!(
        "Creating channel between receiver and viewer with buffer capacity: {}",
        buffer_capacity
    );
    let (sender, receiver) = channel_recycling::<QViewData>(buffer_capacity);

    // init receiver
    let data_receiver_init = qview::receiver::ReceiverInitializer::new(sender, running.clone());
    let data_receiver = Receiver::new(&config.receiver_config, data_receiver_init);
    info!("Receiver initialized");

    // init viewer
    let viewer_init = qview::viewer::ViewerInitializer::new(receiver, running.clone());
    let viewer = Viewer::new(&config.viewer_config, viewer_init, args.rule_endpoint);
    info!("Viewer initialized");

    let mut tasks: Vec<_> = data_receiver
        .into_tasks()
        .chain(viewer.into_tasks(args.alert_endpoint))
        .collect();

    info!("Started {} tasks", tasks.len());

    let mut completed_tasks = 0;
    let mut failed_tasks = 0;

    for (i, task) in tasks.drain(..).enumerate() {
        match task.join() {
            Ok(Ok(_)) => {
                completed_tasks += 1;
                debug!("Task {} completed successfully", i);
            }
            Ok(Err(_)) => {
                failed_tasks += 1;
                error!("Task {} completed with error", i);
            }
            Err(_) => {
                failed_tasks += 1;
                error!("Task {} panicked", i);
            }
        }
    }

    info!(
        "Task execution completed: {} succeeded, {} failed",
        completed_tasks, failed_tasks
    );

    info!("QView shutting down");
    Ok(())
}
