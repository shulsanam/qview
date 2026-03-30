mod prelude {
    pub(crate) use derivative::Derivative;
    pub(crate) use derive_new::new as New;

    pub(crate) use q_common::channel::{RecyclingReceiver, RecyclingSender};
    pub(crate) use q_common::core::rule::AlertRules;
    pub(crate) use q_common::time::Clock;
    pub(crate) use q_common::ApiEndpoint;
    pub(crate) use serde::{Deserialize, Serialize};
    pub(crate) use spdlog::{debug, error, info, warn};
    pub(crate) use std::sync::{
        atomic::AtomicBool, atomic::AtomicU64, atomic::Ordering, Arc, OnceLock,
    };
    pub(crate) use std::thread::{sleep as thread_sleep, spawn as thread_spawn, JoinHandle};
    pub(crate) use std::{boxed::Box, env::var as env_var};
}

pub mod receiver;
pub use receiver::{Receiver, ReceiverConfig, ReceiverInitializer};

pub mod types {
    pub use qview_types::*;
}

pub mod viewer;
pub use viewer::*;

pub mod alert_handlers;
pub use alert_handlers::*;

pub mod overlay;
pub use overlay::*;

use prelude::*;

pub const DEFAULT_BUFFER_CAPACITY: usize = 10;

#[derive(Clone, Debug, Derivative, Deserialize, PartialEq, Serialize)]
#[derivative(Default)]
pub struct QViewConfig {
    pub receiver_config: ReceiverConfig,
    pub viewer_config: ViewerConfig,
    #[derivative(Default(value = "\"info\".into()"))]
    pub log_level: String,

    #[derivative(Default(value = "None"))]
    pub buffer_capacity: Option<usize>,
}

static QVIEW_DATA_ROOT: OnceLock<&'static str> = OnceLock::new();

pub fn qview_data_root() -> &'static str {
    QVIEW_DATA_ROOT.get_or_init(|| {
        let mut root = env_var("QVIEW_DATA_ROOT")
            .inspect_err(|_| eprintln!("QVIEW_DATA_ROOT not found!!!"))
            .unwrap_or_default();

        if root.ends_with('/') {
            root.pop();
        }

        Box::leak(Box::new(root))
    })
}

impl QViewConfig {
    // Helper function to get buffer capacity with fallback
    pub fn get_buffer_capacity(&self) -> usize {
        self.buffer_capacity.unwrap_or(DEFAULT_BUFFER_CAPACITY)
    }
}

/// Convert a string log level to the corresponding spdlog LevelFilter
pub fn string_to_log_level(level: &str) -> spdlog::Level {
    match level.trim().to_lowercase().as_str() {
        "trace" => spdlog::Level::Trace,
        "debug" => spdlog::Level::Debug,
        "info" => spdlog::Level::Info,
        "warning" | "warn" => spdlog::Level::Warn,
        "error" => spdlog::Level::Error,
        "critical" => spdlog::Level::Critical,
        _ => {
            eprintln!("Unknown log level '{level}', defaulting to 'info'");
            spdlog::Level::Info
        }
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use std::{
        fs::*,
        io::{ErrorKind, Write},
        path::PathBuf,
    };

    fn generate_config(config: &QViewConfig, path: &str) -> Result<(), ()> {
        let parent = PathBuf::from(path)
            .parent()
            .map(|x| x.to_string_lossy().into_owned())
            .unwrap_or_default();

        if let Err(e) = create_dir_all(parent) {
            if !matches!(e.kind(), ErrorKind::AlreadyExists) {
                eprintln!("Failed to create config directory: {e:?}");
                return Err(());
            }
        }

        let mut f = File::create(path)
            .map_err(|e| println!("Could not open {path} to write config {config:?}: {e:?}"))?;

        serde_json::to_writer_pretty(&mut f, config)
            .map_err(|e| println!("Could not write config {config:?} to {path}: {e:?} "))?;

        f.flush()
            .map_err(|e| println!("Could not flush config file at {path}: {e:?}"))
    }

    // #[test]
    // fn generate_default_config() -> Result<(), ()> {
    //     let config_root = format!("{}/config", qview_data_root());
    //     let default_config = Default::default();
    //     let default_path = format!("{config_root}/qview.json");
    //     generate_config(&default_config, &default_path)
    // }
}
