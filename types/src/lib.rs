use iceoryx2::prelude::PlacementDefault;
use iceoryx2_bb_container::{byte_string::FixedSizeByteString, vec::FixedSizeVec};
use q_common::detect::BoundingBox;
use serde::{Deserialize, Serialize};
use std::time::{SystemTime, UNIX_EPOCH};
use strum_macros::{AsRefStr, Display, EnumString};

// Constants used for sizing fixed arrays
pub const MAX_DETECTIONS_PER_IMAGE: usize = 100;
pub const MAX_IMAGE_BYTES: usize = 1920 * 1080 * 3;

#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PlacementDefault)]
pub struct ImageMetadata {
    pub frame: u64,           // Frame index (logical order of frames in the video stream)
    pub sequence: u64,        // Monotonic sequence number (helps track the exact order of messages)
    pub global_sequence: u64, // Global counter across all sequences
    pub stream_id: u32,       // Unique per sequence (MOT17-02 -> 2)
    pub timestamp: u64,       // Timestamp in nanoseconds
    pub data_len: u32,        // Length of image data in bytes
    pub width: u32,           // Image width in pixels
    pub height: u32,          // Image height in pixels
    pub channels: u8, // Number of color channels (3 for RGB/BGR, 4 for RGBA, 1 for grayscale)
    pub compression_type: u8, // 0 = raw, 1 = jpg, etc
}

/// This is used for iceoryx2 shared memory communication
/// Not the same message used for QViewData
#[repr(C)]
#[derive(Clone, Debug, Default, PlacementDefault)]
pub struct ImageFrame {
    pub metadata: ImageMetadata,
    pub data: FixedSizeVec<u8, MAX_IMAGE_BYTES>,
}

#[derive(Clone, Debug, Default, strum_macros::EnumDiscriminants, strum_macros::Display)]
#[strum_discriminants(derive(strum_macros::EnumIter))]
pub enum DetectionClass {
    AprilTag,
    Badge,
    Bag,
    Car,
    Cow,
    #[default]
    Invalid,
    LicensePlate,
    #[strum(to_string = "{0}")]
    Open(FixedSizeByteString<80>),
    Person,
    Truck,
    Vehicle,
}

impl DetectionClass {
    pub fn color_rgb(&self) -> [u8; 3] {
        use strum::IntoEnumIterator;

        const PHI: f32 = 0.618_034;
        const SAT: f32 = 0.75;
        const BASE_LIGHT: f32 = 0.55;
        const ALT_LIGHT: f32 = 0.42;
        const HUE_OFFSET: f32 = 0.50;

        let idx = DetectionClassDiscriminants::iter()
            .position(|disc| disc == DetectionClassDiscriminants::from(self))
            .unwrap_or_default() as u32;

        let hue = ((HUE_OFFSET + idx as f32 * PHI) % 1.0) * 360.0;
        let light = if idx % 2 == 0 { BASE_LIGHT } else { ALT_LIGHT };

        hsl_to_rgb(hue, SAT, light)
    }
}

fn hsl_to_rgb(h: f32, s: f32, l: f32) -> [u8; 3] {
    let c = (1.0 - (2.0 * l - 1.0).abs()) * s;
    let h_prime = h / 60.0;
    let x = c * (1.0 - (h_prime % 2.0 - 1.0).abs());

    let (r1, g1, b1) = match h_prime as i32 {
        0 => (c, x, 0.0),
        1 => (x, c, 0.0),
        2 => (0.0, c, x),
        3 => (0.0, x, c),
        4 => (x, 0.0, c),
        _ => (c, 0.0, x),
    };

    let m = l - 0.5 * c;
    [
        ((r1 + m) * 255.0).round() as u8,
        ((g1 + m) * 255.0).round() as u8,
        ((b1 + m) * 255.0).round() as u8,
    ]
}

impl From<&q_common::DetectionClass> for DetectionClass {
    fn from(x: &q_common::DetectionClass) -> Self {
        match x {
            q_common::DetectionClass::AprilTag { .. } => Self::AprilTag,
            q_common::DetectionClass::Badge => Self::Badge,
            q_common::DetectionClass::Bag => Self::Bag,
            q_common::DetectionClass::Car => Self::Car,
            q_common::DetectionClass::Cow => Self::Cow,
            q_common::DetectionClass::LicensePlate { .. } => Self::LicensePlate,
            q_common::DetectionClass::Open { open } => Self::Open(
                FixedSizeByteString::from_bytes_truncated(open.as_str().as_bytes()),
            ),
            q_common::DetectionClass::Person => Self::Person,
            q_common::DetectionClass::Truck => Self::Truck,
            q_common::DetectionClass::Vehicle => Self::Vehicle,
            _ => Self::Invalid,
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct Detection {
    pub class: DetectionClass,
    pub bbox: BoundingBox,
    pub conf: f32,
    pub timestamp: u64,
    pub track_id: Option<i64>,
    pub track_vel_xy: Option<(f32, f32)>,
}

/// New type representing a single stream's image and its detections.
/// Each shared memory publisher will publish a message of this type for each frame.
/// Not the same message used for QViewData
#[repr(C)]
#[derive(Clone, Debug, Default, PlacementDefault)]
pub struct ImageStreamMessage {
    pub image: ImageFrame,
    // FixedSizeVec is used to avoid dynamic memory allocation in shared memory.
    pub detections: FixedSizeVec<Detection, MAX_DETECTIONS_PER_IMAGE>,
}

/// # All the QView specific data types
/// These types handle various data encapsulation for visualizing
/// These types are what other services wrap their data in before sending

/// A wrapper for any data type that adds processing metadata
#[derive(Clone, Debug)]
pub struct QViewDataEnvelope<T> {
    pub data: T,                   // Payload
    pub processing_timestamp: u64, // When this was processed by viewer in nanoseconds
}

impl<T> QViewDataEnvelope<T> {
    pub fn new(data: T) -> Self {
        Self {
            data,
            processing_timestamp: Self::get_timestamp_ns(),
        }
    }

    /// Get current timestamp in nanoseconds
    pub fn get_timestamp_ns() -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos() as u64
    }
}

impl<T: Default> Default for QViewDataEnvelope<T> {
    fn default() -> Self {
        Self {
            data: T::default(),
            processing_timestamp: 0,
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct CameraFrame {
    pub image_data: Vec<u8>,     // Raw image bytes
    pub metadata: ImageMetadata, // Metadata from the original ImageFrame
    pub detections: Vec<Detection>,
}

/// Batch of camera frames from a single source, grouped for efficiency
#[derive(Clone, Debug, Default)]
pub struct CameraFrameBatch {
    pub frames: Vec<CameraFrame>,
    pub source_id: u32, // Unique identifier for the source (usually stream_id)
}

#[derive(Clone, Debug, Default)]
pub struct MetricsData {
    pub metric_name: String,
    pub value: f64,
    pub source: String,
}

#[derive(Clone, Debug, Default)]
pub struct StateEventData {
    pub entity_id: String,
    pub previous_state: String,
    pub new_state: String,
}

#[derive(Clone, Debug, Default)]
pub struct LogData {
    pub level: String,
    pub message: String,
    pub source: String,
}

/// Data types that can be sent through the qview system
#[derive(Clone, Debug, Default, Display)]
pub enum QViewData {
    #[default]
    None,
    Frame(QViewDataEnvelope<CameraFrame>),
    FrameBatch(QViewDataEnvelope<CameraFrameBatch>),
    Metrics(QViewDataEnvelope<MetricsData>),
    StateEvent(QViewDataEnvelope<StateEventData>),
    LogMessage(QViewDataEnvelope<LogData>),
}

/// Discriminants for QViewData variants, used in configuration
/// to specify service types without requiring the associated data
#[derive(
    Clone, Debug, PartialEq, Display, Deserialize, EnumString, AsRefStr, Default, Serialize,
)]
pub enum QViewDataType {
    Frame,
    #[default]
    FrameBatch,
    Metrics,
    StateEvent,
    LogMessage,
}

impl QViewDataType {
    /// Create QViewDataType from QViewData
    pub fn from_qview_data(data: &QViewData) -> Self {
        match data {
            QViewData::Frame(_) => QViewDataType::Frame,
            QViewData::FrameBatch(_) | QViewData::None => QViewDataType::FrameBatch,
            QViewData::Metrics(_) => QViewDataType::Metrics,
            QViewData::StateEvent(_) => QViewDataType::StateEvent,
            QViewData::LogMessage(_) => QViewDataType::LogMessage,
        }
    }
}
