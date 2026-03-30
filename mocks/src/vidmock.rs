use clap::Parser;
use crossbeam::channel::{bounded, Sender};
use iceoryx2::port::publisher::Publisher;
use iceoryx2::prelude::*;
use indicatif::{MultiProgress, ProgressBar, ProgressStyle};
use ini::Ini;
use mimalloc::MiMalloc;
use opencv::{imgcodecs, prelude::*};
use q_common::detect::{BoundingBox, DetectionClass};
use q_common::Clock;
use qview_types::{Detection, ImageMetadata, ImageStreamMessage};
use std::error::Error;
use std::fs::{self, File};
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::sync::{
    atomic::{AtomicBool, AtomicU64, Ordering},
    Arc,
};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

// Use `mimalloc` in place of the default glibc allocator
#[global_allocator]
static GLOBAL: MiMalloc = MiMalloc;

// Global counter for total ordering
static GLOBAL_SEQ_COUNTER: AtomicU64 = AtomicU64::new(0);

const MAX_DETECTIONS: usize = 50;

// CLI Arguments
#[derive(Parser, Debug)]
#[command(name = "MOT Streamer")]
#[command(about = "Streams MOT data from a directory using Iceoryx2 and Rerun", long_about = None)]
struct Cli {
    /// Path to the MOT directory
    #[arg(short, long)]
    data_dir: String,

    /// Enable direct JPEG streaming (more efficient, less CPU usage)
    #[arg(short, long, default_value_t = false)]
    compress: bool,

    /// JPEG quality (1-100) when re-encoding is needed
    #[arg(short, long, default_value_t = 85)]
    quality: i32,
}

/// message to signal worker thread status
enum WorkerStatus {
    Completed,
    Error(String),
}

/// read seqinfo.ini for frame rate and image size
fn parse_seqinfo(seqinfo_path: &Path) -> Option<(u32, (u32, u32))> {
    let conf = Ini::load_from_file(seqinfo_path).ok()?;
    let section = conf.section(Some("Sequence"))?;
    let frame_rate = section.get("frameRate")?.parse::<u32>().ok()?;
    let im_width = section.get("imWidth")?.parse::<u32>().ok()?;
    let im_height = section.get("imHeight")?.parse::<u32>().ok()?;
    Some((frame_rate, (im_width, im_height)))
}

/// read gt.txt to extract detections per frame
/// each frame index maps to a list of detections
fn parse_detections(gt_path: &Path) -> Result<Vec<Vec<Detection>>, std::io::Error> {
    let file = File::open(gt_path)?;
    let reader = BufReader::new(file);

    // temporary vectors to build detections before wrapping in Arc
    let mut temp_frames: Vec<Vec<Detection>> = Vec::new();

    for line in reader.lines() {
        let line = line?;
        let values: Vec<f32> = line
            .split(',')
            .filter_map(|s| s.parse::<f32>().ok())
            .collect();

        if values.len() < 9 {
            continue; // skip incorrect format
        }

        let frame_idx = values[0] as usize; // frame index (1-based)
        if frame_idx >= temp_frames.len() {
            temp_frames.resize(frame_idx + 1, vec![]);
        }

        let detection = Detection {
            class: DetectionClass::default(),
            bbox: BoundingBox {
                x: values[2],
                y: values[3],
                width: values[4],
                height: values[5],
            },
            conf: values[6],
            timestamp: get_timestamp_ns(),
        };

        if temp_frames[frame_idx - 1].len() < MAX_DETECTIONS {
            temp_frames[frame_idx - 1].push(detection);
        }
    }

    // convert temp vectors to Arc-wrapped vectors for zero-copy sharing
    let detections_per_frame = temp_frames
        .into_iter()
        .map(|frame_detections| frame_detections)
        .collect();

    Ok(detections_per_frame)
}

/// read and sort all image files upfront
fn get_image_paths(dir: &PathBuf) -> std::io::Result<Vec<PathBuf>> {
    let mut entries: Vec<PathBuf> = fs::read_dir(dir)?
        .filter_map(Result::ok)
        .filter(|entry| entry.path().is_file())
        .map(|entry| entry.path())
        .collect();

    entries.sort_by(|a, b| a.file_name().cmp(&b.file_name()));

    Ok(entries)
}

/// get current timestamp in nanoseconds
fn get_timestamp_ns() -> u64 {
    Clock::new().now().as_nanos() as u64
}

/// Read an image using OpenCV into shared memory
fn load_image(
    stream_id: u32,
    image_path: &Path,
    width: u32,
    height: u32,
    frame_index: u64,
    local_seq: &AtomicU64,
    use_compression: bool,
    jpeg_quality: i32,
) -> Result<(ImageMetadata, Vec<u8>), String> {
    // check if we can directly read the file as a JPEG
    let is_jpeg = image_path.extension().map_or(false, |ext| {
        ext.to_str().unwrap_or("").to_lowercase() == "jpg"
            || ext.to_str().unwrap_or("").to_lowercase() == "jpeg"
    });

    let timestamp = get_timestamp_ns();
    let sequence = local_seq.fetch_add(1, Ordering::Relaxed);
    let global_sequence = GLOBAL_SEQ_COUNTER.fetch_add(1, Ordering::Relaxed);

    // messy block to handle encoded images but wtver
    let (img_data, compression_type) = if use_compression && is_jpeg {
        // direct jpg when compression is enabled
        match std::fs::read(image_path) {
            Ok(data) => {
                (data, 1) // 1 = jpg
            }
            Err(e) => return Err(format!("Failed to read file: {:?}", e)),
        }
    } else {
        let img = imgcodecs::imread(image_path.to_str().unwrap(), imgcodecs::IMREAD_COLOR)
            .map_err(|_| "Failed to read image".to_string())?;

        if img.empty() {
            return Err("Image is empty".to_string());
        }

        if use_compression && !is_jpeg {
            // compress if not jpg
            let mut buf = opencv::core::Vector::new();
            let compression_params =
                opencv::core::Vector::from_slice(&[imgcodecs::IMWRITE_JPEG_QUALITY, jpeg_quality]);

            imgcodecs::imencode(".jpg", &img, &mut buf, &compression_params)
                .map_err(|_| "Failed to compress image".to_string())?;

            (buf.to_vec(), 1) // 1 = jpg
        } else {
            // raw image data when compression is disabled
            let img_bytes = img
                .data_bytes()
                .map_err(|_| "Failed to get image bytes".to_string())?;
            (img_bytes.to_vec(), 0) // 0 = no compression
        }
    };

    let data_len = img_data.len() as u32;

    if data_len as usize > MAX_IMAGE_BYTES {
        return Err(format!(
            "Image size ({} bytes) exceeds buffer limit ({})",
            data_len, MAX_IMAGE_BYTES
        ));
    }

    let metadata = ImageMetadata {
        frame: frame_index,
        sequence,
        global_sequence,
        stream_id,
        timestamp,
        data_len,
        width,
        height,
        channels: 3, // Assume BGR for MOT dataset
        compression_type,
    };

    Ok((metadata, img_data))
}

/// worker thread function to read and process MOT data
fn start_mot_stream(
    stream_id: u32,
    mot_dir: PathBuf,
    publisher: Publisher<ipc::Service, ImageStreamMessage, ()>,
    status_sender: Sender<WorkerStatus>,
    progress: MultiProgress,
    running: Arc<AtomicBool>,
    use_compression: bool,
    jpeg_quality: i32,
) -> Result<(), std::io::Error> {
    let seqinfo_path = mot_dir.join("seqinfo.ini");
    let img_dir: PathBuf = mot_dir.join("img1");
    let gt_path = mot_dir.join("gt/gt.txt");

    let (frame_rate, (width, height)) = parse_seqinfo(&seqinfo_path)
        .unwrap_or_else(|| panic!("Failed to parse seqinfo.ini for {}", mot_dir.display()));

    let local_seq_counter = AtomicU64::new(0);
    let frame_interval = Duration::from_millis(1000 / frame_rate as u64);
    let frame_interval_check = frame_interval.mul_f32(1.1); // allow a 10% margin

    let detections_per_frame = match parse_detections(&gt_path) {
        Ok(dets) => dets,
        Err(e) => {
            let _ = status_sender.send(WorkerStatus::Error(format!(
                "Failed to parse detections: {}",
                e
            )));
            return Err(e);
        }
    };

    // progress indicator
    let video_pb = progress.add(ProgressBar::new_spinner());
    video_pb.set_style(ProgressStyle::with_template("{prefix}: {msg}").unwrap());
    video_pb.set_prefix(format!(
        "Stream {}: {}x{} @ {}fps",
        stream_id, width, height, frame_rate
    ));

    // all image paths
    let image_paths = match get_image_paths(&img_dir) {
        Ok(paths) => paths,
        Err(e) => {
            let _ = status_sender.send(WorkerStatus::Error(format!(
                "Failed to get image paths: {}",
                e
            )));
            return Err(e);
        }
    };

    let total_frames = image_paths.len();
    video_pb.set_message(format!("Starting stream with {} frames", total_frames));

    let mut frame_index: u64 = 0;
    let mut last_frame_time = Instant::now();
    let mut frames_published = 0;

    for (frame_num, image_path) in image_paths.iter().enumerate() {
        // check if shutdown was requested
        if !running.load(Ordering::Relaxed) {
            video_pb.println(format!("Stream {} received shutdown signal", stream_id));
            let _ = status_sender.send(WorkerStatus::Completed);
            return Ok(());
        }

        // make sure the frame interval is respected
        let elapsed = last_frame_time.elapsed();
        if elapsed < frame_interval {
            thread::sleep(frame_interval - elapsed);
        } else if elapsed > frame_interval_check {
            // Allow a 10% margin
            // Only log when significantly behind to avoid log spam
            video_pb.println(format!(
                "WARNING: Stream {} processing time ({:?}) exceeds frame budget ({:?})",
                stream_id, elapsed, frame_interval
            ));
        }

        last_frame_time = Instant::now();

        // load image
        let (metadata, image_data) = match load_image(
            stream_id,
            image_path,
            width,
            height,
            frame_index,
            &local_seq_counter,
            use_compression,
            jpeg_quality,
        ) {
            Ok(result) => result,
            Err(e) => {
                video_pb.println(format!(
                    "Failed to load image at frame {}: {:?}",
                    frame_index, e
                ));
                continue;
            }
        };

        // get detections for this frame
        let frame_detections = detections_per_frame
            .get(frame_index as usize)
            .cloned()
            .unwrap_or_else(|| Vec::new());

        if let Ok(mut loan) = publisher.loan_uninit() {
            unsafe { ImageStreamMessage::placement_default(loan.payload_mut().as_mut_ptr()) };
            let mut loan = unsafe { loan.assume_init() };
            let payload = loan.payload_mut();

            payload.image.metadata = metadata;

            let copy_len = image_data.len().min(MAX_IMAGE_BYTES);
            payload
                .image
                .data
                .extend_from_slice(&image_data[..copy_len]);

            let det_copy_len = frame_detections.len().min(MAX_DETECTIONS);
            payload
                .detections
                .extend_from_slice(&frame_detections[..det_copy_len]);

            // "send" our data
            if let Err(e) = loan.send() {
                video_pb.println(format!("Failed to send frame: {:?}", e));
            } else {
                frames_published += 1;
            }
        } else {
            video_pb.println("Failed to loan memory:");
            thread::sleep(Duration::from_millis(5));
        }
        // update progress
        if frame_num % 10 == 0 || frame_num == total_frames - 1 {
            video_pb.set_message(format!(
                "Frame {}/{} ({} published)",
                frame_num + 1,
                total_frames,
                frames_published
            ));
        }
        video_pb.tick();

        frame_index += 1;
    }

    video_pb.finish_with_message(format!(
        "Completed {} frames, published {}",
        frame_index, frames_published
    ));
    let _ = status_sender.send(WorkerStatus::Completed);
    Ok(())
}

/// Create an individual service for a stream in iceoryx2
fn create_stream_service(
    node: &Arc<Node<ipc::Service>>,
    stream_id: u32,
) -> Result<Publisher<ipc::Service, ImageStreamMessage, ()>, Box<dyn Error>> {
    // Create a unique service name for this stream
    let service_name = format!("Vidmock/Stream{}", stream_id);

    // Create the service
    let service = Arc::as_ref(node)
        .service_builder(&ServiceName::new(&service_name)?)
        .publish_subscribe::<ImageStreamMessage>()
        .enable_safe_overflow(true)
        .history_size(1) // Keep only the latest
        .open_or_create()?;

    // Create a publisher
    let publisher = service
        .publisher_builder()
        .max_loaned_samples(10) // Allow up to 10 msgs
        .create()?;

    Ok(publisher)
}

fn main() -> Result<(), Box<dyn Error>> {
    let cli = Cli::parse();
    let mot_root_dir = PathBuf::from(&cli.data_dir);
    let mot_dirs: Vec<PathBuf> = fs::read_dir(&mot_root_dir)
        .expect("Failed to read MOT data directory")
        .filter_map(|entry| entry.ok().map(|e| e.path()))
        .filter(|path| path.join("seqinfo.ini").exists())
        .collect();

    if mot_dirs.is_empty() {
        eprintln!(
            "Error: No valid MOT sequences found in '{}'.",
            &cli.data_dir
        );
        std::process::exit(1);
    } else {
        println!(
            "Found the following directories:\n {:#?} with the compression: {}",
            mot_dirs, &cli.compress
        );
    }

    let progress: MultiProgress = MultiProgress::new();

    // Create a shared running flag (true means the application should continue)
    let running = Arc::new(AtomicBool::new(true));
    let running_clone = running.clone();

    // set up Ctrl+C handler
    ctrlc::set_handler(move || {
        println!("Received Ctrl+C, initiating graceful shutdown...");
        running_clone.store(false, Ordering::Relaxed);
    })?;

    // init iceoryx2 node
    let shm_node = Arc::new(
        NodeBuilder::new()
            .name(&NodeName::new("vidmock").unwrap())
            .create::<ipc::Service>()?,
    );

    // loop over again
    let continuous_loop = true; // maybe make it cli arg but wtver

    // publish loop
    while continuous_loop && running.load(Ordering::Relaxed) {
        // channel each worker thread uses to communicate status
        let (status_sender, status_receiver) = bounded::<WorkerStatus>(mot_dirs.len());

        // Store stream thread info
        struct ThreadInfo {
            handle: JoinHandle<Result<(), std::io::Error>>,
            _stream_id: u32, // thought it be useful
        }

        let mut active_threads = Vec::new();
        let mut streams_completed = 0;
        let mut streams_errored = 0;

        for (idx, mot_dir) in mot_dirs.iter().enumerate() {
            let stream_id = (idx + 1) as u32;

            // Create a status channel sender for this thread
            let thread_status_sender = status_sender.clone();

            let progress = progress.clone();
            let thread_running = running.clone();
            let mot_dir_clone = mot_dir.clone();
            let node = shm_node.clone();

            let handle = thread::spawn(move || -> Result<(), std::io::Error> {
                // publisher for this stream
                match create_stream_service(&node, stream_id) {
                    Ok(publisher) => start_mot_stream(
                        stream_id,
                        mot_dir_clone,
                        publisher,
                        thread_status_sender,
                        progress,
                        thread_running,
                        cli.compress,
                        cli.quality,
                    ),
                    Err(e) => {
                        eprintln!(
                            "Failed to create publisher for stream {}: {:?}",
                            stream_id, e
                        );
                        // Signal the error back to the main thread
                        let _ = thread_status_sender.send(WorkerStatus::Error(format!(
                            "Failed to create publisher: {}",
                            e
                        )));
                        Err(std::io::Error::new(
                            std::io::ErrorKind::Other,
                            format!("Publisher creation failed: {}", e),
                        ))
                    }
                }
            });

            active_threads.push(ThreadInfo {
                handle,
                _stream_id: stream_id,
            });
        }

        println!(
            "Spawned {} worker threads, each with its own stream publisher",
            active_threads.len()
        );
        println!("Stream services are named Vidmock/Stream1, Vidmock/Stream2, etc.");
        println!("Receivers can discover these services");

        // create a progress bar for the main thread
        let main_pb = progress.add(ProgressBar::new_spinner());
        main_pb.set_style(ProgressStyle::with_template("{spinner:.green} {msg}").unwrap());
        main_pb.set_prefix("vidmock");

        // progress tracking
        let mut last_progress_update = Instant::now();
        let progress_update_interval = Duration::from_secs(1);
        let total_streams = active_threads.len();

        // monitor loop
        while streams_completed + streams_errored < total_streams && running.load(Ordering::Relaxed)
        {
            // check for status messages from streams
            match status_receiver.recv_timeout(Duration::from_millis(100)) {
                Ok(WorkerStatus::Completed) => {
                    streams_completed += 1;
                    main_pb.println(format!(
                        "Stream completed. Progress: {}/{} complete, {} with errors",
                        streams_completed, total_streams, streams_errored
                    ));
                }
                Ok(WorkerStatus::Error(error_msg)) => {
                    streams_errored += 1;
                    main_pb.println(format!(
                        "Stream error: {}. Progress: {}/{} complete, {} with errors",
                        error_msg, streams_completed, total_streams, streams_errored
                    ));
                }
                Err(crossbeam::channel::RecvTimeoutError::Timeout) => {
                    // none just continue
                }
                Err(crossbeam::channel::RecvTimeoutError::Disconnected) => {
                    // all disconnected, we're done
                    break;
                }
            }

            // update status periodically
            if last_progress_update.elapsed() >= progress_update_interval {
                main_pb.set_message(format!(
                    "Monitoring streams: {}/{} complete, {} with errors",
                    streams_completed, total_streams, streams_errored
                ));

                main_pb.tick();
                last_progress_update = Instant::now();
            }

            // check node health
            if let Err(_) = Arc::as_ref(&shm_node).wait(Duration::from_millis(0)) {
                main_pb.println("Node is no longer operational");
                running.store(false, Ordering::Relaxed);
                break;
            }
        }

        // signal worker threads to shut down
        if running.load(Ordering::Relaxed) {
            main_pb.println("All streams completed or reported errors");
        } else {
            main_pb.println("Received shutdown signal");
        }

        running.store(false, Ordering::Relaxed);
        main_pb.println("Waiting for worker threads to terminate...");

        // wait for them to finish
        for thread_info in active_threads {
            let _ = thread_info.handle.join();
        }

        // if shutdown requested or not in continuous loop mode exit
        if !running.load(Ordering::Relaxed) || !continuous_loop {
            main_pb.println("Shutting down VidMock");
            break;
        }

        // Otherwise, prepare for the next iteration
        main_pb.println("All sequences completed, restarting from beginning...");
        running.store(true, Ordering::Relaxed);

        // Give a short pause before restarting
        thread::sleep(Duration::from_secs(2));
    }

    println!("VidMock has shut down gracefully");
    Ok(())
}
