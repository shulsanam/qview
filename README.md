# QView

QView is a visualization tool for video and telemetry. It receives image streams and associated detections over Iceoryx2 and displays them using the Rerun visualization library. Eventually will include telemetry which is easy with current abstractions.


## Building

```bash
cargo build --release
```

## Configuration

QView uses a JSON configuration file. The default configuration is located at:

```
${QVIEW_CONFIG_ROOT}/qview.json
```

You can create a custom config by generating a default one and modifying it:

```bash
QVIEW_CONFIG_ROOT=/path/to/config cargo test -- --nocapture generate_default_config
```

### Configuration Options

The configuration file contains two main sections:

- **`receiver_config`**: Defines the node and services for communication.
- **`viewer_config`**: Specifies the settings for the Rerun visualization viewer.


```json
{
  "receiver_config": {
    "node_name": "qview",
    "services": [
      {
        "service_name": "Vidmock/Detections",
        "enabled": true,
        "data_type": "FrameBatch",
        "retry_interval_seconds": 1
      }
    ]
  },
  "viewer_config": {
    "app_name": "QView",
    "connection_type": "Web",
    "web_port": 8080
  },
  "log_level": "debug"
}
```

### Receiver Configuration
### `node_name`
**Description:**  
Unique identifier for the Iceoryx2 communication node.

**Example:**  
`"qview"`

### `services`
**Description:**  
A list of services to connect to. Each service object includes:

#### `service_name`
- **Description:** The exact Iceoryx2 service name.
- **Example:** `"Vidmock/Detections"`

#### `enabled`
- **Description:** Whether to connect to this service.
- **Values:** `true` or `false`

#### `data_type`
- **Description:** The type of data expected from the service.
- **Options:** `"Frame"`, `"FrameBatch"`, `"Metrics"`, `"StateEvent"`, `"LogMessage"`
- **Default:** `"FrameBatch"`

#### `retry_interval_seconds`
- **Description:** The time between reconnection attempts (in seconds).
- **Example:** `1` (retry every second)

### Viewer Configuration Options
### `app_name`
**Description:**  
The display name for the Rerun visualization.

**Example:**  
`"QView"`

### `connection_type`
**Description:**  
Specifies the visualization mode.

**Options:**
- `"Web"`: Web-based viewer
- `"TCP"`: Connect to an existing Rerun viewer
- `"Native"`: Spawn a native desktop viewer

### `web_port`
**Description:**  
The network port used by the web viewer.

**Example:**  
`8080`



## Running

1. First, start the Rerun viewer (if using TCP mode):

```bash
rerun
```

2. Run QView:

```bash
QVIEW_CONFIG_ROOT=/path/to/config cargo run --release
```

3. Run the VidMock publisher to stream MOT datasets:

```bash
cargo run --release --bin vidmock -- --data-dir /path/to/mot/datasets
```

## Tests

Run tests with 

```bash
cargo test --lib --features test-mode
```

to avoid stack overlflow when running them.

## Architecture

QView consists of:

1. **Receiver**: Subscribes to Iceoryx2 shared memory and receives image frames and detections
2. **Viewer**: Processes frames and visualizes them using Rerun

Each MOT dataset stream is identified by a unique stream ID, and frames are displayed with their associated bounding box detections.

## Troubleshooting

- If you see "Failed to create iceoryx2 node" errors, ensure no other process is using the same node name
- If no frames appear in the viewer, check that VidMock is running and publishing to the correct service name
- For visualization issues, try setting `use_tcp: false` to spawn a new Rerun viewer instance
- If viewing in the browser make sure the URL looks somewhat like the following. 
  '''
  http://localhost:8080/?url=ws://localhost:9877
  '''
