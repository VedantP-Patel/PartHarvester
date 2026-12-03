# 📡 PartHarvester API, WebSocket & Desktop IPC Reference

PartHarvester exposes a RESTful API and real-time WebSocket stream in **Web Edition**, and typed Tauri v2 IPC commands + event telemetry in **Desktop Edition (`v2.2.0`)**.

Base URL (Web Edition): `http://localhost:5000` *(automatically probes ports `5000..5025` if `5000` is occupied or reserved by Windows Hyper-V/WSL2)*

---

## 1. REST API Endpoints

### 1.1 Ingest & Add Links
**`POST /api/add`**

Adds a PrivateBin URL or raw list of links to the download queue.

- **Request Body**:
  ```json
  {
    "input_text": "https://paste.fitgirl-repacks.site/?99e460e2438a1459#36CYUjqDBywuhLVUUoEbSyT6RaWpC7bLkE2qDHTuKrpFV",
    "download_dir": "D:\\Downloads\\PartHarvester",
    "auto_extract": true
  }
  ```
- **Response**:
  ```json
  {
    "status": "ok",
    "count": 10,
    "tasks": ["a1b2c3d4", "e5f6g7h8", ...]
  }
  ```

---

### 1.2 Get Application Status
**`GET /api/status`**

Returns overall metrics, task queue, active adapters, and extraction jobs.

- **Response**:
  ```json
  {
    "tasks": [
      {
        "id": "a1b2c3d4",
        "original_url": "https://fuckingfast.co/part01.rar",
        "filename": "game_part01.rar",
        "file_size": 2147483648,
        "downloaded_bytes": 1073741824,
        "status": "DOWNLOADING",
        "assigned_adapter": "Wi-Fi (10.225.0.236)",
        "speed_bytes_sec": 5242880.0,
        "eta_seconds": 204
      }
    ],
    "adapters": [
      {
        "name": "Wi-Fi",
        "ip_address": "10.225.0.236",
        "friendly_type": "Wi-Fi",
        "is_enabled": true,
        "current_speed_bytes": 5242880.0
      }
    ],
    "metrics": {
      "total_speed_bytes_sec": 15728640.0,
      "total_downloaded_bytes": 5368709120,
      "total_size_bytes": 21474836480,
      "active_downloads": 3,
      "queued_downloads": 7,
      "completed_downloads": 0,
      "failed_downloads": 0
    }
  }
  ```

---

### 1.3 Queue & Folder Controls
- **`POST /api/pause/{task_id}`**: Pauses a specific download task.
- **`POST /api/resume/{task_id}`**: Resumes a paused or failed task.
- **`POST /api/pause-all`**: Pauses all active downloads.
- **`POST /api/resume-all`**: Resumes all paused downloads.
- **`POST /api/retry-failed`**: Re-queues all failed downloads.
- **`POST /api/queue/sort`**: Sorts queue items by filename, progress, size, or status (`criterion`).
- **`POST /api/queue/reorder/{task_id}`**: Moves a task (`top`, `up`, `down`).
- **`POST /api/queue/clear-completed`**: Removes completed entries from the queue view.
- **`DELETE /api/task/{task_id}?delete_file=false`**: Cancels and removes a download item (set `delete_file=true` to also delete its `.part` / downloaded file from disk).
- **`POST /api/queue/clear-all?delete_files=false`**: Clears the queue (set `delete_files=true` to also delete local files on disk).
- **`POST /api/open-folder`**: Opens the configured download directory in the OS file explorer.
- **`POST /api/open-file/{task_id}`**: Reveals or opens a task's downloaded `.part` or completed file.

---

### 1.4 Network Adapter Toggling & Dynamic Hand-off
**`POST /api/adapters/toggle`**

Enables or disables an interface for Combinational Net downloading.

- **Request Body**:
  ```json
  {
    "ip_address": "192.168.42.129",
    "enabled": true
  }
  ```

**`POST /api/task/{task_id}/handoff`**

Manually switches an active download to a specific network adapter with seamless HTTP Range resumption.

- **Request Body**:
  ```json
  {
    "target_ip": "192.168.42.129"
  }
  ```
- **Response**:
  ```json
  {
    "status": "ok"
  }
  ```

---

### 1.5 Application Settings
- **`GET /api/settings`**: Retrieves current settings.
- **`POST /api/settings`**: Updates engine settings and reapplies auto-tune / manual caps.
  - **Request Body**:
    ```json
    {
      "download_dir": "D:\\Downloads\\Games",
      "auto_tune": true,
      "max_concurrency": 4,
      "segments_per_file": 4,
      "buffer_size_kb": 256,
      "work_stealing_enabled": true,
      "auto_extract": true,
      "rd_token": "YOUR_REAL_DEBRID_TOKEN"
    }
    ```

---

### 1.6 Manual Extraction Trigger
**`POST /api/extract/{group_key}`**

Triggers **7-Zip** or **WinRAR / UnRAR** unpacking for a completed multi-part archive group.

---

## 2. WebSocket Telemetry Stream

**Endpoint:** `ws://localhost:5000/ws`

The server broadcasts live telemetry packets every **300ms** to all connected clients.

### Broadcast Message Schema:
```json
{
  "tasks": [...],
  "adapters": [
    {
      "name": "Wi-Fi",
      "ip_address": "10.225.0.236",
      "friendly_type": "Wi-Fi",
      "is_enabled": true,
      "current_speed_bytes": 5242880.0,
      "ewma_speed_bytes": 5500000.0,
      "active_connections": 2,
      "max_concurrency_cap": 3,
      "allocated_slots": 2,
      "bandwidth_share_pct": 35.5
    }
  ],
  "handoff_events": [
    {
      "timestamp": 1793963400.12,
      "task_id": "a1b2c3d4",
      "filename": "Phantom_Blade_Zero.part05.rar",
      "from_adapter": "Wi-Fi (10.225.0.236)",
      "to_adapter": "USB Tethering (192.168.42.129)"
    }
  ],
  "metrics": {
    "total_speed_bytes_sec": 24500000.0,
    "total_downloaded_bytes": 12884901888,
    "total_size_bytes": 25769803776,
    "active_downloads": 4,
    "queued_downloads": 6,
    "completed_downloads": 5,
    "failed_downloads": 0
  },
  "extraction_jobs": {
    "Phantom_Blade_Zero_-_part": {
      "status": "EXTRACTING",
      "archive_path": "D:\\Downloads\\part01.rar",
      "output_dir": "D:\\Downloads\\Phantom_Blade_Zero"
    }
  }
}
```

---

## 3. Desktop App Tauri v2 IPC Commands & Telemetry

**Frontend Event Stream:** `listen('telemetry', handler)` receives `TelemetrySnapshot` payloads emitted every **300 ms** (`metrics.cf_challenge_url`, `metrics.disk_free_bytes`, `metrics.disk_required_bytes`, `metrics.extract_disk_free_bytes`, `settings`, `tasks`, `adapters`, `groups`, `extraction_jobs`, `handoff_events`).

### Registered `#[tauri::command]` Handlers (`desktop-app/crates/tauri-app/src/main.rs`)

| Category | Commands |
| :--- | :--- |
| **Queue & Ingestion** | `get_status`, `add_links`, `pause_task`, `resume_task`, `remove_task`, `pause_all`, `resume_all`, `retry_failed`, `reorder_task`, `sort_queue`, `clear_completed`, `clear_all` |
| **Combinational Net & Settings** | `toggle_adapter`, `handoff_task`, `update_settings` |
| **Filesystem, Extraction & SFV** | `open_folder`, `reveal_task_file`, `manual_extract`, `dismiss_extraction_job`, `verify_sfv` |
| **Cloudflare Challenge Bridge** | `open_cf_verify` (opens `cf_verify` webview window), `capture_cf_cookies` (extracts cookies, applies override & retries failed tasks) |

