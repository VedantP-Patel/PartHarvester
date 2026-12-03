# 📐 PartHarvester Technical Architecture Specification

## 1. Overview
PartHarvester ships in two editions sharing a unified core architecture (`web-edition/` in Python/FastAPI and `desktop-app/` in Rust/Tauri v2/Svelte 5):
1. Client-side cryptographic decryption for zero-knowledge encrypted pastebins.
2. Low-level socket interface binding (`CURLOPT_INTERFACE` / `wreq::ClientBuilder::local_address`) when `2+` enabled physical adapters are bonded, with automatic **System Default** routing for single-NIC, VPN, proxy, and IPv6 environments.
3. TLS JA3/JA4 fingerprint impersonation (`curl_cffi` in Web Edition; `wreq` BoringSSL profiles `Safari17_0`/`Chrome131`/`Chrome124` in Desktop App).
4. Crash-safe resumable HTTP Range chunking (`.part.meta` journals in Web Edition; SQLite WAL + OS sparse range recovery `FSCTL_QUERY_ALLOCATED_RANGES` / `lseek(SEEK_DATA)` in Desktop App) with per-user AppData persistence (`%APPDATA%\PartHarvester` / `~/.local/share/PartHarvester`).
5. Automated sequence validation and background unpacking via **7-Zip** or **WinRAR / UnRAR**.

```mermaid
flowchart TD
    subgraph Ingestion ["1. Ingestion & Cryptography"]
        RawInput["User Input (PrivateBin or Raw Links)"] --> Parser["LinkManager.ingest_input()"]
        Parser -->|PrivateBin URL| PBDec["AES-256-GCM Decryptor"]
        Parser -->|Direct / Plaintext| Extractor["Regex Link Extractor"]
        PBDec --> Queue["Normalized Task Queue"]
        Extractor --> Queue
    end

    subgraph NetworkLayer ["2. Combinational Net & AIMD Auto-Tuner"]
        NetMgr["NetworkManager (Win32 IP Helper / psutil)"] --> Enum["Enumerate Active Adapters"]
        Enum --> Adapters["Active Adapters (Wi-Fi, USB 5G, Ethernet) or System Default"]
        Adapters --> AIMD["AIMD Marginal-Gain Tuner (up to 24 sockets)"]
        AIMD --> Dispatcher["Dynamic Queue Dispatcher"]
    end

    subgraph ResolutionLayer ["3. Target Resolvers & DNS"]
        Queue --> Dispatcher
        Dispatcher -->|fuckingfast.co| FFRes["FuckingFastResolver (TLS Profile Rotation)"]
        Dispatcher -->|filekeeper.net| FKRes["FileKeeperResolver (0s/Timer op=download2)"]
        Dispatcher -->|datanodes.to| DNRes["DataNodesResolver (GET 302 / Turnstile Gate)"]
        Dispatcher -->|Generic / RD| GenRes["Generic & Real-Debrid Resolver"]
        DNS["CachedStripedDnsResolver (60s TTL, IPv4/Edge Rotation)"] --> Workers
    end

    subgraph DownloadCore ["4. Pull-Based Chunk Engine & DiskWriterActor"]
        FFRes & FKRes & DNRes & GenRes --> Workers["Keep-Alive Worker Pool (ChunkWorkQueue + Bisect)"]
        Workers -->|"TCP_NODELAY + 2MB SO_RCVBUF (HTTP 206)"| DiskActor["DiskWriterActor (ph-disk-writer: 16 MiB Coalescing)"]
        DiskActor --> Disk[".part Sparse Extents"]
        DiskActor -->|"O(1) Tail Add"| Journal["IntervalJournal -> ph-sqlite-writer (WAL)"]
        Disk --> Finalize["Flush & Rename to Final File"]
    end

    subgraph Telemetry ["5. Real-Time Telemetry & UI"]
        Workers --> TelStream["Telemetry Snapshot (300ms WebSocket / Tauri Event)"]
        TelStream --> UI["Svelte 5 Desktop App / FastAPI Web Dashboard"]
    end

    subgraph PostProcessing ["6. Serialized Archive Verification & Extraction"]
        Finalize --> SeqValidator["Multi-Part Sequence Validator"]
        SeqValidator -->|"All parts 1..N complete"| ExtractLock["Extraction Semaphore (1 concurrent)"]
        ExtractLock --> Unpacker["7-Zip (-mmt=on) or WinRAR / UnRAR"]
        Unpacker --> GameDir["Extracted Output Folder"]
    end
```

---

## 2. Cryptographic Specification: PrivateBin v2 Decryption

FitGirl pastes are served by an official PrivateBin instance:
`https://paste.fitgirl-repacks.site/?<paste_id>#<key>`

### 2.1 Decryption Steps
1. **Payload Request**: Fetch `https://paste.fitgirl-repacks.site/?<paste_id>` with header:
   ```http
   X-Requested-With: JSONHttpRequest
   ```
2. **Key Derivation**: The fragment `#<key>` is decoded using **Base58** into a 32-byte (256-bit) raw symmetric AES key:
   $$K_{\text{AES}} = \text{Base58Decode}(\text{fragment\_key})$$
3. **Parameter Extraction**: From the JSON response:
   - `adata`: Array containing `[iv_b64, salt_b64, iterations, keysize, tagsize, algorithm, mode, compression]`
   - `ct`: Base64 string containing raw ciphertext concatenated with the 128-bit authentication tag.
4. **Additional Authenticated Data (AAD)**:
   AAD integrity verification requires exact compact JSON encoding of the `adata` structure without spaces:
   $$\text{AAD} = \text{compact\_json}(\text{adata})$$
5. **Decryption**:
   $$\text{Plaintext}_{\text{compressed}} = \text{AES-GCM-256}_{K_{\text{AES}}}(\text{IV}, \text{Ciphertext}, \text{AAD}, \text{Tag})$$
6. **Decompression**:
   The decrypted byte stream is decompressed via standard `zlib.decompress()`, yielding the underlying JSON object containing the plaintext download links.

---

## 3. Combinational Net: Socket Interface Binding on Windows

### 3.1 The Single-Gateway Problem
By default, Windows uses Route Metric prioritization. Outgoing sockets bind to `0.0.0.0` and are dispatched through only one default gateway (usually Ethernet), leaving secondary interfaces (like USB 5G Tethering or Wi-Fi) completely unused.

### 3.2 PartHarvester's Solution
PartHarvester bypasses default gateway routing by explicitly binding client sockets to specific local IPv4 addresses assigned to each network adapter:
```python
session = requests.AsyncSession(
    impersonate="chrome",
    interface=adapter.ip_address  # Binds CURLOPT_INTERFACE
)
```
- Each download task is assigned to an enabled adapter in the pool.
- **Dynamic Load Balancing**: Slower connections (e.g. 5 MB/s Wi-Fi) download fewer parts; faster connections (e.g. 20 MB/s 5G USB) pull more parts from the queue.
- **Session Safety**: Each file part is resolved and downloaded on the *same* network interface, preventing CDN token IP-mismatch errors (`403 Forbidden`).

### 3.3 TurboBond: AIMD Scaling, ChunkWorkQueue & Active Work-Stealing

#### 1. EWMA Bandwidth Tracking & Ultra-Slow Filter
Each interface's throughput is continuously updated using an Exponentially Weighted Moving Average with factor $\alpha = 0.35$:
$$\text{EWMA}_{t} = \alpha \cdot \text{Speed}_{\text{instant}} + (1 - \alpha) \cdot \text{EWMA}_{t-1}$$
Secondary adapters measuring `< 10%` of the fastest adapter (when fastest `>= 2 MB/s`) are isolated cleanly to `1` slot so slow tethers never drag fast fiber/5G streams.

#### 2. AIMD Marginal-Gain Probing & Reset-Guard
Rather than trapping clean connections at low socket counts when a hoster shapes per-connection speed (e.g., ~`0.5 MB/s` per TCP stream), the Auto-Tuner:
- Starts healthy solo adapters at `8`–`12` sockets (`4`–`6` per adapter when bonded).
- Samples aggregate throughput every **4 seconds**: if speed improves by `>= 10%` with zero stream errors, **Additive Increase** steps budget up (`+2` sockets up to **24 sockets/adapter**) until marginal gain drops `< 4%` (line-rate knee saturation).
- On HTTP `429`/503, TCP resets, timeouts, or unexpected `HTTP 200` on range requests, **Reset-Guard** applies **Multiplicative Decrease** (halves AIMD bonus and increases penalty up to `10`), recovering gradually across clean completions.
- When `auto_tune` is disabled, `apply_auto_tune()` allocates adapter caps proportionally from the user's manual `max_concurrency * segments_per_file` budget instead of overriding them.

#### 3. Pull-Based `ChunkWorkQueue` & Continuous Active Work-Stealing
- Large files (`>= 64 MiB`) are split into `24 MiB` slice work items queued in `pending_chunks` and processed by persistent HTTP/1.1 Keep-Alive workers with `CachedStripedDnsResolver` (`60s` cache + round-robin CDN edge-IP striping), `TCP_NODELAY`, and `2 MB` `SO_RCVBUF`.
- Tail segments and dynamic AIMD socket expansions pull queued slices first, then bisect the remaining bytes of the largest **active** worker (`try_bisect_straggler` gates strictly on `active_count()`, never stopping prematurely after earlier slices finish).
- **JIT Token Cache Invalidation & Pre-Resolving**: Background pre-resolving prepares upcoming URLs while failed/expired signed CDN transfers automatically evict cached URLs before retry.

---

## 4. Storage Pipeline, Journals & Lifecycle

Downloads transition through the following state machine:

```mermaid
stateDiagram-v2
    [*] --> QUEUED
    QUEUED --> RESOLVING: Worker Allocated
    RESOLVING --> DOWNLOADING: Direct Link Obtained
    RESOLVING --> FAILED: Dead 404 / Turnstile CAPTCHA / CF Challenge
    DOWNLOADING --> PAUSED: User Paused
    PAUSED --> QUEUED: User Resumed
    DOWNLOADING --> QUEUED: Transient Error (JIT Token Refresh + Auto-Retry)
    DOWNLOADING --> FAILED: Retries Exceeded
    DOWNLOADING --> COMPLETED: Coalesced Flush + Journal 100%
    COMPLETED --> [*]
```

### 4.1 Zero-Stall `DiskWriterActor` & Multi-Segment Resume
1. **Preallocation**: Desktop creates `<filename>.part` with `FSCTL_SET_SPARSE` (Windows) or `set_len` (Linux/Unix) to prevent synchronous OS zero-fill stalls during parallel offset writes.
2. **Sequential Coalescing Writer (`ph-disk-writer`)**: Network workers push completed `2 MiB`–`4 MiB` buffers onto a bounded channel (`DiskWriterActor`), which sorts pending chunks by offset and merges adjacent buffers into up to **`16 MiB` contiguous writes** via `PositionalWriter::write_at`, drastically reducing NTFS sparse fragment counts and never stalling TCP socket reads.
3. **`O(1)` `IntervalJournal` & Background SQLite WAL (`ph-sqlite-writer`)**: Committed disk writes immediately update sorted disjoint `[start, end]` intervals (`O(1)` tail append fast-path) and enqueue coalesced updates onto a dedicated background SQLite persistence thread so Tokio network tasks never block on disk/WAL commits.
4. **Crash Recovery**: On restart, intervals reload from SQLite (`task_intervals`) or recover directly from OS allocated extents (`FSCTL_QUERY_ALLOCATED_RANGES` / `lseek(SEEK_DATA)`). Web Edition tracks sparse `.part.meta` range journals.

---

## 5. Multi-Part Archive Detection & Extraction

The `ArchiveExtractor` monitors completed tasks using regular expressions:
- `^(?P<prefix>.+?)[_\.-]part(?P<idx>\d+)\.(?P<ext>rar|exe)$`
- `^(?P<prefix>.+?)\.(?P<ext>7z|rar)\.(?P<idx>\d{3})$`
- `^(?P<prefix>.+?)\.r(?P<idx>\d{2})$`
- `^(?P<prefix>fg)[_\.-](?P<idx>\d+)\.(?P<ext>bin)$`

### Sequence Verification & Serialized Unpacking
For a detected sequence $\{1, \dots, N\}$ (or $\{0, \dots, N\}$):
$$\text{len}(\text{indices}) == (\max - \min + 1) \quad \land \quad \min(\text{indices}) \in \{0, 1\} \quad \land \quad \forall i \in \text{indices}: \text{task}[i].\text{status} == \text{COMPLETED}$$
When `auto_extract` is enabled, jobs acquire a serialization lock (`Semaphore::new(1)`) so multiple completed sets never thrash disk I/O concurrently, verify sufficient free disk space in the target directory, and invoke **7-Zip** or fall back automatically to **UnRAR / WinRAR**:
```cmd
# 7-Zip
7z.exe x -y -p- -mmt=on -bsp1 -o"<output_dir>\<prefix>" "<destination_dir>\<first_part>"
# UnRAR / WinRAR fallback
UnRAR.exe x -o+ -y -p- "<destination_dir>\<first_part>" "<output_dir>\<prefix>\"
```

