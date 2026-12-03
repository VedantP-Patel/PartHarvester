# ⚡ PartHarvester

> **High-Performance Multi-Part Repack Batch Downloader with Combinational Net Aggregator**

PartHarvester is an asynchronous, zero-lag download manager built specifically to eliminate the frustration of downloading multi-part game repacks (such as FitGirl releases). It handles encrypted pastebins, resolves Cloudflare-protected hosters, aggregates bandwidth across multiple internet connections simultaneously, and automatically unpacks completed archives.

---

## 🌟 Key Features

### 1. 🔑 1-Click PrivateBin Decryption (`paste.fitgirl-repacks.site`)
- Paste the full `paste.fitgirl-repacks.site/?id#key` URL directly into PartHarvester.
- The engine fetches the encrypted JSON payload and performs **hardware-accelerated AES-256-GCM** client-side decryption using the `#key` fragment in memory.
- All 10–80 multi-part links are imported and queued in under a second—no manual opening of tabs or copying lines required.

### 2. 🌐 Combinational Net, TurboBond & AIMD Engine
- Standard Windows networking routes 100% of outbound traffic through only one default adapter (e.g. Ethernet).
- PartHarvester discovers all physical and tethered network adapters on your PC (while preserving **System Default** routing automatically on single-NIC/VPN setups):
  - **Wi-Fi** (Home Broadband)
  - **USB Phone Tethering** (Mobile 4G/5G data)
  - **Ethernet / LAN**
- Binds individual download worker sockets directly to local interface IPs (`wreq::ClientBuilder::local_addresses` / `CURLOPT_INTERFACE`) when 2+ adapters are active, **summing your bandwidth together**:
  $$\text{Total Speed} = \text{Wi-Fi (50 Mbps)} + \text{USB 5G (100 Mbps)} = \mathbf{150\text{ Mbps}}$$
- **📈 AIMD Marginal-Gain Auto-Tune**: Probes socket concurrency per clean adapter every 4s (`+2` sockets up to **24 concurrent sockets** per adapter) whenever aggregate throughput increases `>= 10%`, freezing cleanly at your ISP/CDN saturation knee to saturate even per-connection-shaped CDNs (e.g. ~0.5 MB/s/stream) while dialing back multiplicatively via **Reset-Guard** on HTTP `429`/503/resets.
- **⚡ Pull-Based `ChunkWorkQueue` & Keep-Alive Worker Pool**: Splits large downloads into `24 MiB` adaptive chunks pulled over persistent HTTP/1.1 Keep-Alive sockets with **active-worker straggler bisection**, so fast adapters never sit idle waiting on slow ranges or stale slices.
- **💾 Coalesced `DiskWriterActor` + Striped DNS**: Dedicated background writer thread (`ph-disk-writer`) merges adjacent chunks into up to `16 MiB` sequential disk writes to curb NTFS sparse fragmentation, backed by `CachedStripedDnsResolver` (`60s` cache + round-robin CDN edge-IP rotation), `TCP_NODELAY`, `2 MB` `SO_RCVBUF`, and asynchronous SQLite WAL persistence.
- **⚡ Manual 1-Click Network Switch**: Any active download can be handed off to another connected network adapter via the inline dropdown in the downloads table.
- **🏎️ Pipelined Background Pre-Resolving & JIT Token Refresh**: Pre-resolves upcoming links ahead in the background and invalidates expired signed CDN URLs immediately on retry.

### 3. 🛡️ Native Resolvers & Anti-Bot Support
- **`fuckingfast.co`**: Extracts direct `https://dl.fuckingfast.co/dl/...` streams with TLS fingerprint impersonation (`wreq` / `curl_cffi`), avoiding accidental HTML stub downloads and catching dead `404` links.
- **`filekeeper.net`**: Native resolver supporting `0s` `op=download2` fast-path and automatic countdown timer fallback to capture signed `fetchio` CDN streams (`206 Partial Content`), plus Real-Debrid priority when configured.
- **`datanodes.to`**: Follows intermediate `GET 301/302 -> /download` transitions with TLS profile rotation, handles `op=download2` form tokens, and detects Cloudflare Turnstile / captcha gates cleanly (skipping futile auto-retries).
- **Interactive Cloudflare Verification (Desktop)**: Built-in `Verify in Browser` window (`cf_verify`) captures live `cf_clearance` session cookies and immediately retries blocked tasks.
- **Real-Debrid API**: Optional token integration to unrestrict `1fichier`, `Rapidgator`, `FileKeeper`, and `DataNodes` links into direct CDN streams.
- **PixelDrain & MediaFire**: Direct API streaming and download link extraction.

### 4. 🔄 Crash-Safe Multi-Segment Range Streaming & Journals
- Streams into `.part` files using `IntervalJournal` tracking (SQLite WAL + `FSCTL_QUERY_ALLOCATED_RANGES` / `lseek(SEEK_DATA)` recovery in Desktop App; `.part.meta` journals in Web Edition).
- Never restarts a multi-gigabyte file from `0%` after pauses, adapter switches, or transient drops.

### 5. 📦 Automated Multi-Part Archive Extraction & SFV Checksums
- Detects split sequences (`part01.rar` ... `part76.rar`, `game.7z.001`, `.r00`, `fg-01.bin`).
- Verifies sequence completeness and automatically unpacks sequentially (serialized extraction queue prevents disk thrashing during active downloads) via **7-Zip (`7z -mmt=on`)** or automatic **WinRAR / UnRAR** fallback.
- Supports alternate cross-drive **Extraction Output Directory**, optional archive cleanup after extraction, low-disk-space pre-checks, dismissible unpacking banners with inline errors, and `.sfv` CRC32 verification.

### 6. 🖥️ Native Desktop (`v2.2.0`) & Web Dashboard
- **Desktop Edition (`desktop-app/`)**: Rust `core-engine` + Tauri v2 + Svelte 5 UI with 300ms event telemetry, native Windows taskbar progress bar, and tabbed Engine Settings persistence.
- **Web Edition (`web-edition/`)**: Zero-build Python FastAPI + WebSocket dashboard (`http://localhost:5000`).

---

## 🚀 Quick Start Guide

PartHarvester is available in **two full-featured editions** (both share identical core features: PrivateBin decryption, multi-adapter Combinational Net, smart auto-tuning, resumable range streaming, `.sfv` verification, file deletion from disk, and automated **7-Zip / WinRAR** extraction):

| Edition | Best For | Platforms | Launch |
| :--- | :--- | :--- | :--- |
| **Native Desktop (`desktop-app/`)** | Fastest lock-free Rust engine, SQLite WAL, native taskbar progress | Windows, Linux | Download from **[Releases](https://github.com/VedantP-Patel/PartHarvester/releases)** or run `desktop-app\run.bat` / `./desktop-app/run.sh` |
| **Web Edition (`web-edition/`)** | Zero-compile browser UI (`http://localhost:5000`), Python only | Windows, Linux, macOS | Run `web-edition\run.bat` / `./web-edition/run.sh` |

### 👤 For Normal Users (Zero Build Tools)
1. **Native Desktop App (Recommended)**: Download the latest pre-built Windows installer / portable `.exe` or Linux `.AppImage` / `.deb` from **[GitHub Releases](https://github.com/VedantP-Patel/PartHarvester/releases)** and run it directly — no Python, Rust, or C++ tools needed.
2. **Web Edition (Lightweight)**:
   - Install **Python 3.10+** (and **7-Zip** or **WinRAR** for auto-extraction).
   - **Windows**: Double-click `web-edition\run.bat` (auto-creates `.venv` and installs packages cleanly).
   - **Linux / macOS**: Run `./web-edition/run.sh`
   - Your browser opens automatically to `http://localhost:5000` (or the next free port if `5000` is in use).

### 🛠️ For Developers (Building Desktop App from Source)
- **Windows prerequisites**:
  ```powershell
  winget install OpenJS.NodeJS.LTS Rustlang.Rustup Kitware.CMake LLVM.LLVM NASM.NASM
  ```
  Then double-click `desktop-app\run.bat` (auto-builds `ui` + `partharvester-tauri.exe`).
- **Linux (Ubuntu/Debian) prerequisites**:
  ```bash
  sudo apt update && sudo apt install -y build-essential cmake clang nasm pkg-config \
    libwebkit2gtk-4.1-dev libappindicator3-dev librsvg2-dev patchelf nodejs npm
  curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh
  ```
  Then run `./desktop-app/run.sh`.

See [desktop-app/README.md](desktop-app/README.md) for detailed desktop architecture and developer commands.

---

## 📖 How to Download a FitGirl Repack

1. Go to any FitGirl Repack page (e.g. *Phantom Blade Zero*).
2. Under **Download Mirrors**, copy either:
   - The paste link: `https://paste.fitgirl-repacks.site/?99e460e2438a1459#36CYUjqDBywuhLVUUoEbSyT6RaWpC7bLkE2qDHTuKrpFV`
   - Or raw links for **`fuckingfast.co`**, **`filekeeper.net`**, or **`datanodes.to`** to your clipboard.
3. Open **PartHarvester Desktop** (or Web Edition at `http://localhost:5000`).
4. Paste the link(s) into **Add Download Links or PrivateBin Paste**.
5. Choose your destination folder (defaults to `Downloads\PartHarvester`).
6. Click **Ingest Links & Start Multi-Part Download**.
7. Watch AIMD Auto-Tune + Combinational Net scale concurrent streams cleanly across active adapters.
8. When all parts finish, PartHarvester automatically unpacks the archive with **7-Zip** or **WinRAR**.

---

## 🌐 Setting Up Combinational Net (Wi-Fi + Phone 5G USB Tethering)

To combine your Home Wi-Fi and Phone's 5G Mobile Data:
1. Connect your PC to your home Wi-Fi network.
2. Connect your Android or iPhone to your PC using a USB cable.
3. On your phone, go to **Settings > Hotspot & Tethering > USB Tethering** (turn it ON).
4. Windows will detect a new network adapter (Remote NDIS).
5. Open PartHarvester: both **Wi-Fi** and **USB Tethering** will appear in the **Combinational Net** card with green checkboxes.
6. PartHarvester will automatically split the downloads across both connections in parallel, summing your speeds together!

---

## ⚙️ Real-Debrid Configuration (Optional)

If you have a Real-Debrid account:
1. Copy your API token from [real-debrid.com/apitoken](https://real-debrid.com/apitoken).
2. In PartHarvester, click **⚙️ Settings** in the top-right corner.
3. Paste your token into the **Real-Debrid API Token** field and click **Save Settings**.
4. Now, any 1fichier, Rapidgator, or DataNodes links will be converted into direct, max-speed CDN streams with zero wait times.

---

## 🧪 Running the Test Suite

**Web Edition (Python — 49 tests):**
```powershell
cd web-edition
py -m pytest tests
```

**Desktop App (Rust Core Engine — 28 tests):**
```powershell
cargo test --manifest-path desktop-app/Cargo.toml --offline --locked -p core-engine
```

---

## 📂 Project Architecture

```
PartHarvester/
├── README.md                  # Quick start, feature overview & repo map
├── .github/workflows/         # CI tests & automated tagged GitHub Releases
├── docs/
│   ├── ARCHITECTURE.md        # Engine, storage & resolver specifications
│   ├── API.md                 # Web REST/WS API & Desktop Tauri IPC reference
│   ├── DESIGN.md              # UI/UX tokens & desktop console guidelines
│   └── PRODUCT.md             # Product requirements & verified capabilities
├── web-edition/               # Python + FastAPI Web Edition (Win/Linux/macOS)
│   ├── engine/                # Async chunk engine, AIMD auto-tuner & bonding
│   ├── resolvers/             # PrivateBin, FuckingFast, FileKeeper, DataNodes, RD
│   ├── extractor/             # Multi-part validator, 7-Zip & WinRAR runner
│   ├── server/                # FastAPI server & WebSocket telemetry
│   ├── web/                   # Browser dashboard UI
│   ├── tests/                 # Pytest suite (49 tests)
│   ├── main.py                # Entry point
│   ├── requirements.txt       # Python dependencies
│   ├── run.bat                # 1-click Windows launcher
│   └── run.sh                 # 1-click Linux/macOS launcher
└── desktop-app/               # Native Desktop Edition v2.2.0 (Rust + Tauri v2 + Svelte 5)
    ├── README.md              # Desktop setup & build guide
    ├── Cargo.toml             # Rust workspace (core-engine + tauri-app)
    ├── crates/
    │   ├── core-engine/       # DiskWriterActor, ChunkWorkQueue, AIMD, wreq TLS, SQLite WAL
    │   └── tauri-app/         # Tauri v2 shell, cf_verify window & taskbar progress
    ├── ui/                    # Svelte 5 + Vite frontend (App & SettingsModal)
    ├── run.bat                # 1-click Windows build & launcher
    └── run.sh                 # 1-click Linux build & launcher
```

---

## 📜 License
MIT License. Built for personal speed, convenience, and high-performance game repack management.

