# ⚡ PartHarvester v2.2 — Native Desktop Edition

Native cross-platform (**Windows + Linux**) desktop application powered by **Rust (`tokio` + `wreq` + SQLite WAL)**, **Tauri v2**, and **Svelte 5**.

### Engine Highlights (`v2.2.0`)
- **`DiskWriterActor` + Coalesced Writes**: Dedicated background OS writer thread (`ph-disk-writer`) merges contiguous chunks up to `16 MiB` sequential writes on disk, paired with async SQLite WAL persistence (`ph-sqlite-writer`).
- **Pull-Based `ChunkWorkQueue` + AIMD Auto-Tune**: Reuses Keep-Alive TLS sockets across `24 MiB` chunks, dynamically scales sockets up to **24 per healthy adapter** to saturate throttled CDNs, and bisects slow active tails continuously.
- **Cached Striped DNS & Socket Tuning**: `CachedStripedDnsResolver` (`60s` TTL + round-robin CDN edge-IP rotation), `TCP_NODELAY`, `2 MB` `SO_RCVBUF`, `30s` Keep-Alive, and `250ms` Happy Eyeballs.
- **Resolvers & Unpacking**: Native `fuckingfast.co`, `filekeeper.net`, `datanodes.to` (`GET 302` + Turnstile gate detection), PrivateBin, MediaFire, PixelDrain, Real-Debrid, interactive `cf_verify` Cloudflare window, and serialized **7-Zip / WinRAR** unpacking with dismissible banners.

---

## 👤 For Normal Users

If you don't want to install Rust, Node.js, or C++ build tools:
- Download the pre-built **Windows installer / portable `.exe`** or **Linux `.AppImage` / `.deb` / `.rpm`** from **[GitHub Releases](https://github.com/VedantP-Patel/PartHarvester/releases)**, OR
- Use the **Python Web Edition** (`../web-edition/run.bat` on Windows, `../web-edition/run.sh` on Linux/macOS).

Settings and queue state are stored automatically in your OS AppData directory (`%APPDATA%\PartHarvester` on Windows, `~/.local/share/PartHarvester` on Linux), with automatic portable fallback if a writable `partharvester.db` already exists next to the working directory. Archives unpack automatically via **7-Zip** or **WinRAR / UnRAR**.

---

## 🛠️ For Developers

### Prerequisites

**Windows:**
- [Node.js LTS](https://nodejs.org/) (`node` + `npm`)
- [Rust](https://rustup.rs/) (`cargo`)
- [CMake](https://cmake.org/), [LLVM/Clang](https://releases.llvm.org/), and [NASM](https://www.nasm.us/) (required by BoringSSL/`btls-sys` for TLS fingerprint emulation)
- Visual Studio C++ Build Tools (MSVC) or MSYS2 UCRT64 (`gcc`/`g++`)
- Winget helper:
  ```powershell
  winget install OpenJS.NodeJS.LTS Rustlang.Rustup Kitware.CMake LLVM.LLVM NASM.NASM
  ```

**Linux (Ubuntu / Debian):**
```bash
sudo apt update && sudo apt install -y \
  build-essential cmake clang nasm pkg-config \
  libwebkit2gtk-4.1-dev libappindicator3-dev librsvg2-dev patchelf nodejs npm
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh
```

### 1-Click Build & Launch
- **Windows**: `desktop-app\run.bat`
- **Linux**: `./desktop-app/run.sh`

### Manual Commands
```bash
# Build UI
npm --prefix desktop-app/ui install
npm --prefix desktop-app/ui run build

# Run Rust engine unit & integration tests (28 tests)
cargo test --manifest-path desktop-app/Cargo.toml --offline --locked -p core-engine

# Build release desktop binary
cargo build --manifest-path desktop-app/Cargo.toml --offline --locked --release -p partharvester-tauri --features custom-protocol
```
