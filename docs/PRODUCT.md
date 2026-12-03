# Product

<!-- impeccable:product-schema 1 -->

## Platform

desktop (Windows + Linux) & web (Windows + Linux + macOS)

## Users

Primary user is a high-speed PC gamer and repack collector on Windows downloading large multi-part game archives (e.g., FitGirl Repacks, 10–80 parts of 1.95–2.0 GB each, total 40–150 GB) across single or bonded multiple network connections (e.g., home Wi-Fi combined with 5G USB phone tethering). They want maximum bandwidth utilization, zero tedious manual tab clicking or captcha loops, immediate visual clarity over active downloads, and automatic extraction upon completion.

## Product Purpose

PartHarvester automates and accelerates the entire multi-part repack download lifecycle across both the **Native Desktop App (`v2.2.0`, Rust + Tauri v2 + Svelte 5)** and the zero-build **Python Web Edition (`web-edition/`)**. It decrypts encrypted pastebins in under a second, bypasses Cloudflare-protected hosters and multi-step countdown gates via TLS fingerprint rotation and optional browser challenge verification, aggregates active local network adapters alongside AIMD marginal-gain multi-connection scaling (up to 24 sockets per healthy adapter), pulls chunks cleanly via a Keep-Alive `ChunkWorkQueue` into a coalescing `DiskWriterActor`, and sequentially unpacks finished split archives via 7-Zip or WinRAR / UnRAR.

## Positioning

Unlike conventional browser download managers or generic torrent clients:
1. **Zero-Knowledge 1-Click Ingestion:** Native client-side AES-256-GCM decryption of `paste.fitgirl-repacks.site/?id#key` in under a second with zero copy-pasting of individual URLs.
2. **True Hardware Combinational Net:** Outsmarting Windows single-gateway route metric limitation by binding worker sockets directly to distinct physical and tethered IPv4 adapters (`local_addresses` / `CURLOPT_INTERFACE`) when 2+ adapters are active, while defaulting safely to System Default on single-NIC/VPN setups.
3. **AIMD Auto-Tune & Pull-Based Chunk Engine:** Continuous marginal-gain socket probing (overcoming per-connection CDN throttling cleanly via Reset-Guard), cached round-robin edge-IP DNS striping, `DiskWriterActor` 16 MiB sequential extent coalescing, and non-blocking SQLite WAL persistence.
4. **Dual-Runtime Delivery:** Ship pre-built native Windows/Linux installers with zero runtime dependencies (`desktop-app/`) plus a standalone zero-build Python FastAPI + vanilla HTML/CSS/JS edition (`web-edition/`) runnable on Windows, Linux, and macOS.

## Operating Context

- **Environment:** Windows 10/11 and Linux (1080p to 1440p displays); Native Desktop App (`desktop-app/`) or local Web Edition (`web-edition/`, `http://127.0.0.1:5000+`).
- **Operating Scene:** Active while gaming or downloading in the background. The user wants a mission-control, high-density HUD visible at a glance without having to scroll down to check active part status, throughput, or remaining time.
- **Tools Involved:** Tauri v2 + Svelte 5 desktop runtime (or browser + Python 3.10+ `.venv` for Web Edition), **7-Zip** or **WinRAR / UnRAR**, and connected physical network adapters (Ethernet, Wi-Fi, USB 5G Tethering) or System Default/VPN routing.

## Capabilities and Constraints

- **Capabilities:**
  - Automated PrivateBin v2 payload retrieval, Base58 key decoding, compact JSON AAD verification, and zlib decompression.
  - FuckingFast (`fuckingfast.co`), FileKeeper (`filekeeper.net`), DataNodes (`datanodes.to` `GET 302` + Turnstile CAPTCHA fail-fast), PixelDrain, MediaFire, Real-Debrid API, and interactive desktop `cf_verify` Cloudflare cookie bridging.
  - Resumable multi-segment `IntervalJournal` + OS sparse range recovery (`FSCTL_QUERY_ALLOCATED_RANGES` / `lseek(SEEK_DATA)`) with coalesced `DiskWriterActor` sequential I/O and background SQLite WAL persistence.
  - Dynamic network adapter enumeration, EWMA speed tracking, AIMD marginal-gain probing (up to 24 sockets), pull-based `ChunkWorkQueue` workers, active straggler bisection, and manual 1-click adapter hand-off.
  - Automated regex multi-part sequence verification, serialized 7-Zip (`-mmt=on`) or WinRAR / UnRAR extraction with cross-drive output directory support, dismissible extraction cards, and `.sfv` verification.
- **Constraints:**
  - Desktop UI (`desktop-app/ui/`) keeps `SettingsModal` edits isolated from 300ms telemetry snapshots (`untrack` + `wasOpen`), and `web-edition` frontend assets remain zero-npm HTML5/CSS3/vanilla JS.
  - Mission-control single-screen vertical density fits a 1080p viewport cleanly without sacrificing clarity.
  - Persistent crash-safe checkpoints across pauses, retries, and JIT expired-URL re-resolution.

## Brand Commitments

- **Name:** PartHarvester
- **Identity:** High-tech, mission-control cyber-utility. Clean obsidian dark ground with electric neon accents (cyan, emerald, amber, rose). Crisp monospaced data readouts, compact geometric forms, and high-performance tactile feedback.
- **Voice:** Direct, precise, technical, transparent. No cartoonish gamification; clear telemetry and honest error diagnostics (e.g. flagging hoster 404s distinctly).

## Evidence on Hand

- Verified PrivateBin AES-256-GCM decryptor, FuckingFast, FileKeeper (`edge01.fetchio.cc`), and DataNodes (`GET 302` / Turnstile) resolvers (`desktop-app/crates/core-engine/src/resolvers.rs` & `web-edition/resolvers/`).
- Verified `DiskWriterActor` sequential coalescing + SHA-256 integrity, `AIMD` probing, `CachedStripedDnsResolver`, and `ChunkWorkQueue` active work-stealing.
- Complete **49/49 `web-edition` pytest suite** (`web-edition/tests/`) and **28/28 `desktop-app` Rust core-engine tests** (`desktop-app/crates/core-engine/`), shipped as **GitHub Release `v2.2.0`** (Windows `.exe`/`.msi` + Linux `.AppImage`/`.deb`/`.rpm`).

## Product Principles

1. **Every Byte Visible at a Glance:** The operator must never hunt through tabs or scroll past oversized banners to see their real-time speeds, active connections, or queue progress.
2. **Zero Ingestion Friction:** Pasting one URL must immediately queue all 10–80 parts with true filenames and sizes; no manual captcha clicking or link extraction.
3. **Bandwidth Maximization Without Host Bans:** Distribute load intelligently across separate physical network adapters and distinct public IPs, enforcing safe per-IP caps while aggregating total throughput.
4. **Never Restart a Download:** Every byte downloaded to a `.part` file is preserved; pausing, adapter switching, and error retries always resume via HTTP Range.
5. **Zero-Build Reliability:** Keep the local web interface entirely self-contained in standard HTML, CSS, and vanilla JS so it runs instantly on any Windows machine with zero build steps or external package managers.
