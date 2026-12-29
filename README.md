<p align="center">
  <img src="icon-animated.svg" width="92" height="92" alt="COPC Converter logo">
</p>

<h1 align="center">COPC Converter</h1>

<p align="center">
  Batch convert LAS and LAZ point clouds into Cloud Optimized Point Clouds (<code>.copc.laz</code>)<br>
  with out-of-core processing, optional AOI clipping, and a clean local browser-app interface.
</p>

<p align="center">
  <a href="#why-this-converter-is-different">Why it's different</a> ·
  <a href="#get-started">Get started</a> ·
  <a href="#features">Features</a> ·
  <a href="#optional-local-offline-installer">Offline build</a> ·
  <a href="THIRD_PARTY_NOTICES.md">Third-party notices</a> ·
  <a href="LICENSE">License</a>
</p>

## Why this converter is different

Most COPC converters are single-command wrappers around a library that expect the whole point cloud
to fit comfortably in RAM, leave you fighting Conda/GDAL installs, or drop extra attribute metadata
along the way. COPC Converter is engineered for real production batches:

- **Handles massive clouds without running out of RAM** — Small files (≤ 2M points) build in memory;
  larger clouds automatically switch to an out-of-core spatial bucket pipeline sized live to free
  RAM and CPU cores, gating each block before launch and retrying individually if `MemoryError`
  hits. Long out-of-core jobs can be **paused and resumed**.
- **Drive-aware & resilient I/O** — Queries Windows storage properties to distinguish SSDs, HDDs,
  and network shares and tunes read chunks/concurrency accordingly. It checks free disk space across
  drives up front (keeping a 10 GB safety margin), retries transient network/disk errors
  automatically, and keeps Windows awake while converting.
- **Multi-process compression with automatic verification** — Runs heavy octree building and
  compression across isolated worker processes (avoiding Python's GIL), uses `lazrs` for faster
  variable-size LAZ chunk compression with a first-chunk read-back check via `copclib` (falling back
  to `copclib` automatically if anything differs), and verifies every finished `.copc.laz`.
- **True Extra Bytes preservation (plus optional stripping)** — Streams raw LAS point records
  untouched, upgrades formats 0–5 to COPC-compliant 6/7, and patches original Extra Bytes field
  names and types back into the VLR after `copclib` writes. Optionally strips heavy fields such as
  confidence and normals (`confidence`, `normal*`, `nx`/`ny`/`nz`) to keep outputs lean.
- **Fast AOI clipping — including direct COPC-to-COPC clipping** — Clips to polygon AOIs (Shapefile,
  GeoPackage, KML, KMZ, GeoJSON, DXF, and other GDAL vector formats, auto-reprojected to each file's
  CRS) *while reading* so the octree is only built for kept points, skips files outside the AOI up
  front, and clips existing `.copc.laz` inputs directly at the COPC node level instead of rebuilding
  from scratch.
- **Zero-setup desktop workflow** — No Conda or CLI knowledge needed: drag and drop files, folders,
  or AOIs onto `COPC Converter.cmd` or the local browser-app window, get live step progress and ETAs
  calibrated to your PC, and let it auto-detect or download a private SHA-256-verified Python + GIS
  stack with no admin rights.

## Features

- **Batch queue with crash isolation** — Each file runs in its own worker process; add files while converting, monitor per-file progress, and cancel cleanly at any time.
- **Coordinate system handling** — Reads existing WKT and GeoTIFF keys and lets you override or assign an EPSG code offline via PDAL.
- **Safe, non-destructive outputs** — Source files are only read; every output is written as a new `.copc.laz` file (with separate naming for clipped outputs).
- **Local browser-app UI** — Opens on `127.0.0.1` in Microsoft Edge or Google Chrome app mode with dark/light themes, drag-and-drop, and persistent settings.

## Get started

**Windows 10 / 11 (64-bit):**

1. Download the latest source archive from **[Releases](https://github.com/MustafaMohammedain/COPC-Converter/releases/latest)** (or clone this repository) and extract it.
2. Double-click **`COPC Converter.cmd`**.
   - You can also drag and drop point clouds, folders, or an AOI file straight onto `COPC Converter.cmd`.
3. On first run, COPC Converter looks for an existing Python environment on your PC that already has `copclib`, `laspy`, `lazrs`, `numpy`, `PDAL`, and `GDAL`.
   - If none is found (or even if Python is not installed at all), it offers to download an isolated environment directly from `python.org`, `conda-forge`, and `PyPI` (every file verified against pinned SHA-256 checksums, no admin rights required).

**Running directly with Python 3.8+:**

```powershell
python "COPC_Converter (copclib).pyw"
```

## Optional: local offline installer

This repository and its GitHub Releases do **not** distribute pre-built offline installers or
third-party binaries.

If you need an offline installer for local/internal use, run **`Build Setup.cmd`** on 64-bit Windows
with Python 3.8+ and [Inno Setup 6 or 7](https://jrsoftware.org/isdl.php) installed. If you choose
to redistribute a compiled `Setup.exe` to third parties, you are solely responsible for complying
with the licenses of all bundled components — see [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md).

## License and warranty

COPC Converter is free software licensed under the **GNU General Public License v3.0 or later** —
see [LICENSE](LICENSE).

This program is distributed in the hope that it will be useful, **but without any warranty**;
without even the implied warranty of merchantability or fitness for a particular purpose. See
Sections 15–16 of [LICENSE](LICENSE) for full details. Third-party notices and embedded font
licenses are in [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md) and [OFL.txt](OFL.txt).
