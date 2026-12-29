<p align="center">
  <img src="icon-animated.svg" width="92" height="92" alt="COPC Converter logo">
</p>

<h1 align="center">COPC Converter</h1>

<p align="center">
  Batch convert LAS and LAZ point clouds into Cloud Optimized Point Clouds (<code>.copc.laz</code>)<br>
  with out-of-core processing, optional AOI clipping, and a clean local browser-app interface.
</p>

<p align="center">
  <a href="#get-started">Get started</a> ·
  <a href="#features">Features</a> ·
  <a href="#optional-local-offline-installer">Offline build</a> ·
  <a href="THIRD_PARTY_NOTICES.md">Third-party notices</a> ·
  <a href="LICENSE">License</a>
</p>

## Features

- **Out-of-core octree builder** — Small files (≤ 2M points) build in memory; larger files spill to spatial buckets on disk and compress in parallel processes sized automatically to available RAM and CPU cores.
- **Fast compression & lossless preservation** — Streams inputs with `laspy`/`lazrs`, compresses COPC chunks with `copclib`, upgrades LAS point formats 0–5 to 6/7, and patches back original Extra Bytes field definitions.
- **Clip to AOI while reading** — Drop points outside a polygon area of interest (Shapefile, GeoPackage, KML, KMZ, GeoJSON, DXF, and other GDAL vector formats) reprojected to each file's CRS.
- **Coordinate system handling** — Reads existing WKT / GeoTIFF keys and lets you override or assign an EPSG code via PDAL.
- **Safe outputs** — Source files are only read; every output is written as a new `.copc.laz` file.
- **Drag-and-drop desktop UI** — Opens locally on `127.0.0.1` in Microsoft Edge or Google Chrome app mode with per-file progress, queue management, and disk-space checks.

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
