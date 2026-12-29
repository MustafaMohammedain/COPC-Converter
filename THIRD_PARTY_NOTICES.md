# Third-party notices

This repository and its releases distribute **COPC Converter source files only**. No third-party
binaries, Python interpreters, or compiled GIS libraries are hosted or redistributed here.

## Embedded fonts (included unmodified)

`COPC_Converter (copclib).pyw` embeds base64-encoded copies of two typefaces, unmodified:

| Key | Typeface | Copyright | License |
| --- | --- | --- | --- |
| `outfit.woff` | Outfit 1.100 | 2021 The Outfit Project Authors ([Outfit-Fonts](https://github.com/Outfitio/Outfit-Fonts)) | SIL Open Font License 1.1 |
| `geistmono.woff2` | Geist Mono 1.701 | 2024 The Geist Project Authors ([geist-font](https://github.com/vercel/geist-font)) | SIL Open Font License 1.1 |

The full license text is included in [`OFL.txt`](OFL.txt).

## Runtime dependencies (not bundled)

On first run, if your PC does not already have a suitable Python environment, `COPC Converter.cmd`
and the app itself can download an isolated environment **directly from the official upstream
hosts** onto your machine (with SHA-256 verification against pinned checksums). None of these
packages are bundled in this repository or its GitHub Releases:

| Component | Upstream source | License |
| --- | --- | --- |
| [Python](https://www.python.org) (embeddable / conda-forge) | `python.org` / `conda-forge` | PSF License |
| [copclib](https://github.com/RockRobotic/copc-lib) (uses [laz-perf](https://github.com/hobuinc/laz-perf)) | `PyPI` | BSD-3-Clause (laz-perf: Apache-2.0) |
| [laspy](https://github.com/laspy/laspy) | `conda-forge` | BSD-2-Clause |
| [lazrs](https://github.com/laz-rs/laz-rs-python) | `conda-forge` | Apache-2.0 / MIT |
| [NumPy](https://numpy.org) | `conda-forge` | BSD-3-Clause |
| [PDAL](https://pdal.io) / `python-pdal` | `conda-forge` | BSD-3-Clause |
| [GDAL](https://gdal.org) | `conda-forge` | MIT (with notices of its linked libraries) |
| [micromamba](https://github.com/mamba-org/micromamba-releases) (used only during setup) | `conda-forge` | BSD-3-Clause |

Transitive `conda-forge` packages pulled in by GDAL/PDAL/Python (including copyleft libraries such
as `lzo`, `libarchive`, `librttopo`, `libspatialite`, `geos`, `libiconv`, `freexl`, and Microsoft
Visual C++ / Universal CRT runtime packages) remain under their respective licenses from upstream.

## Optional local offline installer (`Build Setup.cmd`)

`Build Setup.cmd` and `tools/build_setup.py` are provided so you can optionally compile a local
Windows offline installer (`Setup.exe`) on your own machine using Inno Setup 6 or 7. No pre-built
offline `Setup.exe` is distributed by this project.

If you build an offline installer and choose to **redistribute** it to third parties, **you are
solely responsible** for complying with the licenses of every bundled component, including:

- GPL/LGPL corresponding-source obligations for bundled copyleft packages (such as `lzo`,
  `libarchive`, `librttopo`, `libspatialite`, `geos`, `libiconv`, and `freexl`);
- Microsoft Visual C++ / Universal CRT runtime redistribution terms (`ucrt`, `vc14_runtime`,
  `vcomp14`, `vc`);
- Inno Setup licensing terms (free for non-commercial / open-source use; see
  [jrsoftware.org](https://jrsoftware.org/isinfo.php)).
