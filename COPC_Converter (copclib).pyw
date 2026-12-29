"""Batch LAS/LAZ -> COPC converter using copclib (octree built here, compression by copclib).

Copyright (C) 2026 Mustafa Mohammedain
SPDX-License-Identifier: GPL-3.0-or-later — see LICENSE.

- Streams the input with laspy (parallel LAZ decode) and hands each octree node's raw LAS
  point records to copclib, so every dimension and extra byte goes through untouched.
- Small files (<= 2M points) are built in memory. Anything bigger is built out-of-core, so
  file size is limited only by disk space:
    1. parallel readers each take a slice of the file and spill points to spatial bucket files
    2. buckets still too dense for a block are re-split deeper on disk (repeat as needed)
    3. top octree levels are filled from a random sample
    4. blocks are built + compressed in parallel processes
- Sized to the machine at start (free RAM, cores, how many files run at once) and guarded live:
  a block only starts when RAM allows, and one that hits MemoryError is retried on its own.
- Disk space for temp buckets and output is checked up front; output is staged next to the
  destination when the temp drive is too small.
- copclib holds the GIL while compressing, so all heavy work runs in processes, not threads.
- Point formats 0-5 are upgraded to 6/7 (COPC only allows 6, 7, 8).
- Extra-bytes field definitions (names/types) are patched back in after copclib writes,
  because copclib's Python API can only declare anonymous 1-byte fields.
- Each file runs in its own worker process: parallel, crash-isolated, and Stop kills it.
- Clip to AOI: with an AOI file chosen (Shapefile, GeoPackage, KML, KMZ, GeoJSON, DXF, ...), points outside its
  polygons are dropped while the file is read, so the octree is built for the AOI alone. The AOI is reprojected
  to each file's coordinate system. GDAL's ogrinfo, ogr2ogr and gdaltransform do both; conda installs them with pdal.
- The window (v2) is a page served on 127.0.0.1 in a Microsoft Edge app window, styled like the
  other GeoTools (Outfit / Geist Mono): a queue with per-file progress, output,
  coordinate-system and disk-space panels. Files can be added while converting, dropped from
  Explorer, pasted, or dropped on this file's icon. Closing the window stops running files.
  Settings: %APPDATA%\\COPC Converter\\settings.json.
- Opens in any Python from 3.8. When that Python lacks copclib, laspy, lazrs, numpy, PDAL or GDAL, it looks through
  the others on the PC and, if none has them all, offers to download one (see "the Python it runs on" below).
  "COPC Converter.cmd" does the same on a PC with no Python at all.
- "Build Setup.cmd" makes the setup file, which holds this file and its own Python with all of the above. That
  copy is started by COPC Converter.exe with COPC_ENGINE=bundle and never looks for another Python.
"""

from __future__ import annotations

import errno
import json
import os
import shutil
import struct
import subprocess
import sys
import tempfile
import threading
import time
from collections import deque
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

# Two parallel conversions suit NVMe + multi-core. Huge files are handled out-of-core
# either way; each worker sizes itself from the RAM that is free when it starts.
MAX_WORKERS = 2

MAX_POINTS_PER_NODE = 50_000   # COPC sweet spot for streaming
MAX_OCTREE_DEPTH = 21           # nodes this deep keep all their points (only for piles of duplicates)
MAX_SPLIT_DEPTH = 20            # deepest level dense buckets are re-split to on disk
FORMAT_UPGRADE = {0: 6, 1: 6, 2: 7, 3: 7, 4: 6, 5: 7}

READ_CHUNK = 5_000_000          # points per streamed read (small-file path)
SMALL_FILE_POINTS = 2_000_000   # up to this, build in one process (no temp files)
RANGE_CHUNK = 500_000           # points per read inside each parallel reader / splitter
SLOW_CHUNK = 250_000            # the same on a network drive or hard disk, where the number of readers is tried out
READ_TASK = 8_000_000           # points a reader takes at a time, in file order (four times that on a fast drive)
LAZ_CHUNK = 50_000              # tasks start at a multiple of this, so no LAZ chunk is unpacked twice
LEAVE_OUT = r"confidence|normals?|normal[ _]?[xyz]|n[xyz]"  # the extra fields that the setting of that name drops
MAX_BUCKETS = 4096              # cap on bucket cells in the first pass
MAX_TEMP_FILES = 50_000         # and on their files, as every reader writes its own
TEMP_ZIP = 2.0                  # temp files are counted on to be this much smaller when compressed (measured: 2.8 to 3.2)
TEMP_KEEP = 10 * 1024**3        # room that temp files leave free on every drive
MIN_BLOCK_POINTS = 500_000      # smallest block worth a process
MAX_BLOCK_POINTS = 60_000_000
POOL_MAX = 25_000_000           # cap on the random sample that fills the top levels (out-of-core)
RAM_FRACTION = 0.6              # share of free RAM all running conversions together may plan to use
MAIN_RESERVE = 768 * 1024**2    # main process: reading results, writer, bookkeeping
BLOCK_BYTES_EXTRA = 80          # per point while building a block, on top of 2x the record
READER_BYTES_PER_POINT = 200    # per point of a RANGE_CHUNK inside a reader (decode + sort copies)
MAX_POOL_PROCS = 61             # Windows limit for ProcessPoolExecutor

CREATE_NO_WINDOW = 0x08000000 if os.name == "nt" else 0

if os.name == "nt" and os.path.isdir(os.path.join(sys.prefix, "Library", "bin")):
    os.add_dll_directory(os.path.join(sys.prefix, "Library", "bin"))  # conda's DLLs, also when conda isn't activated


# ============================================================== worker side
def emit(msg: str) -> None:
    print(msg, flush=True)


def report(step: str, **what) -> None:
    """Progress for the window, twice a second: step is plan, read, sort, build or finish."""
    emit("PROG " + json.dumps({"step": step, **what}))


def drive_kind(path: str) -> str:
    """'network', 'hdd', 'ssd' or '?' for the drive that holds `path` (from Raster Optimizer: Windows' own answer
    to whether the drive has to seek; no admin rights needed)."""
    if is_network(path):
        return "network"
    if os.name != "nt":
        return "?"
    try:
        import ctypes
        from ctypes import wintypes
        k32 = ctypes.windll.kernel32
        k32.CreateFileW.restype = wintypes.HANDLE
        h = k32.CreateFileW("\\\\.\\" + os.path.splitdrive(os.path.abspath(path))[0], 0, 3, None, 3, 0, None)
        if h in (None, wintypes.HANDLE(-1).value):
            return "?"
        try:
            query = (ctypes.c_ulong * 3)(7, 0, 0)          # StorageDeviceSeekPenaltyProperty
            desc, got = (ctypes.c_ubyte * 12)(), wintypes.DWORD()
            if k32.DeviceIoControl(wintypes.HANDLE(h), 0x2D1400, ctypes.byref(query), ctypes.sizeof(query),
                                   ctypes.byref(desc), ctypes.sizeof(desc), ctypes.byref(got), None) and got.value >= 9:
                return "hdd" if desc[8] else "ssd"
        finally:
            k32.CloseHandle(wintypes.HANDLE(h))
    except Exception:
        pass
    return "?"


def available_ram() -> int:
    if os.environ.get("COPC_FREE_RAM_GB"):  # testing hook: pretend this much RAM is free
        return int(float(os.environ["COPC_FREE_RAM_GB"]) * 1024**3)
    try:
        import ctypes

        class MS(ctypes.Structure):
            _fields_ = [
                ("dwLength", ctypes.c_ulong), ("dwMemoryLoad", ctypes.c_ulong),
                ("ullTotalPhys", ctypes.c_ulonglong), ("ullAvailPhys", ctypes.c_ulonglong),
                ("ullTotalPageFile", ctypes.c_ulonglong), ("ullAvailPageFile", ctypes.c_ulonglong),
                ("ullTotalVirtual", ctypes.c_ulonglong), ("ullAvailVirtual", ctypes.c_ulonglong),
                ("ullAvailExtendedVirtual", ctypes.c_ulonglong),
            ]

        m = MS()
        m.dwLength = ctypes.sizeof(MS)
        ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(m))
        return int(m.ullAvailPhys)
    except Exception:
        return 4 * 1024**3


def wkt_via_pdal(src: str, override: str) -> str:
    """WKT for the file (or for the override) using PDAL's SRS handling, offline."""
    os.environ["PROJ_NETWORK"] = "OFF"
    try:
        import pdal
    except ImportError as exc:
        raise AoiError(f"This file's coordinate system needs PDAL, which this Python doesn't have ({exc}). "
                       "Open the help (F1) and choose another Python.") from None

    stage = {"type": "readers.las", "filename": src, "count": 1}
    if override:
        stage["override_srs"] = override
    p = pdal.Pipeline(json.dumps([stage]))
    p.execute()
    md = p.metadata
    if isinstance(md, str):
        md = json.loads(md)
    md = md.get("metadata", md)
    srs = md.get("readers.las", {}).get("srs", {}) or {}
    return srs.get("compoundwkt") or srs.get("wkt") or ""


def header_wkt(header) -> str:
    for v in list(header.vlrs) + list(getattr(header, "evlrs", None) or []):
        if getattr(v, "record_id", None) == 2112 and getattr(v, "user_id", "").startswith("LASF_Projection"):
            s = getattr(v, "string", None)
            if s:
                return s.rstrip("\x00")
    return ""


def has_geotiff_keys(header) -> bool:
    return any(getattr(v, "record_id", None) == 34735 for v in header.vlrs)


def raw_extra_bytes_vlr(header) -> bytes | None:
    for v in header.vlrs:
        if getattr(v, "record_id", None) == 4 and getattr(v, "user_id", "").startswith("LASF_Spec"):
            try:
                return bytes(v.record_data_bytes())
            except Exception:
                return None
    return None


def patch_extra_bytes_vlr(path: str, original: bytes, eb_size: int) -> None:
    """Swap copclib's anonymous EB VLR for the original field definitions, same total size.

    copclib writes `eb_size` one-byte fields (eb_size*192 bytes of record data). The original
    describes the same bytes with K<=eb_size fields (K*192 bytes). We write the original record
    and fill the remainder, if any, with a padding VLR, so no offset in the file moves.

    copclib also writes its extents VLR (copc/10000) with one 16-byte entry per anonymous byte;
    readers (incl. copclib's own) expect one entry per declared field, so it is shrunk to match.
    Its entries are all zero (stats off), so nothing is lost. The freed bytes go to the padding.
    """
    if not original or len(original) % 192:
        return
    k_fields = len(original) // 192
    if k_fields > eb_size:
        return
    with open(path, "r+b") as f:
        head = f.read(375)
        header_size = struct.unpack_from("<H", head, 94)[0]
        point_offset = struct.unpack_from("<I", head, 96)[0]
        vlr_count = struct.unpack_from("<I", head, 100)[0]
        vlrs = []  # (pos, user_id, record_id, length)
        pos = header_size
        for _ in range(vlr_count):
            f.seek(pos)
            vh = f.read(54)
            user_id = vh[2:18].rstrip(b"\x00")
            record_id, length = struct.unpack_from("<HH", vh, 18)
            vlrs.append((pos, user_id, record_id, length))
            pos += 54 + length
            if pos > point_offset:
                return
        eb_i = next((i for i, v in enumerate(vlrs) if v[1] == b"LASF_Spec" and v[2] == 4), None)
        if eb_i is None or vlrs[eb_i][3] != eb_size * 192:
            return
        ext_i = eb_i - 1 if eb_i > 0 and vlrs[eb_i - 1][1] == b"copc" and vlrs[eb_i - 1][2] == 10000 else None

        start = vlrs[ext_i][0] if ext_i is not None else vlrs[eb_i][0]
        end = vlrs[eb_i][0] + 54 + vlrs[eb_i][3]
        out = bytearray()
        if ext_i is not None:
            e_pos, _, _, e_len = vlrs[ext_i]
            new_len = e_len - 16 * (eb_size - k_fields)
            if new_len < 0:
                return
            f.seek(e_pos)
            e_head = bytearray(f.read(54))
            e_data = f.read(new_len)  # base dims first, then EB entries: keep the first k
            struct.pack_into("<H", e_head, 20, new_len)
            out += e_head + e_data
        f.seek(vlrs[eb_i][0])
        eb_head = bytearray(f.read(54))
        struct.pack_into("<H", eb_head, 20, len(original))
        out += eb_head + original
        slack = (end - start) - len(out)    # 0 when every field is one byte wide
        if slack and slack < 54:
            return
        if slack:
            pad = bytearray(54)
            pad[2:2 + len(b"copc_converter")] = b"copc_converter"
            struct.pack_into("<HH", pad, 18, 0, slack - 54)
            pad[22:29] = b"padding"
            out += pad + b"\x00" * (slack - 54)
        f.seek(start)
        f.write(out)
        if slack:
            f.seek(100)
            f.write(struct.pack("<I", vlr_count + 1))


class NodeCompressor:
    """Compresses nodes with lazrs, which is faster than copclib's compressor and writes the same kind of chunk. The
    first chunk is read back with copclib; if it isn't the same points, or lazrs can't do it, copclib does the work."""

    def __init__(self, fmt: int, eb: int):
        import numpy as np
        import copclib as copc

        self.np, self.copc, self.fmt, self.eb = np, copc, fmt, eb
        self.vlr, self.checked = None, False
        try:
            import lazrs
            self.lazrs = lazrs
            self.vlr = lazrs.LazVlr.new_for_compression(fmt, eb, use_variable_size_chunks=True)
        except Exception:
            pass

    def __call__(self, recs):
        """Records (or their bytes) -> the LAZ chunk, as an array of bytes."""
        np = self.np
        raw = np.frombuffer(recs, np.uint8) if isinstance(recs, bytes) else recs.view(np.uint8).reshape(-1)
        if self.vlr is not None:
            try:
                out = np.frombuffer(self.lazrs.compress_points(self.vlr, raw, False), np.uint8)
                out = out[8:int.from_bytes(out[:8].tobytes(), "little", signed=True)]  # without the chunk table
                if not self.checked:
                    n = len(raw) // self.record_length()
                    back = self.copc.DecompressBytes(self.copc.VectorChar(out.view(np.int8)), self.fmt, self.eb, n)
                    if not np.array_equal(np.asarray(back).view(np.uint8), raw):
                        raise ValueError("not the same points")
                    self.checked = True
                return out
            except Exception:
                self.vlr = None
        return np.asarray(self.copc.CompressBytes(self.copc.VectorChar(raw.view(np.int8)), self.fmt, self.eb))

    def record_length(self) -> int:
        return {6: 30, 7: 36, 8: 38}[self.fmt] + self.eb


class DirectSink:
    """Adds nodes straight to the copclib writer (copclib compresses them)."""

    def __init__(self, writer):
        import numpy as np
        import copclib as copc

        self.np, self.copc, self.writer = np, copc, writer
        self.written = 0

    def add(self, key: tuple[int, int, int, int], recs) -> None:
        n = len(recs)
        if n:
            self.writer.AddNode(self.copc.VoxelKey(*key),
                                self.copc.VectorChar(recs.view(self.np.int8).reshape(-1)))
            self.written += n


# A network drive has bad moments: Windows runs out of buffers for it (error 1450, which Python reports as EINVAL), or
# the connection drops for a while. Hours of work shouldn't end there, so everything is tried again for some minutes.
IO_PIECE = 8 << 20
IO_WAITS = (0.2, 0.5, 1, 2, 5, 10, 20, 30, 30, 30, 60, 60)
IO_FATAL = {errno.ENOENT, errno.ENOSPC, errno.EACCES, errno.EISDIR, errno.ENOTDIR, errno.EROFS, errno.ENAMETOOLONG}
IO_WIN = {53, 54, 59, 64, 67, 121, 1130, 1231, 1450, 1453}      # these can come with any errno


def passing(exc: OSError) -> bool:
    """Whether an error may go away by itself."""
    return getattr(exc, "winerror", None) in IO_WIN or exc.errno not in IO_FATAL


def patient(work, before=None):
    """work(), again after a pause as long as it fails with an error that may pass."""
    for pause in (*IO_WAITS, None):
        try:
            return work()
        except OSError as exc:
            if pause is None or not passing(exc):
                raise
        if before:
            before()
        time.sleep(pause)


class PatientFile:
    """A temp file written piece by piece. After a failure it is opened again and goes on where it was."""

    def __init__(self, path: str, mode: str = "ab", before=None):
        self.path, self.fh = path, None
        if mode == "wb":
            patient(lambda: open(path, "wb").close(), before)
        self.size = None
        patient(self._open, before)

    def _open(self) -> None:
        self.close()
        fh = open(self.path, "ab", buffering=0)
        try:
            end = fh.seek(0, 2)
            if self.size is None:
                self.size = end
            elif end > self.size:
                fh.truncate(self.size)        # part of a piece that failed
            elif end < self.size:
                raise RuntimeError(f"{self.path} lost data that was written to it")
        except BaseException:
            fh.close()
            raise
        self.fh = fh

    def _piece(self, piece) -> None:
        if self.fh is None:
            self._open()
        try:
            done = 0
            while done < len(piece):
                done += self.fh.write(piece[done:])
        except OSError:
            self.close()
            raise
        self.size += len(piece)

    def write(self, data) -> None:
        import numpy as np
        view = memoryview(np.ascontiguousarray(data).view(np.uint8).reshape(-1))
        for at in range(0, len(view), IO_PIECE):
            patient(lambda: self._piece(view[at:at + IO_PIECE]))

    def tell(self) -> int:
        return self.size

    def close(self) -> None:
        fh, self.fh = self.fh, None
        if fh is not None:
            try:
                fh.close()
            except OSError:
                pass


class PatientReader:
    """The same for reading."""

    def __init__(self, path: str):
        self.path, self.fh = path, None

    def _piece(self, view, at: int) -> int:
        try:
            if self.fh is None:
                self.fh = open(self.path, "rb", buffering=0)
            self.fh.seek(at)
            return self.fh.readinto(view)
        except OSError:
            self.close()
            raise

    def fill(self, view, at: int) -> None:
        """Fill the buffer from byte `at` on."""
        done = 0
        while done < len(view):
            got = patient(lambda: self._piece(view[done:done + IO_PIECE], at + done))
            if not got:
                raise RuntimeError(f"{self.path} ends too early")
            done += got

    def array(self, dtype, at: int, count: int):
        import numpy as np
        out = np.empty(count, dtype=dtype)
        self.fill(memoryview(out.view(np.uint8).reshape(-1)), at * out.dtype.itemsize)
        return out

    def close(self) -> None:
        fh, self.fh = self.fh, None
        if fh is not None:
            fh.close()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()


def size_of(path: str) -> int:
    return patient(lambda: os.path.getsize(path))


class BlobSink:
    """Used inside a pool process: compresses nodes and appends them to a blob file."""

    def __init__(self, path: str, fmt: int, eb: int):
        self.compress = NodeCompressor(fmt, eb)
        self.f = PatientFile(path, "wb")
        self.index: list[tuple[tuple[int, int, int, int], int, int, int]] = []

    def add(self, key, recs) -> None:
        n = len(recs)
        if not n:
            return
        data = self.compress(recs)
        off = self.f.tell()
        self.f.write(data)
        self.index.append((key, off, int(data.nbytes), n))

    def close(self) -> None:
        self.f.close()


_SOURCES: dict = {}               # pool processes: the opened source, kept between tasks


def _ahead(pieces):
    """The same pieces, each read in a thread while the one before it is being worked on."""
    with ThreadPoolExecutor(max_workers=1) as pool:
        nxt = pool.submit(next, pieces, None)
        while True:
            piece = nxt.result()
            if piece is None:
                return
            nxt = pool.submit(next, pieces, None)
            yield piece


def bucket_range_task(src: str, start: int, count: int, cube, fine: int, rate: float, seed: int, bucket_dir: str, store: TempStore,
                      slot: int, task: int, clip=None, chunk: int = RANGE_CHUNK, ahead: bool = False):
    """Pool-process task: read points [start, start+count) and append them to depth-`fine` bucket files named
    'r<slot>_<key>.bin' (one task at a time has a slot); a random sample (probability `rate`) goes to
    'r<slot>_pool.bin'. With a clip, only the points inside it. Stops early, after a whole chunk, when the file
    'readers' allows fewer slots; the caller hands the rest out again."""
    import numpy as np

    os.environ["PROJ_NETWORK"] = "OFF"
    rng = np.random.default_rng(seed)
    source = _SOURCES.get(bucket_dir)
    if source is None:
        _SOURCES.clear()
        source = _SOURCES[bucket_dir] = ChunkSource(src, clip)
        source.probe()
    handles = BucketWriter(store, f"r{slot}_")
    counts: dict[int, int] = {}
    lo = np.full(3, np.iinfo(np.int64).max, dtype=np.int64)
    hi = np.full(3, np.iinfo(np.int64).min, dtype=np.int64)
    prog_path = os.path.join(bucket_dir, f"r{slot}.progress")
    allow_path = os.path.join(bucket_dir, "readers")
    read = kept = 0
    waited, began = 0.0, time.perf_counter()
    pieces = source._pieces(start, count, chunk)
    if ahead:
        pieces = _ahead(pieces)
    try:
        while True:
            t = time.perf_counter()
            piece = next(pieces, None)
            waited += time.perf_counter() - t
            if piece is None:
                break
            arr = source._keep(piece)
            read += len(piece)
            kept += len(arr)
            if len(arr):
                for a, c in enumerate("XYZ"):
                    lo[a] = min(lo[a], int(arr[c].min()))
                    hi[a] = max(hi[a], int(arr[c].max()))
                pick = rng.random(len(arr)) < rate
                if pick.any():
                    handles.add("pool", arr[pick])
                    arr = arr[~pick]
            if len(arr):
                _spill(arr, cube, fine, handles, counts)
            try:
                with open(prog_path, "w") as pf:
                    pf.write(f"{task} {read} {kept} {waited:.3f} {time.perf_counter() - began:.3f} {handles.secs:.3f}")
                with open(allow_path) as af:
                    if slot >= int(af.read() or slot + 1):
                        break
            except (OSError, ValueError):
                pass
        handles.flush()
    finally:
        pieces.close()
        handles.close()
    return handles.files, counts, lo, hi, handles.sizes, read, kept, waited, time.perf_counter() - began, handles.secs


class Readers:
    """How many readers at once. A fast drive gets them all. On a network drive or a hard disk the right number
    depends on the drive and the connection, so it is found by trying: twice as many each time, as long as that reads
    faster. The fewest that read (nearly) as fast as the best stay; too many make the drive jump about."""
    WORTH = 1.10                    # twice the readers have to be this much faster
    NEAR = 0.95                     # as good as the best

    def __init__(self, fast: bool, most: int, chunk: int):
        self.most, self.chunk = most, chunk
        self.settled = fast or most == 1
        self.allowed = most if self.settled else min(2, most)
        self.rates: dict[int, float] = {}
        self.misses = 0
        self.t0 = self.r0 = None    # when and where this try began
        self.warm = True            # not measuring yet: the new readers are starting

    def update(self, now: float, read: int, all_started: bool) -> bool:
        """Called with the points read so far. True when `allowed` has changed."""
        if self.settled:
            return False
        if self.t0 is None:
            self.t0, self.r0 = now, read
            return False
        dt, points = now - self.t0, read - self.r0
        if self.warm:
            if points and (all_started and points >= self.allowed * self.chunk and dt >= 2 or dt >= 40):
                self.warm, self.t0, self.r0 = False, now, read
            return False
        if not points or (points < 3 * self.allowed * self.chunk or dt < 4) and dt < 45:
            return False
        best = max(self.rates.values(), default=0)
        rate = self.rates[self.allowed] = points / dt
        self.misses = 0 if rate > best * self.WORTH else self.misses + 1
        was, top = self.allowed, max(self.rates)
        if top < self.most and self.misses < 2 and 1 not in self.rates:
            self.allowed = min(top * 2, self.most)
        else:
            best = max(self.rates.values())
            good = min(k for k, v in self.rates.items() if v >= best * self.NEAR)
            if 1 not in self.rates and (good <= 4 or best < 1.5 * self.rates[min(self.rates)]):
                # more of them hardly helped, and one alone never makes the drive jump
                self.allowed = 1
            else:
                self.allowed, self.settled = good, True
        self.warm, self.t0, self.r0 = True, now, read
        return self.allowed != was


def _spill(arr, cube, depth: int, handles, counts: dict) -> None:
    """Sort records by their depth-`depth` voxel and add each run to that voxel's bucket."""
    import numpy as np

    vx, vy, vz = cube.voxel(arr, depth)
    key = (vx << (2 * depth)) | (vy << depth) | vz
    del vx, vy, vz
    order = np.argsort(key, kind="stable")
    key = key[order]
    arr = arr[order]
    del order
    cuts = np.flatnonzero(np.diff(key)) + 1
    starts = [0] + cuts.tolist()
    ends = cuts.tolist() + [len(key)]
    for s, e in zip(starts, ends):
        k = int(key[s])
        handles.add(k, arr[s:e] if e - s > len(arr) // 2 else arr[s:e].copy())     # a view would keep all of arr
        counts[k] = counts.get(k, 0) + (e - s)


def split_leaf_task(files: list[str], leaf: tuple[int, int, int, int], steps: int, cube, dtype, store: TempStore, tag: str):
    """Pool-process task: re-bucket one too-dense bucket `steps` levels deeper, streaming."""
    depth = leaf[0] + steps
    handles = BucketWriter(store, f"{tag}_")
    counts: dict[int, int] = {}
    try:
        for p in files:
            for arr in frames(p, dtype):
                _spill(arr, cube, depth, handles, counts)
        handles.flush()
    finally:
        handles.close()
    return depth, counts, handles.files, handles.sizes


def check_result(path: str, points: int) -> None:
    """Read the index of a finished file back. The library that writes it doesn't tell when the drive refuses a write;
    what follows is then missing, and so is the index at the end."""
    import copclib as copc

    try:
        size, reader = size_of(path), copc.FileReader(path)
        nodes = reader.GetAllNodes()
        found = sum(n.point_count for n in nodes)
        whole = found == points and all(n.offset + n.byte_size <= size for n in nodes if n.point_count > 0)
        if whole:
            for n in nodes[::max(1, len(nodes) // 50)]:
                if n.point_count > 0:
                    whole = whole and len(reader.GetPointData(n)) == n.point_count * reader.copc_config.las_header.point_record_length
        reader.Close()
    except Exception as exc:
        raise RuntimeError(f"The output is damaged: the drive didn't take all of it ({exc}). Convert it again.") from exc
    if not whole:
        raise RuntimeError(f"The output is damaged: {found:,} of {points:,} points are there. Convert it again.")


def compress_task(raw: bytes, fmt: int, eb: int) -> bytes:
    """Pool-process task: LAZ-compress one node's raw point records."""
    return NodeCompressor(fmt, eb)(raw).tobytes()


def build_unit_task(files: list[str], unit: tuple[int, int, int, int], cube, dtype, fmt: int, eb: int,
                    blob_path: str, seed: int, points: int):
    """Pool-process task: load one block's bucket files, build its subtree, compress to a blob.
    Inputs are left in place; the main process deletes them once the blob is safely added,
    so a block that runs out of memory can be retried."""
    import numpy as np

    marker = os.environ.get("COPC_TEST_OOM_ONCE")  # testing hook: first block fails once
    if marker and not os.path.exists(marker):
        open(marker, "w").close()
        raise MemoryError("simulated")
    raw = np.empty(points, dtype=dtype)  # one allocation, filled frame by frame (no concat copy)
    pos = 0
    for p in files:
        for arr in frames(p, dtype):
            raw[pos:pos + len(arr)] = arr
            pos += len(arr)
    if pos != points:
        raise RuntimeError(f"temp files of a block have {pos:,} of {points:,} points")
    sink = BlobSink(blob_path, fmt, eb)
    try:
        idx = np.arange(len(raw), dtype=np.int64 if len(raw) > 2**31 - 1 else np.int32)
        build_subtree(raw, idx, unit, cube, sink, np.random.default_rng(seed))
    finally:
        sink.close()
    return sink.index


class Cube:
    """Root cube. Voxel coords use u=(x-min)/(2*halfsize) in [0,1): floor(u*2**d) is exact
    across depths (power-of-two scaling), so buckets and subtrees always agree."""

    def __init__(self, mins, maxs, scales, offsets):
        import numpy as np

        mins = np.asarray(mins, dtype=np.float64)
        maxs = np.asarray(maxs, dtype=np.float64)
        self.center = (mins + maxs) / 2.0
        half = float(np.max(maxs - mins)) / 2.0 or 0.5
        self.half = half * 1.000001 + float(max(scales))  # max-edge points stay inside
        self.cmin = self.center - self.half
        self.width = 2.0 * self.half
        self.scales = np.asarray(scales, dtype=np.float64)
        self.offsets = np.asarray(offsets, dtype=np.float64)

    def u(self, recs, axis: int):
        name = "XYZ"[axis]
        return ((recs[name] * self.scales[axis] + self.offsets[axis]) - self.cmin[axis]) / self.width

    def voxel(self, recs, depth: int):
        import numpy as np

        n = 1 << depth
        out = []
        for a in range(3):
            v = np.floor(self.u(recs, a) * n).astype(np.int64)
            np.clip(v, 0, n - 1, out=v)
            out.append(v)
        return out


def morton_codes(raw, cube: Cube):
    """The path of every record down the octree: three bits a level, the deepest in the lowest bits. The voxel of
    any level is the start of it, because levels differ by powers of two (see Cube)."""
    import numpy as np

    n = 1 << MAX_OCTREE_DEPTH
    code = np.zeros(len(raw), np.uint64)
    for a in range(3):
        v = np.floor(cube.u(raw, a) * n).astype(np.int64)
        np.clip(v, 0, n - 1, out=v)
        v = v.astype(np.uint64)
        for shift, mask in ((32, 0x1F00000000FFFF), (16, 0x1F0000FF0000FF), (8, 0x100F00F00F00F00F),
                            (4, 0x10C30C30C30C30C3), (2, 0x1249249249249249)):
            v |= v << np.uint64(shift)
            v &= np.uint64(mask)
        v <<= np.uint64(a)
        code |= v
    return code


def build_subtree(raw, idx, root: tuple[int, int, int, int], cube: Cube, sink, rng) -> None:
    """Fill the subtree rooted at `root` with the records raw[idx] (random-prefix sampling)."""
    import numpy as np

    idx = idx[rng.permutation(len(idx))]
    code = morton_codes(raw, cube)[idx]
    stack = [(root, idx, code)]
    del idx, code
    while stack:
        (d, ix, iy, iz), cur, code = stack.pop()
        if len(cur) <= MAX_POINTS_PER_NODE or d >= MAX_OCTREE_DEPTH:
            sink.add((d, ix, iy, iz), raw[np.sort(cur)])
            continue
        sink.add((d, ix, iy, iz), raw[np.sort(cur[:MAX_POINTS_PER_NODE])])
        rest, code = cur[MAX_POINTS_PER_NODE:], code[MAX_POINTS_PER_NODE:]
        octant = (code >> np.uint64(3 * (MAX_OCTREE_DEPTH - d - 1)) & np.uint64(7)).astype(np.uint8)
        order = np.argsort(octant, kind="stable")
        rest, code = rest[order], code[order]
        ends = np.cumsum(np.bincount(octant, minlength=8))
        del octant, order
        start = 0
        for o in range(8):
            end = int(ends[o])
            if end > start:
                stack.append((
                    (d + 1, (ix << 1) | (o & 1), (iy << 1) | ((o >> 1) & 1), (iz << 1) | ((o >> 2) & 1)),
                    rest[start:end], code[start:end],
                ))
            start = end


class ChunkSource:
    """Streams point records from a LAS/LAZ file, upgrading formats 0-5 to 6/7 on the fly.
    With a clip (a ClipArea), only the records inside it."""

    def __init__(self, src: str, clip=None):
        import laspy

        self.laspy = laspy
        self.src = src
        self.clip = clip
        self.header = self._open().header
        self.n = int(self.header.point_count)
        self.src_fmt = self.header.point_format.id
        self.upgrade = self.src_fmt not in (6, 7, 8)
        self.dtype = None               # of the output records
        self.full = None                # the same before fields are left out
        self.out_header = None
        self.drop: list[str] = []
        if os.environ.get("COPC_LEAVE_OUT") == "1":
            import re
            self.drop = [n for n in self.header.point_format.extra_dimension_names if re.fullmatch(LEAVE_OUT, n, re.I)]

    def _open(self, single_thread: bool = False):
        laspy = self.laspy
        backend = laspy.LazBackend.Lazrs if single_thread else laspy.LazBackend.LazrsParallel
        try:
            return laspy.open(self.src, laz_backend=backend)
        except Exception:
            return patient(lambda: laspy.open(self.src))

    def _pieces(self, start: int, count: int, size: int):
        """Points [start, start+count) as they are in the file. One thread is enough inside a pool process, but
        that LAZ reader gives up at an empty chunk, which a COPC file may have; the other one carries on there."""
        done, waits, single = 0, iter(IO_WAITS), True
        while True:
            with self._open(single_thread=single) as reader:
                try:
                    if start + done:
                        reader.seek(start + done)
                    while done < count:
                        chunk = reader.read_points(min(size, count - done))
                        if len(chunk) == 0:
                            return
                        done += len(chunk)
                        waits = iter(IO_WAITS)
                        yield chunk
                    return
                except Exception as exc:
                    pause = next(waits, None) if isinstance(exc, OSError) and passing(exc) else None
                    if pause is None and not single:
                        raise
            if pause is None:
                single = False
            else:
                time.sleep(pause)

    def _keep(self, chunk):
        """The records of a chunk that go into the output, converted."""
        import numpy as np

        if self.clip is not None:
            inside = self._inside(chunk)
            if not inside.any():
                return np.empty(0, dtype=self.dtype)
            if not inside.all():
                chunk = chunk[inside]
        return self._convert(chunk)

    def _inside(self, chunk):
        sx, sy = (float(v) for v in self.header.scales[:2])
        ox, oy = (float(v) for v in self.header.offsets[:2])
        return self.clip.mask(chunk.array["X"] * sx + ox, chunk.array["Y"] * sy + oy)

    def is_copc(self) -> bool:
        first = next(iter(self.header.vlrs), None)
        return bool(first) and str(first.user_id).strip("\0 ") == "copc" and first.record_id == 1

    def sample(self, runs: int = 200, size: int = 2000):
        """Short runs of points spread evenly over the file: about how much of it the clip keeps, and the coordinates of
        those it does. The share is on the high side, because it sizes the temp space and the memory; only a full
        read tells exactly."""
        import numpy as np

        seen = kept = 0
        runs = min(runs, max(1, self.n // 50_000))
        found = []
        for i in range(runs):
            at = self.n * i // runs            # LAZ chunks usually start at a multiple of 50,000 and are
            for chunk in self._pieces(at - at % 50_000, size, size):               # read from their start
                seen += len(chunk)
                a = chunk.array
                if self.clip is not None:
                    a = a[self._inside(chunk)]
                kept += len(a)
                found.append(np.stack([a[c] * float(self.header.scales[i]) + float(self.header.offsets[i]) for i, c in enumerate("XYZ")], axis=1))
        share = kept / max(seen, 1)
        if self.clip is not None:
            share = min(1.0, share + 3 * (share * (1 - share) / runs) ** 0.5 + 0.02)
        return share, np.concatenate(found)

    def _convert(self, chunk):
        import copy
        import numpy as np

        laspy = self.laspy
        if not self.upgrade:
            return self._without(np.ascontiguousarray(chunk.array))
        if self.full is not None and self.src_fmt <= 3:
            return self._without(self._upgrade(chunk.array))
        las = laspy.LasData(header=copy.deepcopy(self.header), points=chunk)
        out = laspy.convert(las, point_format_id=FORMAT_UPGRADE[self.src_fmt], file_version="1.4")
        if "scan_angle_rank" in chunk.point_format.dimension_names:
            rank = np.asarray(chunk["scan_angle_rank"], dtype=np.float64)
            out.points["scan_angle"] = np.clip(np.round(rank / 0.006), -30000, 30000).astype(np.int16)
        if self.out_header is None:
            self.out_header = out.header
        arr = np.ascontiguousarray(out.points.array)
        self.full = arr.dtype
        return self._without(arr)

    def _upgrade(self, a):
        """Records of point format 0 to 3 as 6 or 7, field by field. The same result as laspy.convert, but faster."""
        import numpy as np

        out = np.zeros(len(a), self.full)
        for name in a.dtype.names:
            if name != "bit_fields" and name in out.dtype.names:
                out[name] = a[name]
        bits, cls = a["bit_fields"], a["raw_classification"]
        out["bit_fields"] = (bits & 7) | ((bits >> 3 & 7) << 4)                          # return, number of returns
        out["classification"] = cls & 31
        out["classification_flags"] = (cls >> 5) | ((bits >> 6) << 6)                    # flags, scan direction, edge
        angle = np.round(a["scan_angle_rank"].astype(np.float64) / 0.006)
        out["scan_angle"] = np.clip(angle, -30000, 30000).astype(np.int16)
        return out

    def _without(self, arr):
        """The records without the fields that are left out."""
        import numpy as np

        if not self.drop:
            return arr
        keep = [n for n in arr.dtype.names if n not in self.drop]
        out = np.empty(len(arr), np.dtype([(n, arr.dtype[n]) for n in keep]))
        for n in keep:
            out[n] = arr[n]
        return out

    def chunks(self):
        """The whole file, as (how many were read, those to keep)."""
        with self._open() as reader:
            for chunk in reader.chunk_iterator(READ_CHUNK):
                arr = self._keep(chunk)
                if self.dtype is None:
                    self.dtype = arr.dtype
                yield len(chunk), arr

    def probe(self):
        """Point format id, extra-byte size and record dtype of the converted output."""
        first = next(self._pieces(0, 1, 1))      # one thread: every pool process does this
        arr = self._convert(first)
        self.dtype = arr.dtype
        pf = (self.out_header or self.header).point_format
        full = self.full if self.upgrade else first.array.dtype
        return pf.id, pf.num_extra_bytes - sum(full[n].itemsize for n in self.drop), arr.dtype

    def extra_bytes_vlr(self) -> bytes | None:
        """The definitions of the extra fields that stay (192 bytes each)."""
        raw = raw_extra_bytes_vlr(self.header)
        if not raw or not self.drop:
            return raw
        fields = [raw[i:i + 192] for i in range(0, len(raw), 192)]
        return b"".join(f for f in fields if f[4:36].split(b"\x00")[0].decode("utf-8", "replace") not in self.drop) or None


def int_bounds_to_real(lo, hi, scales, offsets):
    import numpy as np

    return (np.asarray(lo, np.float64) * scales + offsets, np.asarray(hi, np.float64) * scales + offsets)


def keep_awake() -> None:
    """Ask Windows not to go to sleep while this process runs (as Raster Optimizer does). Ends with the process."""
    if os.name == "nt":
        try:
            import ctypes
            ctypes.windll.kernel32.SetThreadExecutionState(0x80000000 | 0x00000001)  # ES_CONTINUOUS | ES_SYSTEM_REQUIRED
        except Exception:
            pass


def run_worker(src: str, dst_tmp: str, override: str = "", aoi_file: str = "", home: str = "") -> int:
    os.environ["PROJ_NETWORK"] = "OFF"
    keep_awake()
    import numpy as np
    import copclib as copc

    t0 = time.perf_counter()
    rng = np.random.default_rng(42)
    source = ChunkSource(src)
    hdr = source.header
    n_total = source.n
    if n_total == 0:
        raise ValueError("file has no points")

    fmt, eb_size, dtype = source.probe()
    rec_len = dtype.itemsize
    scales = np.array([float(v) for v in hdr.scales])
    offsets = np.array([float(v) for v in hdr.offsets])

    # CRS
    if override:
        wkt = wkt_via_pdal(src, override)
        if not wkt:
            raise ValueError(f"Could not resolve CRS '{override}'")
    else:
        wkt = header_wkt(hdr)
        if not wkt and has_geotiff_keys(hdr):
            wkt = wkt_via_pdal(src, "")
    eb_original = source.extra_bytes_vlr() if eb_size else None

    aoi, sample, copc_clip = None, None, False
    n_keep = n_total                # points expected in the output; only an estimate when clipping
    if aoi_file:
        with open(aoi_file, "r", encoding="utf-8") as fh:
            aoi = json.load(fh)
        crs = flat_crs(wkt)
        source.clip = place_aoi(aoi, crs)
        if usable_box(hdr.mins, hdr.maxs):
            where, remark = compare_aoi(aoi, source.clip, crs, hdr.mins, hdr.maxs)
            if where == "misfit":
                raise AoiError(remark)
            if where == "out":
                emit("EMPTY " + remark)
                return 0
        copc_clip = source.is_copc() and not source.upgrade and not source.drop and not home
        if n_total > SMALL_FILE_POINTS and not home and not copc_clip:
            emit("STAGE estimating how much is inside the AOI")
            share, sample = source.sample()
            n_keep = max(1, int(n_total * share))

    stat = os.stat(src)
    asked = {"src": [n_total, stat.st_size, int(stat.st_mtime)], "crs": override, "rec": [fmt, eb_size, rec_len],
             "aoi": aoi and [aoi["polygons"], aoi["wkt"], aoi["epsg"]], "left": os.environ.get("COPC_LEAVE_OUT") or ""}
    plan = plan_resources(n_keep, rec_len)
    procs, limit, pool_n = plan["procs"], plan["limit"], plan["pool_n"]
    report("plan", total=n_total, keep=n_keep, rec=rec_len, procs=procs,
           disk=not (copc_clip or n_total <= SMALL_FILE_POINTS or procs == 1 and n_total <= limit))

    def make_writer(cube: Cube, lo_real, hi_real):
        eb_vlr = copc.EbVlr(eb_size) if eb_size else copc.EbVlr(0)
        cfg = copc.CopcConfigWriter(fmt, copc.Vector3(*scales.tolist()), copc.Vector3(*offsets.tolist()), wkt, eb_vlr)
        h = cfg.las_header
        h.min = copc.Vector3(*[float(v) for v in lo_real])
        h.max = copc.Vector3(*[float(v) for v in hi_real])
        try:
            h.global_encoding = (int(hdr.global_encoding.value) & 0x1) | 0x10
        except Exception:
            pass
        info = cfg.copc_info
        info.center_x, info.center_y, info.center_z = (float(v) for v in cube.center)
        info.halfsize = cube.half
        info.spacing = getattr(cube, "spacing", None) or cube.width / 128.0
        writer = copc.FileWriter(dst_tmp, cfg)
        if rec_len != h.point_record_length:
            writer.Close()
            raise ValueError(f"record length mismatch (laspy {rec_len} vs copclib {h.point_record_length})")
        return writer

    written = None
    if copc_clip:
        try:
            written = _clip_copc(source, dtype, scales, offsets, make_writer, fmt, eb_size, procs, dst_tmp)
        except (ValueError, RuntimeError, IndexError) as exc:       # an unusual file: the long way works for any
            emit(f"STAGE clipping it as it is didn't work ({exc}), so it is rebuilt")
            report("plan", total=n_total, keep=n_keep, rec=rec_len, procs=procs, disk=n_total > SMALL_FILE_POINTS)
    if written is not None:
        pass
    elif n_total <= SMALL_FILE_POINTS or procs == 1 and n_total <= limit:
        written = _build_in_memory(source, n_total, dtype, scales, offsets, make_writer, fmt, eb_size, procs, rng)
    else:
        if sample is None and not home:
            sample = source.sample()[1]
        try:
            written = _build_out_of_core(source, n_total, dtype, scales, offsets, make_writer, fmt, eb_size,
                                         procs, rng, limit, dst_tmp, pool_n, plan["block_budget"], n_keep, sample, asked, home)
        except LostWork:
            emit("FRESH")
            for p in run_files(home):
                remove = shutil.rmtree if os.path.isdir(p) else os.unlink
                try:
                    remove(p)
                except OSError:
                    pass
            return run_worker(src, dst_tmp, override, aoi_file)
        except Paused:
            emit("PAUSED")
            return 0

    if not written:
        if not aoi_file:
            raise ValueError("no points could be read")
        emit("EMPTY No points of this file are inside the AOI")
        return 0
    if eb_size and eb_original:
        patch_extra_bytes_vlr(dst_tmp, eb_original, eb_size)
    check_result(dst_tmp, written)
    emit(f"DONE {written} {time.perf_counter() - t0:.2f}")
    return 0


def look_at(src: str, override: str, aoi_file: str) -> int:
    """Print about how much of a file an AOI keeps."""
    os.environ["PROJ_NETWORK"] = "OFF"
    source = ChunkSource(src)
    if override:
        wkt = wkt_via_pdal(src, override)
    else:
        wkt = header_wkt(source.header)
        if not wkt and has_geotiff_keys(source.header):
            wkt = wkt_via_pdal(src, "")
    with open(aoi_file, "r", encoding="utf-8") as fh:
        source.clip = place_aoi(json.load(fh), flat_crs(wkt))
    print(source.sample()[0], flush=True)
    return 0


def block_bytes(points: int, rec_len: int) -> int:
    """RAM one block needs while it is being built (records + sort/index temporaries)."""
    return points * (2 * rec_len + BLOCK_BYTES_EXTRA)


def plan_resources(n_total: int, rec_len: int) -> dict:
    """Size the job to this machine *now*: cores, free RAM, and how many conversions share them.

    - procs:   worker processes (never more than cores-1, the Windows pool limit, or what RAM allows)
    - limit:   max points per block, so that `procs` blocks fit in the RAM budget together
    - pool_n:  random sample for the top levels, at most a quarter of the budget
    """
    concurrent = max(1, int(os.environ.get("COPC_CONCURRENT_JOBS", MAX_WORKERS)))
    cores = os.cpu_count() or 2
    budget = available_ram() * RAM_FRACTION / concurrent - MAIN_RESERVE
    budget = max(budget, 384 * 1024**2)  # always attempt; the live RAM gate protects the rest

    pool_cap = int(budget * 0.25 / (2 * rec_len + 48))
    block_budget = budget - min(pool_cap, POOL_MAX) * (2 * rec_len + 48)

    procs = max(1, min((cores - 1) // concurrent, MAX_POOL_PROCS))
    per_proc_floor = max(block_bytes(MIN_BLOCK_POINTS, rec_len), RANGE_CHUNK * READER_BYTES_PER_POINT)
    procs = max(1, min(procs, int(block_budget // per_proc_floor)))
    limit = int(block_budget / procs / (2 * rec_len + BLOCK_BYTES_EXTRA))
    limit = max(MIN_BLOCK_POINTS, min(limit, MAX_BLOCK_POINTS))
    if os.environ.get("COPC_RAM_POINTS"):  # testing hook: force a block size
        limit = int(os.environ["COPC_RAM_POINTS"])
    if os.environ.get("COPC_PROCS"):  # testing hook: force the process count
        procs = int(os.environ["COPC_PROCS"])

    # enough sample that the smallest upper region (> limit points) still gets ~2 full nodes
    pool_n = int(min(POOL_MAX, pool_cap, n_total, n_total * min(1.0, 2 * MAX_POINTS_PER_NODE / limit)))
    return {"procs": procs, "limit": limit, "pool_n": max(pool_n, 0),
            "block_budget": max(block_budget, block_bytes(limit, rec_len))}


def _build_in_memory(source, n_total, dtype, scales, offsets, make_writer, fmt, eb, procs, rng) -> int:
    import numpy as np

    raw = np.empty(n_total, dtype=dtype)
    pos, read, last = 0, 0, 0.0
    for got, arr in source.chunks():
        k = min(len(arr), n_total - pos)
        raw[pos:pos + k] = arr[:k]
        pos += k
        read += got
        if time.perf_counter() - last > 0.5:
            last = time.perf_counter()
            report("read", done=read, total=n_total, kept=pos, readers=1)
    raw = raw[:pos]
    n = pos
    if not n:
        return 0

    lo = [int(raw[c].min()) for c in "XYZ"]
    hi = [int(raw[c].max()) for c in "XYZ"]
    lo_r, hi_r = int_bounds_to_real(lo, hi, scales, offsets)
    cube = Cube(lo_r, hi_r, scales, offsets)
    writer = make_writer(cube, lo_r, hi_r)
    sink = DirectSink(writer)
    report("read", done=read, total=n_total, kept=n, readers=1)

    stop = threading.Event()

    def ticker():
        while True:
            report("build", done=sink.written, total=n)
            if stop.wait(0.5):
                return

    th = threading.Thread(target=ticker, daemon=True)
    th.start()
    try:
        idx = np.arange(n, dtype=np.int64 if n > 2**31 - 1 else np.int32)
        build_subtree(raw, idx, (0, 0, 0, 0), cube, sink, rng)
    finally:
        stop.set()
    report("finish")
    writer.Close()
    if sink.written != n:
        raise RuntimeError(f"wrote {sink.written} of {n} points")
    return n


class TempStore:
    """The temp folders of a run, best first. New data goes to the first one that has room left, so a small fast
    drive is filled before the rest goes to a slower one. Each is (folder, bytes to leave free on its drive)."""

    def __init__(self, folders: list, packed: bool):
        self.folders, self.packed = folders, packed
        self.at, self.checked, self.lost = 0, 0.0, set()

    def folder(self) -> str:
        now = time.monotonic()
        if now - self.checked > 1:
            self.checked = now
            for i, (path, keep) in enumerate(self.folders):
                try:
                    if i not in self.lost and shutil.disk_usage(path).free > keep:
                        self.at = i
                        break
                except OSError:
                    continue
            else:
                self.at = len(self.folders) - 1
        return self.folders[self.at][0]

    def is_full(self) -> bool:
        """The drive in use refused a write for lack of room. Whether there is another one."""
        self.lost.add(self.at)
        self.checked = 0.0
        return len(self.lost) < len(self.folders)


FRAME = struct.Struct("<IIB")           # bytes, records, 1 when compressed


def pack(arr, packed: bool) -> bytes:
    """Records as a frame. Column by column and as differences they compress about three times."""
    import zlib
    import numpy as np

    raw = np.ascontiguousarray(arr).view(np.uint8).reshape(len(arr), -1)
    if packed:
        cols = raw.T
        diff = np.empty(cols.shape, np.uint8)
        diff[:, 0] = cols[:, 0]
        np.subtract(cols[:, 1:], cols[:, :-1], out=diff[:, 1:])
        data = zlib.compress(diff.tobytes(), 1)
    else:
        data = raw.tobytes()
    return FRAME.pack(len(data), len(arr), 1 if packed else 0) + data


def frames(path: str, dtype):
    """The records of a temp file, frame by frame."""
    import zlib
    import numpy as np

    total = size_of(path)
    with PatientReader(path) as fh:
        at = 0
        while at < total:
            size, n, packed = FRAME.unpack(fh.array(np.uint8, at, FRAME.size).tobytes())
            data = fh.array(np.uint8, at + FRAME.size, size)
            at += FRAME.size + size
            if packed:
                cols = np.frombuffer(zlib.decompress(data), np.uint8).reshape(dtype.itemsize, n)
                raw = np.cumsum(cols, axis=1, dtype=np.uint8).T
                yield np.ascontiguousarray(raw).view(dtype).reshape(-1)
            else:
                yield data.view(dtype)


class BucketWriter:
    """Collects records per bucket and appends them to its file in frames. `sizes` has every file written to, `files`
    those of each bucket. Least-recently-used files are closed beyond MAX_OPEN, to stay under the limits of the drive."""

    MAX_OPEN = 512
    FRAME_POINTS = 65_536
    HELD_BYTES = 96 << 20

    def __init__(self, store: TempStore, prefix: str):
        from collections import OrderedDict

        self.store, self.prefix = store, prefix
        self.open: "OrderedDict[str, PatientFile]" = OrderedDict()
        self.held: dict = {}            # bucket -> [records, [arrays]]
        self.bytes = 0
        self.sizes: dict[str, int] = {}
        self.files: dict = {}
        self.secs = 0.0                 # spent on writing

    def add(self, key, arr) -> None:
        h = self.held.setdefault(key, [0, []])
        h[0] += len(arr)
        h[1].append(arr)
        self.bytes += arr.nbytes
        if h[0] >= self.FRAME_POINTS:
            self._flush(key)
        elif self.bytes > self.HELD_BYTES:      # the biggest ones go
            for k in sorted(self.held, key=lambda k: -self.held[k][0])[:max(1, len(self.held) // 4)]:
                self._flush(k)

    def _flush(self, key) -> None:
        import numpy as np
        n, parts = self.held.pop(key)
        arr = parts[0] if len(parts) == 1 else np.concatenate(parts)
        self.bytes -= arr.nbytes
        for at in range(0, n, 8 * self.FRAME_POINTS):
            data = np.frombuffer(pack(arr[at:at + 8 * self.FRAME_POINTS], self.store.packed), np.uint8)
            t = time.perf_counter()
            while True:
                path = os.path.join(self.store.folder(), f"{self.prefix}{key}.bin")
                fh = self._file(path)
                before = fh.tell()
                try:
                    fh.write(data)
                    break
                except OSError as exc:
                    if exc.errno != errno.ENOSPC or not self.store.is_full():
                        raise
                    fh.size = before            # what got there of it goes, and it is written elsewhere
                    fh._open()
            self.secs += time.perf_counter() - t
            self.sizes[path] = fh.tell()
            mine = self.files.setdefault(key, [])
            if path not in mine:
                mine.append(path)

    def _file(self, path: str) -> PatientFile:
        fh = self.open.get(path)
        if fh is not None:
            self.open.move_to_end(path)
            return fh
        if len(self.open) >= self.MAX_OPEN:
            self.open.popitem(last=False)[1].close()
        fh = self.open[path] = PatientFile(path, before=self.fewer)
        return fh

    def fewer(self) -> None:
        """Opening failed: too many open files may be the reason."""
        for _ in range(len(self.open) // 2):
            self.open.popitem(last=False)[1].close()

    def flush(self) -> None:
        for k in list(self.held):
            self._flush(k)

    def close(self) -> None:
        for fh in self.open.values():
            fh.close()
        self.open.clear()


def is_network(path: str) -> bool:
    """On a network share, given as \\\\server\\share or as a mapped drive letter."""
    p = os.path.abspath(path)
    if p.startswith("\\\\"):
        return p[2:4] not in ("?\\", ".\\") or p[4:8].upper() == "UNC\\"
    if os.name == "nt":
        import ctypes
        return ctypes.windll.kernel32.GetDriveTypeW(os.path.splitdrive(p)[0] + "\\") == 4  # DRIVE_REMOTE
    return False


def local_drives() -> list[str]:
    """The root of every built-in drive."""
    if os.environ.get("COPC_DRIVES") is not None:        # testing hook
        return [d for d in os.environ["COPC_DRIVES"].split(os.pathsep) if d]
    if os.name != "nt":
        return []
    import ctypes
    k32 = ctypes.windll.kernel32
    bits = k32.GetLogicalDrives()
    return [f"{chr(65 + i)}:\\" for i in range(26) if bits >> i & 1 and k32.GetDriveTypeW(f"{chr(65 + i)}:\\") == 3]


def plan_temp(need: int, dst_dir: str, src: str, out_bytes: int, reserved: int = 0, more: bool = True) -> dict:
    """Which folders get the temp files, best first: local drives with room, solid-state ones before hard disks, then a
    network folder. `need` is their size uncompressed; they are compressed unless a fast drive has plenty of room."""
    keep = int(os.environ.get("COPC_TEMP_KEEP") or TEMP_KEEP)
    drive = lambda p: os.path.splitdrive(os.path.abspath(p))[0].lower() or str(os.stat(p).st_dev)
    rooms, seen = [], set()
    for c in [tempfile.gettempdir(), dst_dir, os.path.dirname(os.path.abspath(src)), *(local_drives() if more else [])]:
        try:
            d, free = drive(c), shutil.disk_usage(c).free
        except OSError:
            continue
        if d in seen or not os.access(c, os.W_OK):
            continue
        seen.add(d)
        out = 0
        try:
            out = (out_bytes if drive(dst_dir) == d else 0) + (reserved if d == drive(tempfile.gettempdir()) else 0)
        except OSError:
            pass
        rooms.append({"path": c, "kind": drive_kind(c), "keep": keep + out, "room": max(0, free - keep - out), "free": free})
    rooms.sort(key=lambda r: ({"ssd": 0, "?": 0, "hdd": 1, "network": 2}[r["kind"]], -r["room"]))
    first = rooms[0] if rooms else None
    packed = not (first and first["kind"] in ("ssd", "?") and first["room"] > need * 1.2)
    if os.environ.get("COPC_TEMP_PACK"):                 # testing hook
        packed = os.environ["COPC_TEMP_PACK"] == "1"
    size = int(need / TEMP_ZIP) if packed else need
    left, use = size, []
    for r in rooms:
        if r["room"] < min(2 << 30, size):
            continue
        r["use"] = min(left, r["room"])
        left -= r["use"]
        use.append(r)
        if not left and sum(u["room"] for u in use) > size * 1.5:      # and some to spare, as it is an estimate
            break
    return {"size": size, "packed": packed, "folders": use, "short": left, "rooms": rooms}


LOCK_NAME = "in_use.lock"


def hold_lock(folder: str):
    """A file kept open as long as the folder is in use. Windows refuses to delete an open file, also from
    another PC on the network, so a folder whose lock can be deleted was left behind (see `abandoned`)."""
    fh = open(os.path.join(folder, LOCK_NAME), "w")
    if os.name != "nt":
        import fcntl
        fcntl.flock(fh, fcntl.LOCK_EX)
    return fh


def _first_pass_depth(cube, lo_real, hi_real, n_total: int, limit: int, sample, most: int) -> int:
    """Bucket depth for the first pass, by how the points are spread. `sample` has some of their coordinates: how much of
    the box is covered, and how many cells lie above each other. A steep site has a high box that is mostly air, which
    must not count. Cells should hold a third of a block, as some are denser; what is still too dense is re-split."""
    import math
    import numpy as np

    span = [max(float(h - l), 0.0) for l, h in zip(lo_real, hi_real)]
    u = np.clip((sample - cube.cmin) / cube.width, 0, 1 - 1e-12)
    best, covered = 1, 1.0
    for d in range(1, MAX_SPLIT_DEPTH + 1):
        n = 1 << d
        cell = cube.width / n
        flat = min(n, math.floor(span[0] / cell) + 1) * min(n, math.floor(span[1] / cell) + 1)
        v = np.floor(u * n).astype(np.int64)
        xy = len(np.unique(v[:, 0] * n + v[:, 1])) or 1
        xyz = len(np.unique((v[:, 0] * n + v[:, 1]) * n + v[:, 2])) or 1
        if flat * 8 <= len(sample) / 2000:              # as fine as this sample can tell
            covered = min(1.0, xy / flat * 1.1)
        cells = max(xyz, flat * covered * xyz / xy)
        if cells > most and d > 1:
            break
        best = d
        if n_total / cells <= limit / 3:
            break
    return best


class Paused(Exception):
    """The user paused: everything is noted, the temp files stay."""


STATE_NAME, JOURNAL_NAME, MANIFEST_NAME, PAUSE_NAME = "state.pkl", "journal.bin", "manifest.json", "pause"
STATE_V = 1


class Checkpoint:
    """What a run has finished, kept next to its temp files, so that it can go on after a pause or a crash. The state is
    replaced as a whole. Files it doesn't know, and what was added to known ones since, are from work that was cut off."""

    def __init__(self, home: str):
        self.home, self.state, self.trash, self.last = home, {}, [], 0.0

    def save(self, every: float = 0) -> None:
        import pickle
        if every and time.monotonic() - self.last < every:
            return
        path = os.path.join(self.home, STATE_NAME)
        data = pickle.dumps(self.state, protocol=4)

        def write():
            with open(path + ".new", "wb") as fh:
                fh.write(data)
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(path + ".new", path)
        for pause in (0.1, 0.3, 1, 3, None):            # a virus scanner may hold it for a moment
            try:
                patient(write)
                break
            except PermissionError:
                if pause is None:
                    raise
                time.sleep(pause)
        self.last = time.monotonic()
        for p in self.trash:                            # only now is nothing noted that needs them
            try:
                os.unlink(p)
            except OSError:
                pass
        self.trash = []

    @staticmethod
    def load(home: str, asked: dict) -> dict | None:
        """The state, with the temp files put back to what it knows. None when it can't be used."""
        import pickle
        try:
            with open(os.path.join(home, STATE_NAME), "rb") as fh:
                state = pickle.load(fh)
            if state["v"] != STATE_V or state["asked"] != asked:
                return None
            sizes, seen = state["sizes"], set()
            for folder, _ in state["folders"]:
                for name in os.listdir(folder):
                    p = os.path.join(folder, name)
                    if p in sizes:
                        have = os.path.getsize(p)
                        if have < sizes[p]:
                            return None
                        if have > sizes[p]:
                            os.truncate(p, sizes[p])
                        seen.add(p)
                    elif name not in (LOCK_NAME, STATE_NAME, MANIFEST_NAME) and not name.startswith(JOURNAL_NAME):
                        os.unlink(p)
            if state["phase"] != "build" and seen != set(sizes):
                return None
            return state
        except Exception:
            return None

    def note(self, entry) -> None:
        """Add to the journal of what is in the output."""
        import pickle
        data = pickle.dumps(entry, protocol=4)
        self.journal.write(memoryview(struct.pack("<I", len(data)) + data).cast("B"))

    def open_journal(self, name: str) -> None:
        self.journal = PatientFile(os.path.join(self.home, name), "wb")

    def entries(self, name: str) -> list:
        import pickle
        out = []
        try:
            with open(os.path.join(self.home, name), "rb") as fh:
                while True:
                    head = fh.read(4)
                    if len(head) < 4:
                        break
                    data = fh.read(struct.unpack("<I", head)[0])
                    out.append(pickle.loads(data))
        except Exception:                               # the last one was cut off
            pass
        return out


def _raw_nodes(src: str, nodes: list):
    """The compressed bytes of nodes of a COPC file, reading neighbours together, a piece ahead of what is asked for."""
    import numpy as np

    groups = []
    for n in sorted(nodes, key=lambda n: n[1]):
        last = groups[-1][-1] if groups else None
        if last and n[1] - (last[1] + last[2]) < 65_536 and n[1] + n[2] - groups[-1][0][1] < IO_PIECE:
            groups[-1].append(n)
        else:
            groups.append([n])

    def load(g):
        with PatientReader(src) as fh:
            return g, fh.array(np.uint8, g[0][1], max(n[1] + n[2] for n in g) - g[0][1])
    with ThreadPoolExecutor(max_workers=4) as pool:
        waiting: deque = deque()
        rest = iter(groups)
        while True:
            while len(waiting) < 8:
                g = next(rest, None)
                if g is None:
                    break
                waiting.append(pool.submit(load, g))
            if not waiting:
                return
            g, data = waiting.popleft().result()
            for n in g:
                yield n, data[n[1] - g[0][1]:n[1] - g[0][1] + n[2]]


def clip_nodes_task(items: list, clip, scales, offsets, dtype, fmt: int, eb: int):
    """Pool-process task: the points of these nodes that are inside. [(node, points, compressed or None)]"""
    import numpy as np
    import copclib as copc

    compress, out = NodeCompressor(fmt, eb), []
    for node, data in items:
        raw = np.asarray(copc.DecompressBytes(copc.VectorChar(data.view(np.int8)), fmt, eb, node[3]))
        arr = raw.view(np.uint8).view(dtype)
        arr = arr[clip.mask(arr["X"] * scales[0] + offsets[0], arr["Y"] * scales[1] + offsets[1])]
        box = ([int(arr[c].min()) for c in "XYZ"], [int(arr[c].max()) for c in "XYZ"]) if len(arr) else None
        out.append((node, len(arr), np.array(compress(arr)) if len(arr) else None, box))
    return out


def extent_task(items: list, fmt: int, eb: int, dtype):
    """Pool-process task: lowest and highest X, Y, Z of these nodes."""
    import numpy as np
    import copclib as copc

    arrs = [np.asarray(copc.DecompressBytes(copc.VectorChar(d.view(np.int8)), fmt, eb, n)).view(np.uint8).view(dtype) for n, d in items]
    return [min(int(a[c].min()) for a in arrs) for c in "XYZ"], [max(int(a[c].max()) for a in arrs) for c in "XYZ"]


def _clip_copc(source, dtype, scales, offsets, make_writer, fmt, eb, procs, dst_tmp) -> int:
    """Clip a COPC file without rebuilding it. Nodes outside the AOI aren't read, those inside go over as they are, and
    only those that its outline runs through are unpacked. The octree stays the same one."""
    import random
    import types
    import numpy as np
    from concurrent.futures import ProcessPoolExecutor, FIRST_COMPLETED, wait
    import copclib as copc

    clip, hdr = source.clip, source.header
    reader = copc.FileReader(source.src)
    info = reader.copc_config.copc_info
    center = np.array([info.center_x, info.center_y, info.center_z])
    half = float(info.halfsize)
    nodes = [((n.key.d, n.key.x, n.key.y, n.key.z), int(n.offset), int(n.byte_size), int(n.point_count))
             for n in reader.GetAllNodes() if n.point_count > 0]
    reader.Close()
    if sum(n[3] for n in nodes) != source.n:
        raise ValueError("its index doesn't match its header")

    whole, edge, known = [], [], {(0, 0, 0, 0): "part"}
    slack = float(max(scales[:2]))              # points may lie on the edge of their node

    def where(key):
        """How a node lies to the AOI. One that lies in or out as a whole says so for all below it."""
        got = known.get(key)
        if got is None:
            d, x, y, z = key
            got = where((d - 1, x >> 1, y >> 1, z >> 1))
            if got == "part":
                w = 2 * half / (1 << d)
                lo = (center[0] - half + x * w - slack, center[1] - half + y * w - slack)
                got = clip.relation(lo, (lo[0] + w + 2 * slack, lo[1] + w + 2 * slack))
            known[key] = got
        return got

    for n in nodes:
        w = where(n[0])
        if w != "out":
            (whole if w == "in" else edge).append(n)
    total = sum(n[3] for n in whole) + sum(n[3] for n in edge)
    emit(f"NODES {len(nodes)} {len(nodes) - len(whole) - len(edge)} {len(whole)} {len(edge)}")
    done, last = 0, 0.0

    def tell(n):
        nonlocal done, last
        done += n
        now = time.perf_counter()
        if now - last > 0.5:
            last = now
            report("build", done=done, total=total)
    report("build", done=0, total=total)

    found: list = [None, None]                  # the extent of the points, in whole steps of the scale

    def widen(box):
        found[0] = box[0] if found[0] is None else [min(p) for p in zip(found[0], box[0])]
        found[1] = box[1] if found[1] is None else [max(p) for p in zip(found[1], box[1])]

    def may_widen(key) -> bool:
        """Whether a node reaches outside the extent known so far. Few do, so few are unpacked for it."""
        if found[0] is None:
            return True
        w = 2 * half / (1 << key[0])
        lo = center - half + np.array(key[1:]) * w
        return bool(np.any(lo < np.array(found[0]) * scales + offsets) or np.any(lo + w > np.array(found[1]) * scales + offsets))

    # ---- the ones on the outline first: what is left of them decides which nodes there are
    kept: dict = {}                             # key -> (points, compressed)
    if edge:
        with ProcessPoolExecutor(max_workers=min(procs, max(1, len(edge) // 8))) as ex:
            pending, batch, held = set(), [], 0

            def take(futs):
                for f in futs:
                    for node, n, data, box in f.result():
                        if n:
                            kept[node[0]] = (n, data)
                            widen(box)
                        tell(node[3])
            for node, data in _raw_nodes(source.src, edge):
                batch.append((node, data.copy()))
                held += node[3]
                if held >= 400_000:
                    pending.add(ex.submit(clip_nodes_task, batch, clip, scales, offsets, dtype, fmt, eb))
                    batch, held = [], 0
                    while len(pending) >= procs * 2:
                        ready, pending = wait(pending, return_when=FIRST_COMPLETED)
                        take(ready)
            if batch:
                pending.add(ex.submit(clip_nodes_task, batch, clip, scales, offsets, dtype, fmt, eb))
            take(as_completed(pending))

    # ---- a COPC node can't be empty, and one is only found through those above it: where clipping emptied one that
    #      still has nodes below, some of their points move up
    have = {k: n for k, (n, _) in kept.items()}
    have.update((n[0], n[3]) for n in whole)
    if not have:
        return 0
    above = {(k[0] - s, k[1] >> s, k[2] >> s, k[3] >> s) for k in have for s in range(1, k[0] + 1)}
    gaps = sorted(k for k in above if k not in have)
    if gaps:
        compress, rng, by_key = NodeCompressor(fmt, eb), random.Random(42), {n[0]: n for n in whole}
        below: dict = {k: [] for k in gaps}
        for k in have:
            for s in range(1, k[0] + 1):
                up = (k[0] - s, k[1] >> s, k[2] >> s, k[3] >> s)
                if up in below:
                    below[up].append(k)
        for gap in gaps:
            donors = [k for k in below[gap] if k in have]
            if not donors:
                continue
            donor = max(donors, key=lambda k: (have[k], k[0]))
            if donor in kept:
                data = kept[donor][1]
            else:
                n = by_key.pop(donor)
                data = next(_raw_nodes(source.src, [n]))[1]
            arr = np.asarray(copc.DecompressBytes(copc.VectorChar(data.view(np.int8)), fmt, eb, have[donor])).view(np.uint8).view(dtype)
            up = np.zeros(len(arr), bool)
            up[rng.sample(range(len(arr)), max(1, len(arr) // 4))] = True
            for key, part in ((gap, arr[up]), (donor, arr[~up])):
                if len(part):
                    kept[key], have[key] = (len(part), np.array(compress(part))), len(part)
                    for s in range(1, key[0] + 1):
                        a = (key[0] - s, key[1] >> s, key[2] >> s, key[3] >> s)
                        if a in below and key not in below[a]:
                            below[a].append(key)
                else:
                    kept.pop(key, None)
                    have.pop(key, None)
        whole = [n for n in whole if n[0] in by_key]
        if any((k[0] - s, k[1] >> s, k[2] >> s, k[3] >> s) not in have for k in have for s in range(1, k[0] + 1)):
            raise ValueError("too few points are left in it")

    lo, hi = np.array(hdr.mins, float), np.array(hdr.maxs, float)
    lo[:2], hi[:2] = np.maximum(lo[:2], clip.lo), np.minimum(hi[:2], clip.hi)
    writer = make_writer(types.SimpleNamespace(center=center, half=half, width=2 * half, spacing=float(info.spacing)), lo, hi)
    written = 0
    for key in sorted(kept):
        n, data = kept[key]
        writer.AddNodeCompressed(copc.VoxelKey(*key), copc.VectorChar(data.view(np.int8)), n)
        written += n
    with ProcessPoolExecutor(max_workers=max(1, min(procs, len(whole) // 4))) as ex:
        looking: set = set()
        for node, data in _raw_nodes(source.src, whole):
            writer.AddNodeCompressed(copc.VoxelKey(*node[0]), copc.VectorChar(data.view(np.int8)), node[3])
            written += node[3]
            tell(node[3])
            if may_widen(node[0]):
                looking.add(ex.submit(extent_task, [(node[3], data.copy())], fmt, eb, dtype))
                if len(looking) >= procs * 2:
                    ready, looking = wait(looking, return_when=FIRST_COMPLETED)
                    for f in ready:
                        widen(f.result())
        for f in looking:
            widen(f.result())
    report("finish")
    writer.Close()
    lo, hi = int_bounds_to_real(np.array(found[0]), np.array(found[1]), scales, offsets)
    with open(dst_tmp, "r+b") as fh:
        fh.seek(179)                            # max x, min x, max y, ... in the LAS header
        fh.write(struct.pack("<6d", hi[0], lo[0], hi[1], lo[1], hi[2], lo[2]))
    return written


def _build_out_of_core(source, n_total, dtype, scales, offsets, make_writer, fmt, eb, procs, rng,
                       limit, dst_tmp, pool_n, block_budget, n_keep, sample, asked, home="") -> int:
    import math
    import numpy as np
    from concurrent.futures import ProcessPoolExecutor, FIRST_COMPLETED, wait
    import copclib as copc_mod

    rec_len = dtype.itemsize
    hdr = source.header
    state = Checkpoint.load(home, asked) if home else None
    if home and state is None:
        raise LostWork
    if state is None:
        h_lo = np.array([float(v) for v in hdr.mins])
        h_hi = np.array([float(v) for v in hdr.maxs])
        if not np.all(np.isfinite(h_lo)) or not np.all(np.isfinite(h_hi)) or np.any(h_hi < h_lo):
            h_lo = h_hi = None
        elif source.clip is not None:    # the octree covers the part of the file that the AOI can keep
            h_lo[:2] = np.maximum(h_lo[:2], source.clip.lo)
            h_hi[:2] = np.minimum(h_hi[:2], source.clip.hi)
        emit(f"STAGE plan: {procs} cores, blocks of <= {limit:,} pts, sample {pool_n:,} pts")
        out_est = int(os.path.getsize(source.src) * (1.3 if source.src.lower().endswith(".laz") else 0.6) * n_keep / n_total)
        plan = plan_temp(n_keep * rec_len, os.path.dirname(os.path.abspath(dst_tmp)), source.src, out_est,
                         int(os.environ.get("COPC_TEMP_RESERVED") or 0), os.environ.get("COPC_TEMP_MORE", "1") == "1")
        if plan["short"] or not plan["folders"]:
            raise OSError(f"Not enough free disk space: the temp files need about {plan['size'] / 1024**3:.1f} GB. Free now: "
                          + "; ".join(f"{r['path']}: {r['free'] / 1024**3:.0f} GB" for r in plan["rooms"]))
        folders = [(tempfile.mkdtemp(prefix="copc_buckets_", dir=r["path"]), r["keep"]) for r in plan["folders"]]
        state = {"v": STATE_V, "asked": asked, "phase": "read", "folders": folders, "packed": plan["packed"], "limit": limit,
                 "rate": min(1.0, pool_n / n_keep), "box": (h_lo, h_hi), "attempt": 0, "cube": None, "sizes": {}}
        going_on = False
    else:
        folders, limit, going_on = state["folders"], state["limit"], True
    store = TempStore(folders, state["packed"])
    bucket_dir, rate = folders[0][0], state["rate"]
    locks = [hold_lock(f) for f, _ in folders]
    ck = Checkpoint(bucket_dir)
    ck.state = state
    sizes = state["sizes"]                      # every temp file with what is known to be in it

    def manifest():
        with open(os.path.join(bucket_dir, MANIFEST_NAME), "w", encoding="utf-8") as fh:
            json.dump({"folders": [f for f, _ in folders], "outputs": [p for p in {state.get("out"), dst_tmp} if p]}, fh)

    manifest()
    for f, _ in folders:
        emit(f"BUCKETS {f}")
    if going_on:
        emit("RESUMED " + state["phase"])
        at = state.get("read") or 0
        n_keep = int(state["seen"] / at * n_total) if at and state["phase"] == "read" else state.get("seen") or n_keep
        report("plan", total=n_total, keep=max(1, n_keep), rec=rec_len, procs=procs, disk=True)

    pause_path = os.path.join(bucket_dir, PAUSE_NAME)

    def paused() -> bool:
        return os.path.exists(pause_path)

    def temp_bytes() -> int:
        return sum(sizes.values())

    def forget(paths) -> None:
        for p in paths:
            sizes.pop(p, None)
        ck.trash.extend(paths)

    kind = drive_kind(source.src)
    fast = kind not in ("network", "hdd")
    chunk = RANGE_CHUNK if fast else SLOW_CHUNK
    readers = Readers(fast, procs, chunk)
    said: dict[int, list] = {}      # task -> what its reader wrote last

    def reported(running: dict) -> list:
        """What the readers have written about the tasks they are on: [read, kept, waited, seconds, writing] each. A file that is
        being written at this moment is empty, on a network drive often: then what it said before still holds."""
        out = []
        for slot, task, *_ in running.values():
            now = said.get(task, [0, 0, 0.0, 0.0, 0.0])
            try:
                with open(os.path.join(bucket_dir, f"r{slot}.progress")) as pf:
                    words = pf.read().split()
                if len(words) == 6 and int(words[0]) == task:
                    now = said[task] = [int(words[1]), int(words[2]), *map(float, words[3:])]
            except (OSError, ValueError):
                pass
            out.append(now)
        return out

    def read_all(cube, fine) -> None:
        """Hand the file out to the readers in pieces, in file order, and report. Each reader has a slot, and so its
        own bucket files."""
        todo = deque(state["todo"])
        running: dict = {}                      # future -> (slot, task, start, count)
        total = [state["read"], state["seen"], 0.0, 0.0, 0.0]           # of the finished tasks, as in `reported`
        recent: deque = deque()                 # (time, waited, seconds), to say what holds the reading up now
        task, last, told, stopping = 0, 0.0, 0, False
        allow = os.path.join(bucket_dir, "readers")

        def set_allowed(n):
            def write():
                with open(allow, "w") as fh:
                    fh.write(str(n))
            patient(write)

        set_allowed(readers.allowed)
        while todo and not stopping or running:
            if not stopping and paused():
                stopping = True
                set_allowed(0)
            busy = {r[0] for r in running.values()}
            for slot in range(0 if stopping else readers.allowed):
                if slot not in busy and todo:
                    task += 1
                    at, count = todo.popleft()
                    fut = ex.submit(bucket_range_task, source.src, at, count, cube, fine, rate, int(rng.integers(0, 2**31)),
                                    bucket_dir, store, slot, task, source.clip, chunk, not fast)
                    running[fut] = (slot, task, at, count)
            done, _ = wait(running, timeout=0.5, return_when=FIRST_COMPLETED)
            for fut in done:
                slot, _, at, count = running.pop(fut)
                files, counts, t_lo, t_hi, t_sizes, *nums = fut.result()
                read = nums[0]
                for i, v in enumerate(nums):
                    total[i] += v
                if read < count and (read or stopping or slot >= readers.allowed):   # stopped early: someone else reads the rest
                    todo.appendleft((at + read, count - read))
                mask = (1 << fine) - 1
                for k, c in counts.items():
                    state["leaves"].setdefault((fine, (k >> (2 * fine)) & mask, (k >> fine) & mask, k & mask), [0, []])[0] += c
                for k, paths in files.items():
                    if k == "pool":
                        known = state["pool"]
                    else:
                        known = state["leaves"].setdefault((fine, (k >> (2 * fine)) & mask, (k >> fine) & mask, k & mask), [0, []])[1]
                    known.extend(p for p in paths if p not in known)
                sizes.update(t_sizes)
                state["lo"], state["hi"] = np.minimum(state["lo"], t_lo), np.maximum(state["hi"], t_hi)
                state["read"], state["seen"] = total[0], total[1]
            if done:
                state["todo"] = [(at, count) for _, _, at, count in running.values()] + list(todo)
                ck.save(20)
            now = time.perf_counter()
            if now - last < 0.45 and (todo or running):
                continue
            last = now
            each = reported(running)
            read, kept, waited, secs, wrote = (total[i] + sum(e[i] for e in each) for i in range(5))
            if not stopping and readers.update(now, read, bool(each) and all(e[0] for e in each)):
                set_allowed(readers.allowed)
            if readers.settled and not fast and not told and readers.rates:
                told = 1
                emit(f"READERS {readers.allowed}")
            recent.append((now, waited, secs, wrote))
            while len(recent) > 2 and now - recent[0][0] > 15:
                recent.popleft()
            span = recent[-1][2] - recent[0][2]
            report("read", done=read, total=n_total, kept=kept, readers=len(running), trying=not readers.settled,
                   temp=temp_bytes() * kept / max(1, state["seen"]) if state["seen"] else None,
                   wait=round((recent[-1][1] - recent[0][1]) / span, 2) if span > 0 else None,
                   wrote=round((recent[-1][3] - recent[0][3]) / span, 2) if span > 0 else None)
        if state["todo"]:
            raise Paused

    ex = ProcessPoolExecutor(max_workers=procs)
    ok = False
    try:
        # ------------------------------------------------------------------ pass 1
        while state["phase"] == "read":
            if state["cube"] is None:
                h_lo, h_hi = state["box"]
                if h_lo is None:
                    emit("STAGE measuring extent")  # header bounds unusable: one extra pass
                    lo = np.array([np.iinfo(np.int64).max] * 3)
                    hi = np.array([np.iinfo(np.int64).min] * 3)
                    for _, arr in source.chunks():
                        for a, c in enumerate("XYZ" if len(arr) else ""):
                            lo[a] = min(lo[a], int(arr[c].min()))
                            hi[a] = max(hi[a], int(arr[c].max()))
                    if lo[0] > hi[0]:
                        ok = True
                        return 0
                    h_lo, h_hi = int_bounds_to_real(lo, hi, scales, offsets)
                state["cube"] = cube = Cube(h_lo, h_hi, scales, offsets)
                most = max(256, min(MAX_BUCKETS, MAX_TEMP_FILES // (procs if fast else min(procs, 8))))
                state["fine"] = int(os.environ.get("COPC_TEST_DEPTH") or 0) or _first_pass_depth(cube, h_lo, h_hi, n_keep, limit, sample, most)
                forget(list(sizes))
                size = min(READ_TASK * (4 if fast else 1), max(RANGE_CHUNK, -(-n_total // (procs * 2))))
                size = -(-size // LAZ_CHUNK) * LAZ_CHUNK
                state.update(todo=[(at, min(size, n_total - at)) for at in range(0, n_total, size)], read=0, seen=0, pool=[],
                             leaves={},          # (depth, x, y, z) -> [points, [files]]
                             lo=np.array([np.iinfo(np.int64).max] * 3), hi=np.array([np.iinfo(np.int64).min] * 3))
                ck.save()
            cube = state["cube"]
            readers.t0 = None
            if state["todo"]:
                read_all(cube, state["fine"])
            if not state["seen"]:
                ok = True
                return 0
            real_lo, real_hi = int_bounds_to_real(state["lo"], state["hi"], scales, offsets)
            if np.all(real_lo >= cube.cmin) and np.all(real_hi <= cube.cmin + cube.width):
                state["phase"] = "sort"
            elif state["attempt"]:
                raise RuntimeError("points fall outside the octree cube")
            else:                  # header bounds were wrong: rebucket with the real extent
                state.update(attempt=1, box=(real_lo, real_hi), cube=None)
                emit("STAGE header bounds wrong - re-reading")
            ck.save()
        cube, leaves, n_seen = state["cube"], state["leaves"], state["seen"]
        real_lo, real_hi = int_bounds_to_real(state["lo"], state["hi"], scales, offsets)

        # ------------------------------------------- re-split dense buckets until they fit
        while state["phase"] == "sort":
            big = sorted((k for k, v in leaves.items() if v[0] > limit and k[0] < MAX_SPLIT_DEPTH),
                         key=lambda k: -leaves[k][0])
            if not big:
                break
            emit(f"STAGE splitting {len(big)} dense areas")
            to_split, split = sum(leaves[k][0] for k in big), 0
            report("sort", done=0, total=to_split, temp=temp_bytes())
            pending = set()

            def on_split(fut):
                nonlocal split
                depth, counts, files, new_sizes = fut.result()
                split += leaves[fut.leaf][0]
                old = leaves.pop(fut.leaf)[1]
                mask = (1 << depth) - 1
                for k, c in counts.items():
                    leaves[(depth, (k >> (2 * depth)) & mask, (k >> depth) & mask, k & mask)] = [c, files[k]]
                sizes.update(new_sizes)
                forget(old)
                ck.save(5)
                report("sort", done=split, total=to_split, temp=temp_bytes())

            for leaf in big:
                while len(pending) >= procs:  # bounded: limits extra temp disk to ~procs buckets
                    done, pending = wait(pending, return_when=FIRST_COMPLETED)
                    for fut in done:
                        on_split(fut)
                if paused():
                    break
                count, files = leaves[leaf]
                steps = max(1, min(3, math.ceil(math.log(4 * count / limit, 4))))
                steps = min(steps, MAX_SPLIT_DEPTH - leaf[0])
                state["split"] = state.get("split", 0) + 1
                tag = "s{}_{}".format(state["split"], os.getpid())        # never the name of a split that was cut off
                fut = ex.submit(split_leaf_task, files, leaf, steps, cube, dtype, store, tag)
                fut.leaf = leaf
                pending.add(fut)
            for fut in as_completed(list(pending)):
                on_split(fut)
            ck.save()
            if paused():
                raise Paused
        if paused() and state["phase"] == "sort":
            raise Paused

        writer = make_writer(cube, real_lo, real_hi)
        sink = DirectSink(writer)
        stop = threading.Event()
        writing = [0.0]                 # seconds spent adding finished nodes to the output

        def ticker():
            recent = deque()
            while True:
                recent.append((time.perf_counter(), writing[0]))
                while len(recent) > 2 and recent[-1][0] - recent[0][0] > 15:
                    recent.popleft()
                span = recent[-1][0] - recent[0][0]
                try:
                    temp = temp_bytes()
                except RuntimeError:             # it changed meanwhile
                    temp = None
                report("build", done=sink.written, total=n_seen, temp=temp,
                       wait=round((writing[0] - recent[0][1]) / span, 2) if span > 0 else None)
                if stop.wait(0.5):
                    return

        def add(key, data, n):
            t = time.perf_counter()
            e = writer.AddNodeCompressed(copc_mod.VoxelKey(*key), copc_mod.VectorChar(data), n)
            writing[0] += time.perf_counter() - t
            sink.written += n
            return tuple(key), int(e.offset), int(e.byte_size), n

        th = threading.Thread(target=ticker, daemon=True)
        th.start()
        try:
            journal = "{}.{}".format(JOURNAL_NAME, state.get("journals", 0))
            state["journals"] = state.get("journals", 0) + 1
            ck.open_journal(journal)
            finished: set = set()                       # blocks that are in the output
            if state["phase"] == "sort":
                _plan_blocks(state, cube, limit, dtype, fmt, eb, rng, ex, add, ck, store, forget)
                state.update(phase="build", out=dst_tmp, journal=journal)
                ck.save()
            else:
                # what the cut-off output has goes over as it is, if it really is there
                old = state["out"]
                size = os.path.getsize(old) if os.path.exists(old) else 0
                lost = False
                with PatientReader(old) as fh:
                    for unit, entries in ck.entries(state["journal"]):
                        if any(off + n_bytes > size for _, off, n_bytes, _ in entries):
                            lost = lost or unit is None
                            continue
                        ck.note((unit, [add(key, fh.array(np.int8, off, n_bytes), n) for key, off, n_bytes, n in entries]))
                        finished.add(unit)
                missing = [w for w in state["work"] if w[0] not in finished and not all(p in sizes and os.path.exists(p) for p in w[1])]
                if lost or missing or None not in finished:
                    writer.Close()
                    raise LostWork
                state.update(out=dst_tmp, journal=journal)
                for u, files, *_ in state["work"]:
                    if u in finished:
                        forget([p for p in files if p in sizes])
                if old != dst_tmp:
                    ck.trash.append(old)
                ck.save()
                manifest()

            # ---- blocks in parallel, gated by RAM: a block starts only when the budget and the
            #      machine's *current* free memory allow it; one that hits MemoryError is retried alone
            work = [w for w in state["work"] if w[0] not in finished]
            emit(f"STAGE building {len(work)} blocks on {min(procs, max(1, len(work)))} cores")
            pending = set()
            committed = 0
            retry: list = []
            blob_seq = 0
            used: deque = deque()                       # (end in the output, temp files that are then of no use)

            def tidy() -> None:
                """Delete the temp files of blocks that have reached the drive."""
                try:
                    there = os.path.getsize(dst_tmp)
                except OSError:
                    return
                while used and used[0][0] <= there:
                    for p in used.popleft()[1]:
                        sizes.pop(p, None)
                        try:
                            os.unlink(p)
                        except OSError:
                            pass

            def collect(fut):
                nonlocal committed
                committed -= fut.cost
                try:
                    index = fut.result()
                except MemoryError:
                    if fut.alone:
                        raise
                    retry.append(fut.work)
                    try:
                        os.unlink(fut.blob)
                    except OSError:
                        pass
                    return
                with PatientReader(fut.blob) as fh:
                    entries = [add(key, fh.array(np.int8, off, size), n) for key, off, size, n in index]
                ck.note((fut.work[0], entries))
                try:
                    os.unlink(fut.blob)
                except OSError:
                    pass                        # goes with the folder
                used.append((entries[-1][1] + entries[-1][2], fut.work[1]))
                tidy()

            def wait_one():
                nonlocal pending
                done, pending = wait(pending, return_when=FIRST_COMPLETED)
                for f in done:
                    collect(f)

            def submit(item, alone=False):
                nonlocal blob_seq, committed
                u, files, points, root = item
                cost = block_bytes(points, rec_len)
                if alone:
                    while pending:
                        wait_one()
                else:
                    while pending and (
                        len(pending) >= procs * 2
                        or committed + cost > block_budget
                        or available_ram() < cost * 0.5 + 256 * 1024**2
                    ):
                        wait_one()
                if paused():
                    return
                blob_seq += 1
                blob = os.path.join(store.folder(), f"blob_{blob_seq}.bin")
                fut = ex.submit(build_unit_task, files, root, cube, dtype, fmt, eb, blob, int(rng.integers(0, 2**31)), points)
                fut.blob, fut.work, fut.cost, fut.alone = blob, item, cost, alone
                committed += cost
                pending.add(fut)

            for item in work:
                submit(item)
                if paused():
                    for f in [f for f in pending if f.cancel()]:       # not begun yet
                        pending.discard(f)
                    break
            while pending:
                wait_one()
            while retry and not paused():
                emit("STAGE low memory - retrying a block on its own")
                submit(retry.pop(), alone=True)
                while pending:
                    wait_one()
            if paused() and sink.written < n_seen:
                writer.Close()                          # brings the last nodes to the drive
                tidy()
                raise Paused
        finally:
            stop.set()
            ck.journal.close()
        report("finish")
        writer.Close()
        if sink.written != n_seen:
            raise RuntimeError(f"wrote {sink.written} of {n_seen} points")
        check_result(dst_tmp, n_seen)                   # while there still is something to go on from
        ok = True
        return n_seen
    finally:
        ex.shutdown(cancel_futures=True)
        for lock in locks:
            lock.close()
        if ok:
            for f, _ in folders:
                shutil.rmtree(f, ignore_errors=True)


def run_files(home: str) -> list[str]:
    """Every folder and file that a run which was cut off has left, `home` first."""
    try:
        with open(os.path.join(home, MANIFEST_NAME), encoding="utf-8") as fh:
            m = json.load(fh)
    except (OSError, ValueError):
        m = {}
    return [home] + [p for p in m.get("folders", []) + m.get("outputs", []) if p != home and os.path.lexists(p)]


class LostWork(Exception):
    """A run that was cut off can't be continued."""


def _plan_blocks(state, cube, limit, dtype, fmt, eb, rng, ex, add, ck, store, forget) -> None:
    """Decide which part of the octree each block builds, and put the nodes above the blocks in the output. They come
    from the random sample; what they don't take goes to the block that contains it. Leaves state["work"]."""
    import numpy as np

    leaves, pool_files, sizes = state["leaves"], state["pool"], state["sizes"]
    level: dict[int, dict] = {}
    for (d, x, y, z), (c, _) in leaves.items():
        for dd in range(d + 1):
            s = d - dd
            t = (x >> s, y >> s, z >> s)
            lvl = level.setdefault(dd, {})
            lvl[t] = lvl.get(t, 0) + c

    units: set[tuple[int, int, int, int]] = set()
    uppers: list[tuple[int, int, int, int]] = []
    todo = [(0, 0, 0, 0)]
    while todo:
        d, x, y, z = todo.pop()
        if (d, x, y, z) in leaves or level.get(d, {}).get((x, y, z), 0) <= limit:
            units.add((d, x, y, z))
            continue
        uppers.append((d, x, y, z))
        nxt = level.get(d + 1, {})
        for o in range(8):
            cx, cy, cz = (x << 1) | (o & 1), (y << 1) | ((o >> 1) & 1), (z << 1) | ((o >> 2) & 1)
            if (cx, cy, cz) in nxt:
                todo.append((d + 1, cx, cy, cz))
    upper_set = set(uppers)

    parts = [arr for p in pool_files for arr in frames(p, dtype)]
    pool = np.concatenate(parts) if parts else np.empty(0, dtype=dtype)
    del parts

    unit_pool: dict[tuple, np.ndarray] = {}
    upper_futs = []
    stack = [((0, 0, 0, 0), rng.permutation(len(pool)))]
    while stack:
        (d, x, y, z), cur = stack.pop()
        if (d, x, y, z) in units:
            if len(cur):
                unit_pool[(d, x, y, z)] = cur
            continue
        take = cur[:MAX_POINTS_PER_NODE]
        if len(take):
            fut = ex.submit(compress_task, pool[np.sort(take)].tobytes(), fmt, eb)
            fut.key, fut.n = (d, x, y, z), len(take)
            upper_futs.append(fut)
        rest = cur[MAX_POINTS_PER_NODE:]
        if not len(rest):
            continue
        sub = {c: pool[c][rest] for c in "XYZ"}
        n = 1 << (d + 1)
        bits = []
        for a in range(3):
            v = np.floor(cube.u(sub, a) * n).astype(np.int64)
            np.clip(v, 0, n - 1, out=v)
            bits.append((v & 1).astype(np.uint8))
        del sub
        octant = bits[0] | (bits[1] << 1) | (bits[2] << 2)
        order = np.argsort(octant, kind="stable")
        sorted_rest = rest[order]
        ends = np.cumsum(np.bincount(octant, minlength=8))
        start = 0
        for o in range(8):
            end = int(ends[o])
            sel = sorted_rest[start:end]
            start = end
            if not len(sel):
                continue
            child = (d + 1, (x << 1) | (o & 1), (y << 1) | ((o >> 1) & 1), (z << 1) | ((o >> 2) & 1))
            if child not in units and child not in upper_set:
                units.add(child)  # region with only sampled points: becomes a tiny block
            stack.append((child, sel))

    # ---- each block = all leaf files under it (+ its share of the sample)
    unit_files: dict[tuple, list[str]] = {u: [] for u in units}
    unit_points: dict[tuple, int] = {u: 0 for u in units}
    for (d, x, y, z), (c, files) in leaves.items():
        for dd in range(d + 1):
            s = d - dd
            u = (dd, x >> s, y >> s, z >> s)
            if u in unit_files:
                unit_files[u].extend(files)
                unit_points[u] += c
                break
    out = BucketWriter(store, "pool_{}_".format(os.getpid()))
    for u, sel in unit_pool.items():
        out.add("{}_{}_{}_{}".format(*u), pool[np.sort(sel)])
    out.flush()
    out.close()
    sizes.update(out.sizes)
    for u, sel in unit_pool.items():
        unit_files.setdefault(u, []).extend(out.files["{}_{}_{}_{}".format(*u)])
        unit_points[u] = unit_points.get(u, 0) + len(sel)
    del pool, unit_pool

    # ---- upper nodes the sample never reached (e.g. a deep pile of near-identical points):
    #      no node exists for them, so blocks below would be unreachable. For each, the
    #      largest block underneath builds its subtree starting at that upper node instead,
    #      filling the whole empty chain with its own points.
    written_uppers = {f.key for f in upper_futs}
    block_root: dict[tuple, tuple] = {}
    claimed: set = set()
    for p in sorted((u for u in uppers if u not in written_uppers), key=lambda k: k[0]):
        if p in claimed:
            continue
        pd, px, py, pz = p
        below = [u for u in unit_files if unit_files[u] and u[0] > pd and u not in block_root
                 and (u[1] >> (u[0] - pd), u[2] >> (u[0] - pd), u[3] >> (u[0] - pd)) == (px, py, pz)]
        if not below:
            continue
        donor = max(below, key=lambda u: unit_points[u])
        block_root[donor] = p
        dd, dx, dy, dz = donor
        for lv in range(pd, dd):  # the empty chain from p down to the donor is now covered
            s = dd - lv
            claimed.add((lv, dx >> s, dy >> s, dz >> s))

    ck.note((None, [add(f.key, np.frombuffer(f.result(), np.int8), f.n) for f in upper_futs]))
    forget(pool_files)
    state["pool"] = []
    state["leaves"] = {}
    state["work"] = [(u, f, unit_points[u], block_root.get(u, u))
                     for u, f in sorted(unit_files.items(), key=lambda w: -unit_points[w[0]]) if f]


# ================================================================ clip to AOI (worker and window)
# GDAL's own programs read the AOI file and reproject it. They are installed with pdal by conda, so every
# vector format GDAL knows works without another Python package, and a file that crashes them can't take
# the window down. An AOI is a list of polygons; a polygon is a list of rings, outline first, then holes.
AOI_EXTS = (".shp", ".gpkg", ".kml", ".kmz", ".geojson", ".json", ".dxf", ".gml", ".fgb", ".tab", ".mif", ".gdb")
AOI_MAX_FEATURES = 100_000      # a layer with more than this is a dataset, not an AOI


class AoiError(ValueError):
    """A problem with the AOI or its tools, worded for the window."""


def gdal_tool(name: str) -> str:
    exe = name + (".exe" if os.name == "nt" else "")
    home = os.path.expanduser("~")
    for root in filter(None, (sys.prefix, own_root(), os.path.join(home, "miniforge3"), os.path.join(home, "anaconda3"), *qgis_roots())):
        for sub in (("Library", "bin"), ("bin",)):
            p = os.path.join(root, *sub, exe)
            if os.path.isfile(p):
                return p
    found = shutil.which(name)
    if not found:
        raise AoiError(f"{exe} was not found. It reads the AOI and is part of GDAL. Open the help (F1) and choose another Python.")
    return found


def gdal_env(bin_dir: str) -> dict[str, str]:
    """Environment for programs in `bin_dir` that makes PROJ and GDAL use their own data folders, not the
    ones that another installation (PostGIS, OSGeo4W) may have put in PROJ_LIB or GDAL_DATA."""
    env = {**os.environ, "PROJ_NETWORK": "OFF"}
    share = os.path.join(os.path.dirname(bin_dir), "share")
    if os.path.isfile(os.path.join(share, "proj", "proj.db")):
        env["PROJ_DATA"] = env["PROJ_LIB"] = os.path.join(share, "proj")
        env.pop("GDAL_DRIVER_PATH", None)
        for data in (os.path.join(share, "gdal"), os.path.join(os.path.dirname(bin_dir), "apps", "gdal", "share", "gdal")):
            if os.path.isdir(data):
                env["GDAL_DATA"] = data
                break
    env["PATH"] = os.pathsep.join([bin_dir, os.path.dirname(os.path.dirname(bin_dir)), env.get("PATH", "")])
    return env


def run_gdal(tool: str, *args: str, text: str | None = None) -> str:
    import re
    exe = gdal_tool(tool)
    feed = {"stdin": subprocess.DEVNULL} if text is None else {"input": text.encode("ascii")}
    try:
        r = subprocess.run([exe, *args], capture_output=True, timeout=300, creationflags=CREATE_NO_WINDOW,
                           env=gdal_env(os.path.dirname(exe)), **feed)
    except (OSError, subprocess.SubprocessError) as exc:
        raise AoiError(f"{os.path.basename(exe)} did not run: {exc}") from None
    if r.returncode:
        err = r.stderr.decode("utf-8", "replace")
        found = re.findall(r"^ERROR \d+: (.+)$", err, re.M) or [l for l in err.splitlines() if l.strip()]
        raise AoiError(found[0].strip() if found else f"{os.path.basename(exe)} stopped with code {r.returncode}")
    return r.stdout.decode("utf-8", "replace")


def ogrinfo(path: str, *args: str, layers: tuple | list = ()) -> dict:
    try:
        return json.loads(run_gdal("ogrinfo", "-json", "-nomd", "-noextent", *args, path, *layers))
    except AoiError as exc:
        msg = str(exc)
        if ".shx" in msg:
            msg = "The .shx file of this shapefile is missing. Keep all its files together (.shp, .shx, .dbf, .prj)."
        elif "not recognized as being in a supported file format" in msg:
            msg = "This isn't a vector file that GDAL can read."
        raise AoiError(msg) from None
    except ValueError:
        raise AoiError("GDAL could not describe this file.") from None


def collect_polygons(geom: dict | None, polygons: list, outlines: list) -> None:
    """Sort a GeoJSON geometry into polygons and closed lines (the outlines a DXF has instead of polygons)."""
    kind, parts = (geom or {}).get("type"), (geom or {}).get("coordinates") or []
    if kind == "GeometryCollection":
        for g in geom.get("geometries") or []:
            collect_polygons(g, polygons, outlines)
    elif kind in ("Polygon", "MultiPolygon"):
        for rings in ([parts] if kind == "Polygon" else parts):
            rings = [[p[:2] for p in ring] for ring in rings]
            if rings and len(rings[0]) >= 3:
                polygons.append(rings)
    elif kind in ("LineString", "MultiLineString"):
        for line in ([parts] if kind == "LineString" else parts):
            if len(line) >= 4 and line[0][:2] == line[-1][:2]:
                outlines.append([[p[:2] for p in line]])


def read_aoi(path: str, layer: str | None = None) -> dict:
    """The polygons of an AOI file, and what the window shows about them. `layer` is a layer's name, "" for
    all layers, or None to choose: all of them in a KML or DXF (there they are only folders), else the
    first one with polygons."""
    info = ogrinfo(path)
    folders = info.get("driverShortName") in ("LIBKML", "KML", "DXF")

    def kind(lyr):
        return str((lyr.get("geometryFields") or [{}])[0].get("type") or "").lower()

    filled = [lyr for lyr in info.get("layers") or [] if lyr.get("featureCount") != 0]
    usable = ([lyr for lyr in filled if "polygon" in kind(lyr) or "surface" in kind(lyr) or kind(lyr).startswith("geometry")]
              or [lyr for lyr in filled if "line" in kind(lyr) or "curve" in kind(lyr)])
    if not usable:
        raise AoiError("There are no polygons in this file.")
    if layer is None:
        layer = "" if folders or len(usable) == 1 else usable[0]["name"]
    chosen = usable if folders else [lyr for lyr in usable if layer in ("", lyr["name"])]
    if not chosen:
        raise AoiError(f"The layer {layer} is not in this file.")
    total = sum(max(0, lyr.get("featureCount") or 0) for lyr in chosen)
    if total > AOI_MAX_FEATURES:
        raise AoiError(f"There are {total:,} shapes in here. Use a file or layer that holds only the AOI.")

    found = []                                       # (layer, coordinate system, polygons, closed lines)
    wanted = {lyr["name"] for lyr in chosen}
    data = ogrinfo(path, "-features", "-fields=NO", layers=[] if folders else sorted(wanted))
    for lyr in data.get("layers") or []:
        if lyr["name"] not in wanted:
            continue
        geoms = [f.get("geometry") for f in lyr.get("features") or []]
        if None in geoms and not folders and kind(lyr) not in ("polygon", "multipolygon", "linestring", "multilinestring"):
            geoms = straightened(path, lyr["name"])  # ogrinfo leaves true curves out of its JSON
        polygons, outlines = [], []
        for g in geoms:
            collect_polygons(g, polygons, outlines)
        found.append((lyr["name"], (lyr.get("geometryFields") or [{}])[0].get("coordinateSystem") or {}, polygons, outlines))
    part = 2 if any(f[2] for f in found) else 3      # closed lines stand in only where there is no polygon at all
    found = [(f[0], f[1], f[part]) for f in found if f[part]]
    used = [f for f in found if layer in ("", f[0])]
    polygons = [p for f in used for p in f[2]]
    if not polygons:
        raise AoiError(f"There are no polygons in the layer {layer}." if layer else
                       "There are no polygons in this file. Lines work only when they are closed.")
    if len({f[1].get("wkt") for f in used}) > 1:
        raise AoiError("The layers of this file have different coordinate systems. Choose one layer.")

    crs, warn = used[0][1].get("projjson") or {}, ""
    wkt = flat_crs(used[0][1].get("wkt") or "")
    crs = (crs.get("components") or [crs])[0]        # compound: the horizontal one comes first
    crs = crs.get("source_crs") or crs               # one with datum parameters attached
    ident = crs.get("id") or {}
    unit = ((crs.get("coordinate_system") or {}).get("axis") or [{}])[0].get("unit")
    if unit == "degree" and any(abs(x) > 361 or abs(y) > 91 for rings in polygons for x, y in rings[0]):
        wkt = ""                                     # GDAL calls a GeoJSON without a system WGS 84
    if not wkt:
        crs, ident, unit = {}, {}, None
        warn = "No coordinate system in the file, so it is taken to be in the point cloud's own."
    epsg = str(ident["code"]) if ident.get("authority") == "EPSG" else ""
    layers = [{"name": f[0], "count": len(f[2])} for f in found] if folders else [
        {"name": lyr["name"], "count": lyr.get("featureCount")} for lyr in usable]
    return {"path": path, "name": os.path.basename(path), "polygons": polygons, "count": len(polygons),
            "layers": layers, "layer": layer, "wkt": wkt, "epsg": epsg, "crsName": crs.get("name") or "",
            "warn": warn, "area": ground_area(polygons, unit)}


def straightened(path: str, layer: str) -> list:
    """Geometries of a layer with its true curves (ArcGIS buffers, arcs) turned into short straight segments."""
    folder = tempfile.mkdtemp(prefix="copc_aoi_")
    try:
        out = os.path.join(folder, "aoi.geojson")
        run_gdal("ogr2ogr", "--config", "OGR_ARC_STEPSIZE", "0.5", "-f", "GeoJSON", out, path, layer,
                 "-nlt", "CONVERT_TO_LINEAR", "-dim", "XY", "-select", "")
        with open(out, "r", encoding="utf-8") as fh:
            return [f.get("geometry") for f in json.load(fh).get("features") or []]
    finally:
        shutil.rmtree(folder, ignore_errors=True)


def file_stamp(path: str) -> list | None:
    """Changes when the file does. A GeoPackage that is open in QGIS keeps new edits in its -wal file."""
    out = []
    for p in (path, path + "-wal"):
        try:
            st = os.stat(p)
            out += [st.st_mtime_ns, st.st_size]
        except OSError:
            if p == path:
                return None
    return out


def ground_area(polygons: list, unit) -> float | None:
    """Total area in square metres, for the label in the window."""
    import math
    factor = unit.get("conversion_factor") if isinstance(unit, dict) else {"metre": 1.0, "degree": 0.0}.get(unit)
    if factor is None:
        return None
    total = 0.0
    for rings in polygons:
        area = 0.0
        for i, r in enumerate(rings):
            x0, y0 = r[0]
            a = abs(sum((p[0] - x0) * (q[1] - y0) - (q[0] - x0) * (p[1] - y0) for p, q in zip(r, r[1:]))) / 2
            area += a if i == 0 else -a
        if unit == "degree":     # metres per degree of latitude and longitude at the polygon (WGS 84 series)
            lat = math.radians(sum(p[1] for p in rings[0]) / len(rings[0]))
            area *= (111132.92 - 559.82 * math.cos(2 * lat) + 1.175 * math.cos(4 * lat)) * (
                111412.84 * math.cos(lat) - 93.5 * math.cos(3 * lat) + 0.118 * math.cos(5 * lat))
        else:
            area *= factor * factor
        total += max(area, 0.0)
    return total


def wkt_parts(wkt: str) -> list[str]:
    """The comma-separated parts of the outermost WKT node."""
    parts, depth, quoted, last = [], 0, False, 0
    for i, ch in enumerate(wkt):
        if ch == '"':
            quoted = not quoted
        elif quoted:
            continue
        elif ch in "[(":
            depth += 1
            if depth == 1:
                last = i + 1
        elif ch in "])":
            depth -= 1
            if depth == 0:
                parts.append(wkt[last:i].strip())
                break
        elif ch == "," and depth == 1:
            parts.append(wkt[last:i].strip())
            last = i + 1
    return parts


def flat_crs(wkt: str) -> str:
    """The horizontal part of a coordinate system: an AOI is flat, so a height system has no say.
    A local (engineering) system can't be converted to or from, so it counts as none."""
    wkt = (wkt or "").strip()
    head = wkt[:20].upper()
    if head.startswith(("COMPD_CS", "COMPOUNDCRS")):
        parts = wkt_parts(wkt)
        return flat_crs(parts[1]) if len(parts) > 1 else ""
    return "" if head.startswith(("LOCAL_CS", "ENGCRS", "ENGINEERINGCRS")) else wkt


def epsg_of(crs: str) -> str:
    """The EPSG code of 'EPSG:n' or of a WKT, "" when it has none."""
    import re
    if crs.upper().startswith("EPSG:"):
        return crs[5:]
    for part in reversed(wkt_parts(crs)):
        m = re.match(r'(?:AUTHORITY|ID)\s*[\[(]\s*"EPSG"\s*,\s*"?(\d+)', part, re.I)
        if m:
            return m.group(1)
    return ""


def place_aoi(aoi: dict, crs: str) -> "ClipArea":
    """The AOI in the coordinates of a point cloud whose system is `crs` ('EPSG:n' or WKT, "" for none)."""
    polygons = aoi["polygons"]
    if not crs or not aoi["wkt"] or (aoi["epsg"] and aoi["epsg"] == epsg_of(crs)):
        return ClipArea(polygons)
    points = [p for rings in polygons for ring in rings for p in ring]
    try:
        out = run_gdal("gdaltransform", "-s_srs", "EPSG:" + aoi["epsg"] if aoi["epsg"] else aoi["wkt"], "-t_srs", crs,
                       "-output_xy", text="".join(f"{x!r} {y!r}\n" for x, y in points))
        moved = iter([[float(v) for v in line.split()[:2]] for line in out.splitlines() if line.strip()])
        placed = [[[next(moved) for _ in ring] for ring in rings] for rings in polygons]
    except (AoiError, ValueError, StopIteration, RuntimeError) as exc:
        why = str(exc) if isinstance(exc, AoiError) else "some of it lies where the conversion is not defined"
        raise AoiError(f"The AOI can't be converted to this file's coordinate system: {why}") from None
    return ClipArea(placed)


def usable_box(lo, hi) -> bool:
    """Whether the extent in a LAS header can be believed at all."""
    import math
    return all(math.isfinite(a) and math.isfinite(b) and a <= b for a, b in zip(lo, hi)) and any(b > a for a, b in zip(lo, hi))


def compare_aoi(aoi: dict, area: "ClipArea", crs: str, lo, hi) -> tuple[str, str]:
    """How a point cloud with extent lo..hi and system `crs` lies to its placed AOI: "in", "part" or "out",
    or "misfit" when their coordinates can't be compared. With a remark on the last two."""
    where = area.relation(lo, hi)
    if where != "out" or bool(crs) == bool(aoi["wkt"]):
        return where, "The AOI doesn't touch this file" if where == "out" else ""

    # one of them names no system: believe that they share one, unless one is in degrees and the other is not
    def degrees(a, b):
        return max(abs(a[0]), abs(b[0])) <= 360 and max(abs(a[1]), abs(b[1])) <= 90

    if degrees(area.lo, area.hi) == degrees(lo, hi):
        return "out", "The AOI doesn't touch this file, taking both to be in the same coordinate system"
    if crs:
        return "misfit", ("The AOI has no coordinate system, so it can't be matched to this file. "
                          "A shapefile keeps it in its .prj file.")
    return "misfit", "This file has no coordinate system, so the AOI can't be matched to it. Set one under Coordinate system."


class ClipArea:
    """Which points lie inside a set of polygons: exact, NumPy only, quick enough for billions of points.

    A grid over the area settles most points at once, because a cell that no edge touches is inside or
    outside as a whole. Only points in cells that an edge touches are tested against the edges of their
    grid row (even-odd rule). Each polygon is tested on its own, so polygons may overlap."""

    CELLS = 1024            # along the longer side
    PAIRS = 1_000_000       # point-edge pairs tested at a time (bounds memory for very detailed outlines)

    def __init__(self, polygons: list):
        import numpy as np

        a, b, owner = [], [], []
        for i, rings in enumerate(polygons):
            for ring in rings:
                r = np.asarray(ring, dtype=np.float64).reshape(-1, 2)
                if len(r) >= 3:
                    a.append(r)
                    b.append(np.roll(r, -1, axis=0))     # closes the ring; a repeated last point adds nothing
                    owner.append(np.full(len(r), i, dtype=np.int64))
        a, b = (np.concatenate(v) if v else np.empty((0, 2)) for v in (a, b))
        if not len(a) or not np.isfinite(a).all() or not (np.ptp(a, axis=0) > 0).all():
            raise AoiError("The AOI has no area.")
        self.lo, self.hi = a.min(axis=0), a.max(axis=0)
        self.size = self.hi - self.lo
        self.ax, self.ay = (a - self.lo).T               # small numbers, measured from the lower left corner
        self.bx, self.by = (b - self.lo).T
        self.owner = np.concatenate(owner)
        self.polygons = len(polygons)
        self.cell = float(self.size.max()) / self.CELLS
        self.nx, self.ny = (max(1, int(np.ceil(s / self.cell))) for s in self.size)
        rise = self.by - self.ay
        with np.errstate(divide="ignore", invalid="ignore"):
            self.slope = np.where(rise == 0, 0.0, (self.bx - self.ax) / rise)
        self.grid = None

    def __getstate__(self):
        return {**self.__dict__, "grid": None, "row_edges": None, "row_start": None}   # rebuilt in each process

    def _build(self) -> None:
        import numpy as np

        ax, ay, bx, by, cell, nx, ny = self.ax, self.ay, self.bx, self.by, self.cell, self.nx, self.ny
        tol = cell * 1e-6
        # every (edge, row) pair, for the grid rows that the edge touches
        first = np.clip(np.floor((np.minimum(ay, by) - tol) / cell), 0, ny - 1).astype(np.int64)
        last = np.clip(np.floor((np.maximum(ay, by) + tol) / cell), 0, ny - 1).astype(np.int64)
        count = last - first + 1
        edge = np.repeat(np.arange(len(ax)), count)
        row = np.arange(len(edge)) - np.repeat(np.cumsum(count) - count, count) + first[edge]

        # cells touched: the stretch of x that the edge covers within the row, a touch wider than exact
        x_lo, x_hi = np.minimum(ax, bx)[edge], np.maximum(ax, bx)[edge]
        slope = self.slope[edge]
        x_in = ax[edge] + (row * cell - ay[edge]) * slope
        x_out = ax[edge] + ((row + 1) * cell - ay[edge]) * slope
        slack = tol + np.abs(slope) * float(self.size[1]) * 1e-12
        flat = by[edge] == ay[edge]
        left = np.where(flat, x_lo, np.maximum(x_lo, np.minimum(x_in, x_out) - slack)) - tol
        right = np.where(flat, x_hi, np.minimum(x_hi, np.maximum(x_in, x_out) + slack)) + tol
        c0 = np.clip(np.floor(left / cell), 0, nx - 1).astype(np.int64)
        c1 = np.clip(np.floor(right / cell), 0, nx - 1).astype(np.int64)
        line = nx + 1

        def runs(r_on, c_on, r_off, c_off):
            """Cells covered by runs that start at (r_on, c_on) and stop before (r_off, c_off)."""
            d = np.bincount(r_on * line + c_on, minlength=ny * line) - np.bincount(r_off * line + c_off, minlength=ny * line)
            return np.cumsum(d.reshape(ny, line), axis=1)[:, :nx] > 0

        touched = runs(row, c0, row, c1 + 1)

        # the other cells are uniform, so their centres decide: pair up each polygon's crossings of the centre line
        mid = (row + 0.5) * cell
        cross = (ay[edge] > mid) != (by[edge] > mid)
        e, r = edge[cross], row[cross]
        x = ax[e] + (mid[cross] - ay[e]) * self.slope[e]
        order = np.lexsort((x, self.owner[e], r))
        r = r[order]
        c = np.clip(np.ceil(x[order] / cell - 0.5), 0, nx).astype(np.int64)
        inside = runs(r[0::2], c[0::2], r[1::2], c[1::2])

        self.grid = np.where(touched, 2, inside).astype(np.uint8)   # 0 outside, 1 inside, 2 needs the exact test
        order = np.argsort(row, kind="stable")
        self.row_edges = edge[order]
        self.row_start = np.concatenate([[0], np.cumsum(np.bincount(row, minlength=ny))])

    def _exact(self, x, y, row):
        import numpy as np

        out = np.zeros(len(x), dtype=bool)
        count = self.row_start[row + 1] - self.row_start[row]
        ends = np.cumsum(count)
        i = 0
        while i < len(x):
            j = max(i + 1, int(np.searchsorted(ends, (ends[i - 1] if i else 0) + self.PAIRS, side="right")))
            n = count[i:j]
            p = np.repeat(np.arange(i, j), n)
            e = self.row_edges[np.repeat(self.row_start[row[i:j]] - (np.cumsum(n) - n), n) + np.arange(len(p))]
            py = y[p]
            hit = (self.ay[e] > py) != (self.by[e] > py)
            p, e, py = p[hit], e[hit], py[hit]
            hit = x[p] > self.ax[e] + (py - self.ay[e]) * self.slope[e]
            p, e = p[hit], e[hit]
            if self.polygons == 1:
                out[i:j] = np.bincount(p - i, minlength=j - i) & 1
            else:
                pair, times = np.unique(p * self.polygons + self.owner[e], return_counts=True)
                out[pair[times & 1 == 1] // self.polygons] = True
            i = j
        return out

    def mask(self, x, y):
        """True for each point inside. x, y: arrays of coordinates in the point cloud's system."""
        import numpy as np

        if self.grid is None:
            self._build()
        x, y = x - self.lo[0], y - self.lo[1]
        out = (x >= 0) & (x <= self.size[0]) & (y >= 0) & (y <= self.size[1])
        near = np.flatnonzero(out)
        if not len(near):
            return out
        if len(near) < len(x):
            x, y = x[near], y[near]
        row = np.minimum((y / self.cell).astype(np.int64), self.ny - 1)
        kind = self.grid[row, np.minimum((x / self.cell).astype(np.int64), self.nx - 1)]
        keep = kind == 1
        edge = np.flatnonzero(kind == 2)
        if len(edge):
            keep[edge] = self._exact(x[edge], y[edge], row[edge])
        out[near] = keep
        return out

    def relation(self, lo, hi) -> str:
        """How a box lies: "in" the area, "out" of it, or "part" when the outline runs through it."""
        import numpy as np

        (x0, y0), (x1, y1) = (np.asarray(v, dtype=np.float64)[:2] - self.lo for v in (lo, hi))
        if x1 < 0 or y1 < 0 or x0 > self.size[0] or y0 > self.size[1]:
            return "out"
        ax, ay, bx, by = self.ax, self.ay, self.bx, self.by
        # an edge meets the box when their extents do and the corners are not all on one side of it
        near = (np.maximum(ax, bx) >= x0) & (np.minimum(ax, bx) <= x1) & (np.maximum(ay, by) >= y0) & (np.minimum(ay, by) <= y1)
        ax, ay, bx, by = ax[near], ay[near], bx[near], by[near]
        side = [(bx - ax) * (cy - ay) - (by - ay) * (cx - ax) for cx in (x0, x1) for cy in (y0, y1)]
        if len(ax) and ((np.min(side, axis=0) <= 0) & (np.max(side, axis=0) >= 0)).any():
            return "part"
        cx, cy = (x0 + x1) / 2, (y0 + y1) / 2
        hit = ((self.ay > cy) != (self.by > cy)) & (cx > self.ax + (cy - self.ay) * self.slope)
        return "in" if (np.bincount(self.owner[hit], minlength=1) & 1).any() else "out"


# ================================================================ window side
# A small server on 127.0.0.1 serves the page below (HTML_PAGE) in a Microsoft Edge app window.
# The queue, the settings and the worker processes live here; the page only shows them.
# The server stops by itself a few seconds after the last window closes (running files are
# stopped and their temp files removed). Settings: %APPDATA%\COPC Converter\settings.json.
APP = "COPC Converter"
VERSION = "1.0"
DEFAULT_PORT = 8783
GRACE_S = 4
# A window that is minimised or covered may check in only once a minute, or not at all: browsers slow such pages down.
# So silence never ends a conversion, and an idle app only after hours. Closing the window says so itself (/api/bye).
SILENT_S = float(os.environ.get("COPC_SILENT_S") or 12 * 3600)
FIRST_WINDOW_S = 120
TEMP_BYTES_PER_POINT = 42       # bucket files of the out-of-core build, per point (measured)
DEFAULTS = {"theme": "dark", "outMode": "beside", "outFolder": "", "exists": "overwrite",
            "crs": "", "crsAll": False, "parallel": MAX_WORKERS, "lastDir": "", "aoiDir": "",
            "leaveOut": False, "notify": True, "moreDrives": True, "keepDays": 14, "speeds": {}}


def _data_dir() -> str:
    return os.path.join(os.environ.get("APPDATA") or os.path.expanduser("~"), APP)


def load_settings() -> dict:
    s = dict(DEFAULTS)
    try:
        with open(os.path.join(_data_dir(), "settings.json"), "r", encoding="utf-8") as fh:
            data = json.load(fh)
        if isinstance(data, dict):
            s.update({k: v for k, v in data.items() if k in DEFAULTS or k == "window"})
    except (OSError, ValueError):
        pass
    return s


def save_settings(s: dict) -> None:
    try:
        os.makedirs(_data_dir(), exist_ok=True)
        path = os.path.join(_data_dir(), "settings.json")
        with open(path + ".tmp", "w", encoding="utf-8") as fh:
            json.dump(s, fh, ensure_ascii=False, indent=1)
        os.replace(path + ".tmp", path)
    except OSError:
        pass


def is_cloud(p: Path) -> bool:
    return p.suffix.lower() in (".las", ".laz")


def copc_name(src: Path, clipped: bool = False) -> str:
    """A clipped output gets a name of its own, so it never replaces a conversion of the whole file."""
    name = src.name
    for ext in (".copc.laz", ".laz", ".las"):
        if name.lower().endswith(ext):
            name = name[: -len(ext)]
            break
    return name + ("_clip" if clipped else "") + ".copc.laz"


def crs_from_vlrs(vlrs) -> tuple[str, str]:
    """(name, epsg) from a WKT or GeoTIFF-keys VLR; ("", "") when there is none."""
    import re
    for v in vlrs:
        if getattr(v, "record_id", None) == 2112:
            s = getattr(v, "string", None)
            if not s:
                try:
                    s = bytes(v.record_data_bytes()).decode("utf-8", "replace")
                except Exception:
                    s = ""
            s = (s or "").rstrip("\x00").strip()
            if s:
                m = re.match(r'\s*[A-Z_]+\s*\[\s*"([^"]*)"', s)
                codes = re.findall(r'(?:AUTHORITY|ID)\s*\[\s*"EPSG"\s*,\s*"?(\d+)"?\s*\]', s)
                return (m.group(1) if m else "WKT"), (codes[-1] if codes else "")
    for v in vlrs:
        if getattr(v, "record_id", None) == 34735:
            try:
                raw = bytes(v.record_data_bytes())
                n = struct.unpack_from("<4H", raw)[3]
                keys = {}
                for i in range(n):
                    kid, loc, _cnt, val = struct.unpack_from("<4H", raw, 8 + 8 * i)
                    if loc == 0:
                        keys[kid] = val
                for kid in (3072, 2048):        # projected CRS, geographic CRS
                    if keys.get(kid) not in (None, 0, 32767):
                        return "", str(keys[kid])
                return "GeoTIFF keys", ""
            except Exception:
                return "GeoTIFF keys", ""
    return "", ""


def read_info(path: Path) -> dict:
    import laspy
    with laspy.open(str(path)) as f:
        h = f.header
        vlrs = list(h.vlrs)
        try:
            vlrs += list(f.evlrs or [])
        except Exception:
            pass
    pf = h.point_format
    name, epsg = crs_from_vlrs(vlrs)
    return {
        "points": int(h.point_count),
        "version": f"{h.version.major}.{h.version.minor}",
        "pdrf": int(pf.id),
        "pdrfOut": FORMAT_UPGRADE.get(int(pf.id), int(pf.id)),
        "extra": list(pf.extra_dimension_names),
        "mins": [float(v) for v in h.mins],
        "maxs": [float(v) for v in h.maxs],
        "scales": [float(v) for v in h.scales],
        "crsName": name,
        "epsg": epsg,
        "hasCrs": bool(name or epsg),
        "isCopc": any(getattr(v, "user_id", "") == "copc" and getattr(v, "record_id", None) == 1 for v in vlrs),
        "recLen": int(pf.size),
        "wkt": header_wkt(h),
    }


def kill_tree(proc: subprocess.Popen) -> None:
    try:
        subprocess.run(["taskkill", "/T", "/F", "/PID", str(proc.pid)],
                       creationflags=CREATE_NO_WINDOW, capture_output=True, timeout=15)
    except Exception:
        try:
            proc.kill()
        except Exception:
            pass


# Temp files go as soon as they are used: a dense bucket once it is split, a block once it is in the output, the
# whole folder at the end or after a stop. What a power cut or Task Manager leaves behind goes at the next start:
# everything made is listed in temp.txt, next to settings.json, until it is gone.
TEMP_NAMES = r"copc_buckets_[a-z0-9_]{8}|copc_[a-z0-9_]{8}\.copc\.laz|copc_aoi_[a-z0-9_]{8}(\.json)?"
TEMP_IDLE_H = 6                 # without a lock or a line in temp.txt (2.4 and older): untouched for this long
TEMP_LOCK = threading.Lock()


def track_temp(path: str = "", add: bool = True) -> list[str]:
    """Add a path to temp.txt or take it off. Returns the list."""
    name = os.path.join(_data_dir(), "temp.txt")
    with TEMP_LOCK:
        try:
            with open(name, "r", encoding="utf-8") as fh:
                paths = [line.rstrip("\n") for line in fh if line.strip()]
        except (OSError, ValueError):
            paths = []
        if path and add != (path in paths):
            paths = paths + [path] if add else [p for p in paths if p != path]
            try:
                os.makedirs(_data_dir(), exist_ok=True)
                with open(name, "w", encoding="utf-8") as fh:
                    fh.writelines(p + "\n" for p in paths)
            except OSError:
                pass
    return paths


def temp_size(path: str) -> int:
    try:
        if os.path.isdir(path):
            with os.scandir(path) as it:
                return sum(e.stat().st_size for e in it if e.is_file())
        return os.path.getsize(path)
    except OSError:
        return 0


def remove_temp(path: str, patience: float = 20) -> bool:
    """Delete a temp file or folder. Just after a stop some files are still locked, so keep at it for a while."""
    end = time.time() + patience
    while True:
        if os.path.isdir(path):
            shutil.rmtree(path, ignore_errors=True)
        else:
            try:
                os.unlink(path)
            except OSError:
                pass
        if not os.path.lexists(path) and os.path.isdir(os.path.dirname(path)):
            track_temp(path, add=False)
            return True
        if time.time() >= end:
            return False
        time.sleep(0.25)


def abandoned(path: str, listed: bool) -> bool:
    """Whether no conversion uses it any more. An output that is still being written is open, and Windows doesn't
    delete open files, so a listed one can simply be tried."""
    lock = os.path.join(path, LOCK_NAME)
    if os.path.exists(lock):
        try:
            if os.name != "nt":
                import fcntl
                with open(lock) as fh:
                    fcntl.flock(fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
            os.remove(lock)
            return True
        except OSError:
            return False
    if listed and not os.path.isdir(path):
        return True
    try:
        newest = os.path.getmtime(path)
        if os.path.isdir(path):
            with os.scandir(path) as it:
                newest = max([newest] + [e.stat().st_mtime for e in it])
    except OSError:
        return False
    return time.time() - newest > TEMP_IDLE_H * 3600


RESUME_NAME = "resume.json"      # in the temp folder of a run that can go on: what the queue has to know about it


def held_runs(days: float) -> list[tuple[str, dict]]:
    """Runs that were paused or cut off and can go on: (temp folder, its record). Older ones are not among them."""
    out = []
    for path in track_temp():
        try:
            with open(os.path.join(path, RESUME_NAME), encoding="utf-8") as fh:
                rec = json.load(fh)
            age = time.time() - os.path.getmtime(os.path.join(path, STATE_NAME))
        except (OSError, ValueError):
            continue
        if age < days * 86400:
            out.append((path, rec))
    return out


def sweep_temp(spare=()) -> int:
    """Remove what conversions that were cut off left behind, but for `spare`. Returns the bytes freed."""
    import re
    spare = {os.path.normcase(p) for p in spare}
    listed, temp, freed = track_temp(), tempfile.gettempdir(), 0
    try:
        found = [os.path.join(temp, n) for n in os.listdir(temp) if re.fullmatch(TEMP_NAMES, n)]
    except OSError:
        found = []
    for path in dict.fromkeys(listed + found):
        if not re.fullmatch(TEMP_NAMES, os.path.basename(path)) or os.path.normcase(path) in spare:
            continue
        if not os.path.lexists(path):
            if os.path.isdir(os.path.dirname(path)):       # gone; a drive that is away now stays on the list
                track_temp(path, add=False)
        elif abandoned(path, path in listed):
            size = temp_size(path)
            remove_temp(path, 5)
            freed += size - temp_size(path)
    return freed


def writes_direct(folder: Path) -> bool:
    """Whether an output for this folder is written there from the start. On a network drive it is: the output grows
    from front to back, so sending it while it is built saves a copy at the end. (copclib opens files by an
    ANSI name of at most 259 characters, so only when the path is plain ASCII and short enough. It opens the
    output after the reading, too late to find out.)"""
    name = os.path.join(os.path.abspath(folder), "copc_xxxxxxxx.copc.laz")
    return is_network(name) and name.isascii() and len(name) < 260


def check_output(dst: Path) -> None:
    """Make sure, before hours of work, that the output can be written under its name."""
    n = len(str(dst))
    try:
        dst.parent.mkdir(parents=True, exist_ok=True)
        if dst.exists():
            with open(dst, "r+b"):
                pass
        else:
            with open(dst, "xb"):
                pass
            os.unlink(dst)
    except PermissionError:
        raise OSError(f"{dst} can't be written. It is open in another program, or you may not write to that folder.") from None
    except OSError as exc:
        if os.name == "nt" and n >= 260:
            raise OSError(f"The path of the output has {n} characters, and Windows allows 259 here. Save to One folder with a "
                          "shorter path, or shorten the folder names.") from None
        raise OSError(f"{dst} can't be written: {exc.strerror or exc}") from None


def staging_dir(src: Path, dst: Path) -> str:
    """Write the output in the temp folder when it has room (fast local disk), otherwise next to
    the destination, so a huge output never fails just because C: is small."""
    if writes_direct(dst.parent):
        return str(dst.parent)
    try:
        est = src.stat().st_size * (1.3 if src.suffix.lower() == ".laz" else 0.6)
    except OSError:
        est = 0
    tmp = tempfile.gettempdir()
    try:
        if shutil.disk_usage(tmp).free > est * 1.5 + 2 * 1024**3:
            return tmp
    except OSError:
        pass
    return str(dst.parent)


def out_estimate(job) -> int:
    return int(job.size * (1.3 if job.src.suffix.lower() == ".laz" else 0.6))


def _drive(path: str) -> str:
    d = os.path.splitdrive(os.path.abspath(path))[0]
    return d.upper() if d else path


def same_drive(a: str, b: str) -> bool:
    """Whether a file can go from folder a to folder b by renaming it."""
    da, db = (os.path.splitdrive(os.path.abspath(x))[0].upper() for x in (a, b))
    if da or db:
        return da == db
    try:
        return os.stat(a).st_dev == os.stat(b).st_dev
    except OSError:
        return False


def _free(path: str) -> int | None:
    p = os.path.abspath(path)
    while p and not os.path.exists(p):
        parent = os.path.dirname(p)
        if parent == p:
            break
        p = parent
    try:
        return shutil.disk_usage(p).free
    except OSError:
        return None


# text from the worker -> plain words, for the log and for the stages without numbers
STAGES = (("plan", "Planning"), ("estimating", "Estimating how much is inside the AOI"), ("measuring", "Measuring the extent"),
          ("header bounds", "The extent in the header is wrong, reading again"), ("splitting", "Splitting dense areas"),
          ("building", "Building blocks"), ("low memory", "Low memory, retrying a block on its own"))


def cpu_times() -> tuple[float, float]:
    """(busy, all) processor time since the PC started."""
    try:
        if os.name == "nt":
            import ctypes
            idle, kernel, user = (ctypes.c_ulonglong() for _ in range(3))
            ctypes.windll.kernel32.GetSystemTimes(ctypes.byref(idle), ctypes.byref(kernel), ctypes.byref(user))
            return kernel.value + user.value - idle.value, kernel.value + user.value     # kernel includes idle
        with open("/proc/stat") as fh:
            t = [int(x) for x in fh.readline().split()[1:9]]
        return sum(t) - t[3] - t[4], sum(t)
    except Exception:
        return 0, 0


class Progress:
    """The steps of one conversion: how far each is, how fast it goes and how long it still takes. Fed with what the
    worker reports. `speeds` are those of earlier conversions on this PC, for the steps that are still to come."""
    KEEP_S = 60                     # samples kept to measure the speed
    OUT_BYTES = 12.5                # per point of an output, until one of this PC is known
    BUILD = 400_000                 # points per second and core, likewise (measured)
    SAVE = 100e6                    # bytes per second, likewise

    def __init__(self, points: int, size: int, speeds: dict, clip: bool, save: bool, src: str, out: str):
        self.points, self.size, self.speeds, self.clip = points, size, speeds, clip
        self.src, self.out = src, out   # kinds of drive
        self.order = ["read", "sort", "build"] + (["save"] if save else [])
        self.steps = {k: {"done": 0, "total": 0, "t0": None, "t1": None} for k in self.order}
        self.now, self.began = "", time.perf_counter()
        self.keep, self.rec, self.procs, self.disk = points, 0, 1, False
        self.kept = self.readers = self.most = 0
        self.trying, self.wait, self.finishing = False, None, False
        self.samples: deque = deque()
        self.hist: list[float] = []
        self.hist_dt, self.hist_t, self.hist_n = 1.0, 0.0, 0
        self.pct, self.left_s = 0.0, None
        self.base = 0.0                 # how far the run was before it was paused or cut off
        self.held = 0                   # bytes of temp files
        self.temp = "?"                 # kind of drive that holds the temp files
        self.wrote = None               # share of their time that the readers write temp files
        self.link = None                # bytes per second that the network gives, measured while reading from it

    def feed(self, m: dict, now: float | None = None) -> None:
        now = time.perf_counter() if now is None else now
        step = m["step"]
        if step == "plan":
            self.keep, self.rec, self.procs, self.disk = m["keep"], m["rec"], m["procs"], m["disk"]
            return
        if step == "finish":
            self.finishing = True
            step, m = "build", {"done": self.steps["build"]["total"], "total": self.steps["build"]["total"]}
        if step not in self.steps:                       # a copy that wasn't expected
            self.order.append(step)
            self.steps[step] = {"done": 0, "total": 0, "t0": None, "t1": None}
        if step != self.now:
            if self.now:
                self.steps[self.now]["t1"] = now
            self.now = step
            self.finishing = self.finishing and step == "build"
            self.steps[step]["t0"] = self.steps[step]["t0"] or now
            self.steps[step]["t1"] = None
            self.samples.clear()
            self.hist, self.hist_dt, self.hist_t, self.hist_n = [], 1.0, now, 0
            self.wait, self.wrote, self.trying = None, None, False
        st = self.steps[step]
        if m["done"] < st["done"]:                       # starts over
            self.samples.clear()
        st["done"], st["total"] = m["done"], m["total"]
        if step == "read":
            self.kept, self.readers, self.trying = m["kept"], m["readers"], bool(m.get("trying"))
            self.most = max(self.most, self.readers)
            if self.src == "network" and not self.trying:
                rate = self.rate(now)
                self.link = rate * self.size / max(1, self.points) if rate else self.link
        if m.get("wait") is not None:
            self.wait, self.wrote = m["wait"], m.get("wrote")
        self.held = m.get("temp") if m.get("temp") is not None else self.held
        if not self.samples or m["done"] != self.samples[-1][1] or now - self.samples[-1][0] > 1:
            self.samples.append((now, m["done"]))
        while self.samples and now - self.samples[0][0] > self.KEEP_S:
            self.samples.popleft()
        if now - self.hist_t >= self.hist_dt:            # the graph: at most 160 points, then every second one goes
            self.hist.append((m["done"] - self.hist_n) / (now - self.hist_t))
            self.hist_t, self.hist_n = now, m["done"]
            if len(self.hist) > 160:
                self.hist = [(a + b) / 2 for a, b in zip(self.hist[::2], self.hist[1::2])]
                self.hist_dt *= 2
        left = self.left(now)
        self.left_s = None if left is None else left
        gone = now - self.began
        share = st["done"] / st["total"] * 0.3 if left is None and step == "read" and st["total"] else 0
        self.pct = min(0.999, max(self.pct, self.base + (1 - self.base) * (share if left is None else gone / (gone + left))))

    def rate(self, now: float) -> float | None:
        """Points (or bytes) a second lately: over 15 s, or longer when little arrives."""
        if len(self.samples) < 2:
            return None
        last = self.samples[-1]
        for span in (6 if self.trying else 15, 60):
            first = next((x for x in self.samples if now - x[0] <= span), None)
            if first and last[1] > first[1] and now - first[0] >= 1.5:
                return (last[1] - first[1]) / (now - first[0])
        return None

    def keep_guess(self) -> float:
        r = self.steps["read"]
        return self.kept / r["done"] * r["total"] if r["done"] > 0.02 * max(1, r["total"]) else self.keep

    def step_left(self, k: str, now: float) -> float | None:
        """Seconds that step k still takes; None when that can't be said."""
        st = self.steps[k]
        if st["t1"] is not None or self.order.index(k) < self.order.index(self.now or "read"):
            return 0
        if k == self.now:
            if st["total"] and st["done"] >= st["total"]:
                return 0
            rate = None if self.trying else self.rate(now)
            guess = self.guess(k)
            if guess is not None and now - st["t0"] < 10:      # the first blocks say little about the speed
                return guess * (1 - st["done"] / st["total"]) if st["total"] else guess
            return None if not rate else (st["total"] - st["done"]) / rate
        return self.guess(k)

    def guess(self, k: str) -> float | None:
        """Seconds that a whole step will take, by the speed of earlier conversions."""
        write = self.keep_guess() * (self.speeds.get("bytes") or self.OUT_BYTES) / (
            self.out == "network" and self.link or self.speeds.get("save_" + self.out) or self.SAVE)
        if k == "build":
            speed = self.speeds.get("build" if self.disk else "build1") or self.BUILD * (self.procs if self.disk else 2.5)
            secs = self.keep_guess() / speed
            if self.disk and self.temp == "network" and self.link:
                secs = max(secs, (self.held or self.keep_guess() * self.rec) / self.link)
            return max(secs, write) if self.direct() else secs
        if k == "save":
            return write
        return None                                      # reading is measured; sorting is only known when it comes

    def left(self, now: float) -> float | None:
        now_left = self.step_left(self.now, now)
        if now_left is None:
            return None
        return now_left + sum(self.step_left(k, now) or 0 for k in self.order if k != self.now)

    def end(self, now: float | None = None) -> None:
        now = time.perf_counter() if now is None else now
        if self.now and self.steps[self.now]["t1"] is None:
            self.steps[self.now]["t1"] = now

    def took(self, k: str) -> float:
        st = self.steps.get(k)
        return st["t1"] - st["t0"] if st and st["t0"] is not None and st["t1"] is not None else 0.0

    def direct(self) -> bool:
        """The output goes to the network while it is built."""
        return "save" not in self.order and self.out == "network"

    def name(self, k: str) -> str:
        if k == "read" and self.clip:
            return "Read and clip"
        if k == "build" and self.direct():
            return "Build and save"
        return k.capitalize()

    def label(self) -> str:
        return "Finishing" if self.finishing else {"read": "Reading", "sort": "Sorting", "build": "Building", "save": "Saving"}.get(self.now, "")

    def view(self, full: bool) -> dict:
        now = time.perf_counter()
        rate = self.rate(now) if self.now else None
        st = self.steps.get(self.now)
        bytes_each = {"read": self.size / max(1, self.points), "save": 1}.get(self.now)
        gone = 0 if not self.samples else now - self.samples[-1][0]
        left = None if self.left_s is None else max(0, self.left_s - gone)
        d = {"label": self.label(), "left": left, "trying": self.trying, "rate": rate, "readers": self.readers, "wrote": self.wrote, "tempOn": self.temp, "base": self.base,
             "bytes": rate * bytes_each if rate and bytes_each else None, "step": self.now}
        if not full:
            return d
        at = self.order.index(self.now) if self.now else -1
        steps = []
        for i, k in enumerate(self.order):
            x = self.steps[k]
            state = "now" if i == at else "next" if i > at else "done" if x["t0"] is not None else "skip"
            more = self.step_left(k, now) if self.now else None
            steps.append({"k": k, "name": self.name(k), "state": state, "p": x["done"] / x["total"] if x["total"] else 0,
                          "left": more, "secs": self.took(k)})
        d.update(steps=steps, done=st["done"] if st else 0, total=st["total"] if st else 0, kept=self.kept, clip=self.clip,
                 read=self.steps["read"]["done"], temp=self.held if self.disk and self.now != "save" else 0,
                 peak=self.held / self.kept * self.keep_guess() if self.disk and self.kept else 0, wait=self.wait, src=self.src, out=self.out,
                 hist=[round(v * (bytes_each or 1)) for v in self.hist], histDt=self.hist_dt)
        return d


TOAST_PS = r"""
$ErrorActionPreference = 'Stop'
[Windows.UI.Notifications.ToastNotificationManager, Windows.UI.Notifications, ContentType = WindowsRuntime] > $null
[Windows.Data.Xml.Dom.XmlDocument, Windows.Data.Xml.Dom.XmlDocument, ContentType = WindowsRuntime] > $null
$e = [Security.SecurityElement]
$x = New-Object Windows.Data.Xml.Dom.XmlDocument
$x.LoadXml('<toast><visual><binding template="ToastGeneric"><text>' + $e::Escape($env:COPC_TITLE) +
           '</text><text>' + $e::Escape($env:COPC_BODY) + '</text></binding></visual></toast>')
$app = '{1AC14E77-02E7-4E5D-B744-2EB1AE5198B7}\WindowsPowerShell\v1.0\powershell.exe'
[Windows.UI.Notifications.ToastNotificationManager]::CreateToastNotifier($app).Show(
    [Windows.UI.Notifications.ToastNotification]::new($x))
"""
NOTIFY_MIN_S = 20                   # a shorter run needs no notification


def notify(title: str, body: str) -> None:
    """A Windows notification (from Raster Optimizer)."""
    if os.name != "nt":
        return
    try:
        subprocess.run(["powershell.exe", "-NoProfile", "-NonInteractive", "-ExecutionPolicy", "Bypass", "-Command", TOAST_PS],
                       env=dict(os.environ, COPC_TITLE=title, COPC_BODY=body), capture_output=True, timeout=30,
                       stdin=subprocess.DEVNULL, creationflags=CREATE_NO_WINDOW)
    except Exception:
        pass


def words_time(secs: float) -> str:
    m = round(secs / 60)
    return f"{secs:.0f} s" if secs < 90 else f"{m} min" if m < 90 else f"{m // 60} h {m % 60} min"


def words_bytes(n: float) -> str:
    for unit in ("B", "KB", "MB", "GB"):
        if n < 1024:
            break
        n /= 1024
    else:
        unit = "TB"
    return f"{n:.0f} {unit}" if n >= 100 or unit == "B" else f"{n:.1f} {unit}"


class Job:
    _seq = 0

    def __init__(self, src: Path):
        Job._seq += 1
        self.id = Job._seq
        self.src = src
        try:
            self.size = src.stat().st_size
        except OSError:
            self.size = 0
        self.info: dict | None = None
        self.status = "reading"       # reading, ready, queued, running, done, failed, cancelled, skipped, invalid
        self.detail = ""
        self.stage = ""
        self.pct = 0.0
        self.started = 0.0
        self.ended = 0.0
        self.dst: Path | None = None
        self.out_size = 0
        self.points_written = 0
        self.srs = ""
        self.log: list[tuple[float, str]] = []
        self.proc: subprocess.Popen | None = None
        self.temps: list[str] = []  # its temp folders, the first one holds the notes to go on from
        self.home = ""              # that folder, when the run was paused or cut off and can go on
        self.held = self.held_pct = 0      # the size of what is kept, and how far it was
        self.record: dict = {}
        self.cleaning = False       # has temp files, or is removing them
        self.prog: Progress | None = None
        self.times: list = []       # [step, seconds, speed] of a finished conversion
        self.cancel = threading.Event()
        self.pausing = self.keep = False
        self.run_id = 0
        self.crs: str | None = ""     # its horizontal system; None when only the conversion can read it
        self.aoi: dict | None = None  # what it was, or is being, clipped to
        self.pick = "auto"            # the AOI chosen for it: an id, "auto" for the one that touches it, "none" for no clipping
        self.missed = False           # skipped because no AOI was found for it
        self.recheck = False          # skipped, but the AOIs have changed since
        self.lies: dict = {}          # how it lies to each AOI, see Converter._lie
        self.empty: dict = {}         # AOIs that turned out to have none of its points

    def is_copc(self) -> bool:
        return bool(self.info and self.info["isCopc"]) or self.src.name.lower().endswith(".copc.laz")

    def elapsed(self) -> float:
        if not self.started:
            return 0.0
        return (self.ended or time.perf_counter()) - self.started

    def view(self, full: bool = False) -> dict:
        d = {"id": self.id, "path": str(self.src), "name": self.src.name, "folder": str(self.src.parent),
             "size": self.size, "info": self.info, "status": self.status, "detail": self.detail,
             "stage": self.stage, "pct": round(self.pct, 4), "elapsed": round(self.elapsed(), 1),
             "dst": str(self.dst) if self.dst else "", "outSize": self.out_size, "srs": self.srs, "run": self.run_id}
        d["pick"], d["missed"] = self.pick, self.missed and self.status == "skipped"
        if self.home:
            d["held"], d["heldPct"] = self.held or 1, round(self.held_pct, 4)
        if self.aoi and self.status == "done":
            d["aoi"], d["kept"] = self.aoi["name"], self.points_written
        if self.status == "running" and self.prog:
            d["prog"] = self.prog.view(full)
        if self.status == "done":
            d["times"] = self.times
        if full:
            d["log"] = [[round(t, 1), s] for t, s in self.log]
        return d


class Converter:
    """The queue. Files are read (header only) when added; Convert runs them, a few at a time."""

    def __init__(self):
        self.lock = threading.RLock()
        self.jobs: list[Job] = []
        self.settings = load_settings()
        self.active = False
        self.pausing = False
        self.shares: dict = {}       # (file, AOI, system) -> how much of the file the AOI keeps, about; None: being worked out
        self.sampler = ThreadPoolExecutor(max_workers=1)
        self.run = None              # {"id", "started", "ids"} of the current or last run
        self.summary = None          # result of the last finished run, for the page's toast
        self.run_seq = 0
        self.aois: list[dict] = []    # not kept between sessions, so a later conversion is never clipped by surprise
        self.aoi_seq = 0
        self.cpu, self._cpu = 0.0, (0, 0, 0.0)  # how busy the processor is, 0 to 1
        self.freed = 0               # bytes of old temp files removed at the start, for the page's toast
        self.readers = ThreadPoolExecutor(max_workers=4)
        threading.Thread(target=self._loop, daemon=True).start()

    def sweep(self) -> None:
        """At the start: runs that can go on come back in the queue, and other old temp files go."""
        spare = []
        for home, rec in held_runs(float(self.settings.get("keepDays") or 14)):
            files = run_files(home)
            spare += files
            src = Path(rec.get("src") or "")
            try:
                if not src.is_file() or not abandoned(home, False) and os.path.exists(os.path.join(home, LOCK_NAME)):
                    continue                # its drive is away, or another window is at it
            except OSError:
                continue
            job = Job(src)
            job.home, job.record, job.held_pct = home, rec, rec.get("pct") or 0
            job.held = sum(temp_size(p) for p in files)
            job.srs, job.dst, job.aoi, job.log = rec.get("srs") or "", Path(rec["dst"]), rec.get("aoi"), [tuple(x) for x in rec.get("log") or []]
            with self.lock:
                self.jobs.append(job)
            self.readers.submit(self._read, job)
        self.freed = sweep_temp(spare)

    def _hold(self, job: Job) -> bool:
        """Keep what a run has done so far. False when there is nothing to go on from."""
        home = job.temps[0] if job.temps else ""
        if not home or not os.path.isfile(os.path.join(home, STATE_NAME)):
            return False
        try:
            job.record.update(pct=job.pct, log=job.log)
            with open(os.path.join(home, RESUME_NAME), "w", encoding="utf-8") as fh:
                json.dump(job.record, fh)
        except OSError:
            return False
        files = run_files(home)
        for p in files:
            track_temp(p)
        job.home, job.held_pct, job.held = home, job.pct, sum(temp_size(p) for p in files)
        return True

    def _let_go(self, job: Job) -> None:
        """Remove what was kept of a run, in the background."""
        home, job.home, job.held, job.record = job.home, "", 0, {}
        if home:
            job.cleaning = True

            def work():
                for p in reversed(run_files(home)):
                    remove_temp(p)
                job.cleaning = False
            threading.Thread(target=work, daemon=True).start()

    def discard(self, jid: int) -> None:
        with self.lock:
            for j in self.jobs:
                if j.id == jid and j.home and j.status != "running":
                    self._let_go(j)
                    j.aoi, j.dst = None, None
                    self._admit(j)

    def pause(self) -> None:
        """Finish the pieces in hand, note everything and stop. Files that have nothing to go on from yet start over."""
        with self.lock:
            if not self.active or self.pausing:
                return
            self.pausing = True
            for j in self.jobs:
                if j.recheck:
                    self._admit(j)
                if j.status == "queued":
                    j.status = "paused" if j.home else "ready"
                elif j.status == "running":
                    self._pause(j)

    def _pause(self, job: Job) -> None:
        job.pausing = True
        home = job.temps[0] if job.temps else ""
        if job.prog and job.prog.now == "save":
            return                              # it is as good as done
        if home:
            try:
                patient(lambda: open(os.path.join(home, PAUSE_NAME), "w").close())
                self._note(job, "Pausing")
                return
            except OSError:
                pass
        self._cancel(job)

    # ---- adding --------------------------------------------------------------------------------
    def add(self, paths: list[str]) -> dict:
        found, aois, ignored = [], [], 0
        for raw in paths:
            p = Path(str(raw).strip().strip('"'))
            if p.suffix.lower() in AOI_EXTS and p.exists():
                aois.append(str(p.resolve()))
            elif p.is_dir():
                for root, _dirs, files in os.walk(p):
                    for f in sorted(files):
                        q = Path(root) / f
                        if is_cloud(q):
                            found.append(q)
            elif p.is_file():
                if is_cloud(p):
                    found.append(p)
                else:
                    ignored += 1
        added, dupes = [], 0
        with self.lock:
            have = {os.path.normcase(str(j.src)) for j in self.jobs}
            for p in found:
                key = os.path.normcase(str(p.resolve()))
                if key in have:
                    dupes += 1
                    continue
                have.add(key)
                job = Job(p.resolve())
                self.jobs.append(job)
                added.append(job)
        for job in added:
            self.readers.submit(self._read, job)
        if found:                     # a .json next to point clouds is more likely their metadata
            ignored += sum(a.lower().endswith(".json") for a in aois)
            aois = [a for a in aois if not a.lower().endswith(".json")]
        # AOIs among them are handed back, for the window to add; the rest are then their .dbf, .prj and so on
        return {"added": len(added), "dupes": dupes, "ignored": 0 if aois else ignored, "ids": [j.id for j in added],
                "aois": aois}

    def _read(self, job: Job) -> None:
        try:
            info = read_info(job.src)
        except Exception as exc:
            with self.lock:
                job.status, job.detail = "invalid", f"Cannot read this file: {exc}"
            return
        with self.lock:
            wkt, code = info.pop("wkt"), info["epsg"]
            job.crs = flat_crs(wkt) if wkt else "EPSG:" + code if code else None if info["hasCrs"] else ""
            job.info = info
            if job.status == "reading":
                self._admit(job)

    def _admit(self, job: Job) -> None:
        """Put a file in line, unless there is nothing to do for it. Clipping is the one thing left to do to a COPC file."""
        job.recheck = False
        if job.home:
            job.status, job.detail = ("queued" if self.active and not self.pausing else "paused"), ""
        elif job.is_copc() and (not self.aois or job.pick == "none"):
            job.status, job.detail = "skipped", "Already a COPC file"
        elif job.info["points"] == 0:
            job.status, job.detail = "invalid", "The file has no points"
        else:
            job.status, job.detail = ("queued" if self.active else "ready"), ""
        job.pct, job.stage = 0.0, ""

    # ---- clip to AOI ---------------------------------------------------------------------------------
    def add_aoi(self, path: str, layer: str | None = None, aid: int | None = None) -> dict:
        """Read an AOI file and put it in the list, or read number `aid` of the list again, for another layer or
        because it was edited. One that can't be read stays, with its error, and holds up Convert: converting
        everything instead would not be what was asked for."""
        path = os.path.normpath(str(path).strip().strip('"'))
        with self.lock:
            self.aoi_seq += 1
            seq = self.aoi_seq
            at = next((i for i, a in enumerate(self.aois) if a["id"] == aid or aid is None
                       and os.path.normcase(a["path"]) == os.path.normcase(path)), None)
            old = None if at is None else self.aois[at]
            base = {"id": old["id"] if old else seq, "path": path, "name": os.path.basename(path), "layer": layer or "",
                    "asked": layer, "seq": seq, "layers": old["layers"] if old else [], "stamp": file_stamp(path), "placed": {}}
            if old and aid is not None:
                self.aois[at] = {**base, "busy": True}
            else:                        # the last one added goes first where several touch a file
                self.aois = [a for a in self.aois if a is not old] + [{**base, "busy": True}]
        try:
            aoi = {**base, **read_aoi(path, layer)}
        except Exception as exc:
            aoi = {**base, "error": str(exc) or type(exc).__name__}
        with self.lock:
            for i, a in enumerate(self.aois):
                if a["seq"] == seq:      # not removed or read again meanwhile
                    self.aois[i] = aoi
                    self._aois_changed()
        return {"id": base["id"], "aois": self.aoi_views()}

    def remove_aoi(self, aid: int) -> dict:
        with self.lock:
            left = [a for a in self.aois if a["id"] != aid]
            if self.active and not left and any(j.status in ("queued", "reading") and j.pick != "none" for j in self.jobs):
                return {"error": "Files are waiting to be clipped to it. Add the other AOI first, then remove this one: "
                                 "without an AOI they would be converted whole."}
            self.aois = left
            for j in self.jobs:
                if j.pick == aid:
                    j.pick = "auto"
            self._aois_changed()
        return {"aois": self.aoi_views()}

    def choose_aoi(self, ids: list, pick) -> dict:
        """Clip these files to one AOI of the list, to the one that touches them ("auto"), or not at all ("none")."""
        with self.lock:
            if pick not in ("auto", "none") and not any(a["id"] == pick for a in self.aois):
                return {"error": "That AOI is no longer in the list."}
            for j in self.jobs:
                if j.id not in ids or j.status == "running" or not j.info or j.home:
                    continue
                j.pick = pick
                if j.status == "failed" or j.status == "skipped" and (j.missed or j.is_copc()) \
                        or j.is_copc() and j.status in ("ready", "queued", "cancelled"):
                    self._admit(j)
        return {"ok": True}

    def _aois_changed(self) -> None:
        """Files whose place in the queue depends on the AOIs: COPC files, and those that no AOI was found for.
        In a run these only join it when an AOI fits them now, see _loop."""
        for j in self.jobs:
            if j.info and (j.status == "skipped" and j.missed
                           or j.is_copc() and j.status in ("ready", "failed", "cancelled", "skipped")):
                if not self.active:
                    self._admit(j)
                elif j.status == "skipped":
                    j.recheck = True

    def _check_aois(self) -> str:
        """Before a run: read AOIs again that were edited since, and say why one can't be used, if so."""
        for a in list(self.aois):
            if not a.get("busy") and file_stamp(a["path"]) not in (None, a["stamp"]):
                self.add_aoi(a["path"], a["asked"] if a.get("error") else a["layer"], a["id"])
        for a in self.aois:
            if a.get("busy"):
                return "The AOI is still being read. Try again in a moment."
            if a.get("error"):
                return f"{a['name']} can't be used. Remove it from the AOIs, or choose another file."
        return ""

    def aoi_views(self) -> list[dict]:
        keys = ("id", "path", "name", "layer", "layers", "busy", "error", "count", "area", "epsg", "crsName", "warn")
        return [{k: a.get(k) for k in keys} for a in self.aois]

    def srs_for(self, job: Job) -> str:
        """The coordinate system set in the window, if it applies to this file."""
        crs = (self.settings.get("crs") or "").strip()
        if crs.isdigit():
            crs = "EPSG:" + crs
        return crs if crs and (self.settings.get("crsAll") or not (job.info or {}).get("hasCrs")) else ""

    def _lie(self, job: Job, a: dict) -> tuple[str, str]:
        """How a file lies to an AOI, going by the extent in its header: "in", "out", "part", or "misfit" when their
        coordinates can't be compared. "wait" while that is being worked out, "" if only converting can tell."""
        srs = self.srs_for(job)
        if (a["seq"], srs) in job.empty:
            return "out", job.empty[a["seq"], srs]
        crs = srs or job.crs
        if crs is None or not usable_box(job.info["mins"], job.info["maxs"]):
            return "", ""
        if crs not in a["placed"]:
            a["placed"][crs] = None
            self.readers.submit(self._place, a, crs)
        area = a["placed"][crs]
        if area is None:
            return "wait", ""
        key = (a["seq"], crs)
        if key not in job.lies:
            job.lies[key] = ("misfit", area) if isinstance(area, str) else compare_aoi(a, area, crs, job.info["mins"], job.info["maxs"])
        return job.lies[key]

    def _aoi_for(self, job: Job, pick=None) -> dict:
        """What to do with a file. "do" is "clip" (to "aoi", which it lies "where" to), "whole", "none" (no AOI has any
        of it), "ask" (it can't be told which one is meant) or "wait"; "why" explains, "touch" counts AOIs that touch it."""
        pick = pick or job.pick
        out = {"do": "whole", "aoi": None, "where": "", "why": "", "touch": 0}
        if pick == "none" or not self.aois:
            return out
        own = [a for a in self.aois if a["id"] == pick]
        among = own or self.aois
        if any(a.get("busy") for a in among):
            return {**out, "do": "wait"}
        lies = [(a, *self._lie(job, a)) for a in reversed(among) if "polygons" in a]
        if not lies:
            return {**out, "do": "ask", "why": among[-1]["name"] + " can't be read"}
        if any(where == "wait" for _, where, _ in lies):
            return {**out, "do": "wait"}
        hits = [x for x in lies if x[1] in ("in", "part")]
        maybe = [x for x in lies if x[1] != "out"]
        if hits or len(lies) == 1 and maybe:            # with a single one, the conversion finds out
            aoi, where, why = (hits or maybe)[0]
            return {"do": "clip", "aoi": aoi, "where": where, "why": why, "touch": len(hits)}
        if maybe:
            return {**out, "do": "ask", "why": "It can't be told which AOI is for this file. Choose one"}
        return {**out, "do": "none", "why": lies[0][2] if len(self.aois) == 1 else own[0]["name"] + " doesn't touch this file"
                if own else "None of the AOIs touches this file"}

    def clip_view(self, job: Job) -> dict:
        """The same for the page."""
        if not job.info or not self.aois:
            return {}
        if job.status == "running":
            return {"clipAoi": job.aoi["name"] if job.aoi else ""}
        if job.home:                             # it goes on as it began
            return {"clipAoi": job.aoi["name"] if job.aoi else "", "fixed": True}
        out = {}
        if job.status in ("ready", "queued", "failed", "cancelled"):
            f = self._aoi_for(job)
            out = {"clip": {"clip": f["where"], "none": "out", "ask": "ask"}.get(f["do"], ""), "clipWhy": f["why"], "touch": f["touch"]}
            if f["aoi"]:
                out.update(clipAoi=f["aoi"]["name"], clipId=f["aoi"]["id"])
        auto = self._aoi_for(job, "auto")
        return {**out, "autoAoi": auto["aoi"]["name"] if auto["aoi"] else ""}

    @staticmethod
    def _place(aoi: dict, crs: str) -> None:
        try:
            aoi["placed"][crs] = place_aoi(aoi, crs)
        except Exception as exc:
            aoi["placed"][crs] = str(exc) or type(exc).__name__

    # ---- output names ----------------------------------------------------------------------------
    def _dst_for(self, job: Job, taken: set, clipped: bool) -> tuple[Path | None, str]:
        s = self.settings
        folder = Path(s["outFolder"]) if s["outMode"] == "folder" and s["outFolder"] else job.src.parent
        dst = folder / copc_name(job.src, clipped=clipped)
        if os.path.normcase(str(dst)) in taken or (dst.exists() and s["exists"] == "rename"):
            stem = dst.name[: -len(".copc.laz")]
            n = 2
            while True:
                cand = folder / f"{stem} ({n}).copc.laz"
                if not cand.exists() and os.path.normcase(str(cand)) not in taken:
                    dst = cand
                    break
                n += 1
        elif dst.exists() and s["exists"] == "skip":
            return None, "An output file with this name already exists"
        return dst, ""

    def preview_dst(self, job: Job) -> dict:
        """What Convert would write for a waiting file (shown in the table and details)."""
        if job.status not in ("ready", "queued", "cancelled", "failed") or not job.info:
            return {}
        s = self.settings
        folder = Path(s["outFolder"]) if s["outMode"] == "folder" and s["outFolder"] else job.src.parent
        dst = folder / copc_name(job.src, clipped=bool(self.aois) and job.pick != "none")
        return {"planned": str(dst), "exists": dst.exists()}

    # ---- running -----------------------------------------------------------------------------------
    def start(self) -> dict:
        problem = self._check_aois()
        if problem:
            return {"error": problem}
        with self.lock:
            if self.settings["outMode"] == "folder" and not self.settings["outFolder"]:
                return {"error": "Choose the output folder first."}
            if self.pausing:
                return {"error": "Still pausing. Try again in a moment."}
            todo = [j for j in self.jobs if j.status in ("ready", "failed", "cancelled", "paused")]
            if not todo and not any(j.status in ("reading", "queued") for j in self.jobs):
                return {"error": "Nothing to convert."}
            for j in todo:
                j.status, j.detail, j.pct, j.stage = "queued", "", 0.0, ""
            self.active = True
            self.run_seq += 1
            self.run = {"id": self.run_seq, "started": time.time()}
            self.summary = None
        return {"ok": True}

    def stop(self) -> None:
        with self.lock:
            self.active = self.pausing = False
            for j in self.jobs:
                if j.recheck:
                    self._admit(j)
                if j.status == "queued":
                    j.status = "paused" if j.home else "ready"
                elif j.status == "running":
                    j.pausing = False
                    self._cancel(j)

    def _cancel(self, job: Job) -> None:
        job.cancel.set()
        p = job.proc
        if p is not None:
            threading.Thread(target=kill_tree, args=(p,), daemon=True).start()

    def cancel(self, jid: int) -> None:
        with self.lock:
            for j in self.jobs:
                if j.id == jid:
                    if j.status == "running":
                        self._cancel(j)
                    elif j.status == "queued":
                        j.status = "paused" if j.home else "ready"

    def retry(self, jid: int) -> None:
        with self.lock:
            for j in self.jobs:
                if j.id == jid and j.status in ("failed", "cancelled", "done", "skipped"):
                    self._admit(j)
                    if not j.home:
                        j.dst = None
                    j.out_size = 0

    def remove(self, ids: list[int]) -> None:
        ids = set(ids)
        with self.lock:
            for j in self.jobs:
                if j.id in ids and j.status != "running" and j.home:
                    self._let_go(j)
            self.jobs = [j for j in self.jobs if j.id not in ids or j.status == "running"]

    def clear(self, which: str) -> None:
        with self.lock:
            if which == "finished":
                self.jobs = [j for j in self.jobs if j.status not in ("done", "skipped")]
            else:
                self.jobs = [j for j in self.jobs if j.status == "running" or j.home]      # those only by hand

    def _loop(self) -> None:
        while True:
            time.sleep(0.2)
            with self.lock:
                if not self.active:
                    continue
                for j in self.jobs:
                    if j.recheck:                # was skipped, and the AOIs have changed: does one fit it now?
                        clip = self._aoi_for(j)
                        if clip["do"] != "wait":
                            j.recheck = False
                            if clip["do"] == "clip":
                                self._admit(j)
                            elif j.missed and clip["why"]:
                                j.detail = clip["why"]
                running = [j for j in self.jobs if j.status == "running"]
                if self.pausing:
                    if not running:
                        self._finish_run()
                    continue
                queued = [j for j in self.jobs if j.status == "queued"]
                reading = any(j.status == "reading" or j.recheck for j in self.jobs)
                if not running and not queued and not reading:
                    self._finish_run()
                    continue
                limit = max(1, min(4, int(self.settings.get("parallel") or MAX_WORKERS)))
                taken = {os.path.normcase(str(j.dst)) for j in self.jobs if j.dst and j.status == "running"}
                for job in queued:
                    if len(running) >= limit:
                        break
                    clip = self._aoi_for(job) if not job.home else {"do": "clip", "aoi": job.aoi, "why": ""}
                    if clip["do"] == "wait":
                        continue
                    job.run_id = self.run_seq
                    dst, why = None, clip["why"]
                    job.missed = clip["do"] in ("none", "ask")
                    if clip["do"] == "whole" and job.is_copc():
                        why = "Already a COPC file"
                    elif job.home:
                        dst = job.dst
                    elif not job.missed:
                        dst, why = self._dst_for(job, taken, bool(clip["aoi"]))
                    if dst is None:
                        job.status, job.detail, job.dst, job.log = "skipped", why, None, []
                        continue
                    job.dst = dst
                    taken.add(os.path.normcase(str(dst)))
                    if not job.home:
                        job.srs, job.aoi, job.log = self.srs_for(job), clip["aoi"], []
                    job.status, job.detail, job.pct, job.stage, job.pausing = "running", "", job.held_pct if job.home else 0.0, "Starting", False
                    job.cancel.clear()
                    job.out_size, job.ended = 0, 0.0
                    job.prog, job.times = None, []
                    job.started = time.perf_counter()
                    running.append(job)
                    concurrent = min(limit, len(running) + sum(j.status == "queued" for j in queued))
                    threading.Thread(target=self._convert, args=(job, concurrent), daemon=True).start()

    def _finish_run(self) -> None:
        self.active = self.pausing = False
        started = (self.run or {}).get("started", time.time())
        jobs = [j for j in self.jobs if j.run_id == self.run_seq]
        self.summary = {"id": self.run_seq, "secs": round(time.time() - started, 1),
                        "done": sum(j.status == "done" for j in jobs),
                        "failed": sum(j.status == "failed" for j in jobs),
                        "cancelled": sum(j.status == "cancelled" for j in jobs),
                        "skipped": sum(j.status == "skipped" for j in jobs),
                        "paused": sum(j.status == "paused" for j in jobs),
                        "folders": sorted({str(j.dst.parent) for j in jobs if j.status == "done" and j.dst})}
        m = self.summary
        if self.settings.get("notify") and m["secs"] >= NOTIFY_MIN_S and (m["done"] or m["failed"]) and not m["paused"]:
            done = [j for j in jobs if j.status == "done"]
            text = f"{m['done']} {'file' if m['done'] == 1 else 'files'} converted in {words_time(m['secs'])}"
            if len(done) == 1:
                text = f"{done[0].dst.name}, {words_bytes(done[0].out_size)}, in {words_time(m['secs'])}"
            if m["failed"]:
                text += f". {m['failed']} failed"
            threading.Thread(target=notify, args=("COPC Converter is done" if not m["failed"] else "COPC Converter: not all files worked",
                                                  text), daemon=True).start()

    def _note(self, job: Job, text: str) -> None:
        job.log.append((round(job.elapsed(), 1), text))

    def _save(self, job: Job, tmp: Path, prog: Progress) -> None:
        """Give the finished file its name. From another drive it is copied first, under its temp name."""
        if same_drive(str(tmp.parent), str(job.dst.parent)):
            try:
                os.replace(tmp, job.dst)
                return
            except OSError as exc:
                if exc.errno != errno.EXDEV:       # a folder can lead to another drive under the same letter
                    raise
        part, total, done = job.dst.parent / tmp.name, tmp.stat().st_size, 0
        track_temp(str(part))
        self._note(job, "Saving")
        try:
            last = 0.0
            with open(tmp, "rb") as src, open(part, "wb", buffering=0) as dst:
                while True:
                    now = time.perf_counter()
                    if now - last > 0.4:
                        last = now
                        with self.lock:
                            prog.feed({"step": "save", "done": done, "total": total})
                            job.stage, job.pct = prog.label(), prog.pct
                    block = src.read(8 << 20)
                    if not block:
                        break
                    if job.cancel.is_set():
                        raise Cancelled
                    dst.write(block)
                    done += len(block)
            shutil.copystat(tmp, part)
            os.replace(part, job.dst)
        finally:
            remove_temp(str(part))

    def share_of(self, job: Job, aoi: dict) -> float | None:
        """About how much of a file an AOI keeps; None while a look at the file is under way."""
        if job.info["points"] <= SMALL_FILE_POINTS:
            return 1.0
        srs = self.srs_for(job)
        key = (job.id, aoi["seq"], srs)
        if key not in self.shares:
            self.shares[key] = None

            def look():
                name, share = "", 1.0
                try:
                    if any(a["seq"] == aoi["seq"] for a in self.aois) and job in self.jobs:
                        fd, name = tempfile.mkstemp(prefix="copc_aoi_", suffix=".json")
                        with os.fdopen(fd, "w", encoding="utf-8") as fh:
                            json.dump({k: aoi[k] for k in ("polygons", "wkt", "epsg")}, fh)
                        here = os.path.join(sys.prefix, *(("Library", "bin") if os.name == "nt" else ("bin",)))
                        r = subprocess.run([sys.executable, os.path.abspath(__file__), "--share", str(job.src), srs, name], text=True, timeout=300,
                                           capture_output=True, stdin=subprocess.DEVNULL, creationflags=CREATE_NO_WINDOW, env=gdal_env(here))
                        share = float(r.stdout.split()[-1])
                except Exception:
                    pass
                finally:
                    if name:
                        remove_temp(name, 2)
                self.shares[key] = share
            self.sampler.submit(look)
        return self.shares[key]

    def _learn(self, job: Job, prog: Progress) -> None:
        """Note how long each step took, and remember this PC's speeds for the time left of the next conversion."""
        speeds = dict(self.settings.get("speeds") or {})
        sizes = {"read": job.size, "sort": prog.steps["sort"]["total"], "build": job.points_written,
                 "save": prog.steps["save"]["total"] if "save" in prog.steps else 0}
        job.times = []
        for k in prog.order:
            secs = prog.took(k)
            if prog.steps[k]["t0"] is None:
                continue
            speed = sizes[k] / max(secs, 0.01)
            job.times.append([prog.name(k), round(secs, 1), round(speed) if k in ("read", "save") else None])
            key = "save_" + prog.out if k == "save" else "build" if prog.disk else "build1"
            if k == "build" and prog.direct():           # that is how fast the network took it
                key, speed = "save_network", job.dst.stat().st_size / max(secs, 0.01)
            if k in ("build", "save") and secs >= 3 and not prog.base:
                old = speeds.get(key)
                speeds[key] = round(speed if not old else (speed + old) / 2)
        try:
            speeds["bytes"] = round(job.dst.stat().st_size / max(1, job.points_written), 2)
        except OSError:
            pass
        self.settings["speeds"] = speeds
        save_settings(self.settings)
        t = {n: (secs, speed) for n, secs, speed in job.times}
        self._note(job, ", ".join(f"{n} {words_time(secs)}" + (f" ({words_bytes(speed)}/s)" if speed and secs >= 1 else "")
                                  for n, (secs, speed) in t.items()))

    def _reserved(self, job: Job) -> int:
        """Room that the other files being converted right now may need, at most."""
        with self.lock:
            return sum(int(j.info["points"] * TEMP_BYTES_PER_POINT / TEMP_ZIP) + (0 if j.dst and writes_direct(j.dst.parent) else out_estimate(j))
                       for j in self.jobs if j is not job and j.status == "running" and j.info)

    def _convert(self, job: Job, concurrent: int) -> None:
        tmp, ended = None, ""               # ended: "paused", or "held" when it failed and can go on
        home, job.temps = job.home, []
        aoi_file = empty = ""
        err_lines: list[str] = []
        try:
            check_output(job.dst)
            stage_in = staging_dir(job.src, job.dst)
            prog = job.prog = Progress(job.info["points"], job.size, dict(self.settings.get("speeds") or {}), bool(job.aoi),
                                       not same_drive(stage_in, str(job.dst.parent)), drive_kind(str(job.src)),
                                       drive_kind(str(job.dst.parent)))
            fd, tmp_name = tempfile.mkstemp(prefix="copc_", suffix=".copc.laz", dir=stage_in)
            os.close(fd)
            os.unlink(tmp_name)
            tmp = Path(tmp_name)
            job.cleaning = True
            track_temp(tmp_name)
            if job.srs:
                self._note(job, f"Coordinate system set to {job.srs}")
            args = [sys.executable, os.path.abspath(__file__), "--worker", str(job.src), str(tmp), job.srs]
            if home:
                prog.base = prog.pct = min(0.99, job.held_pct)
                leave = job.record.get("leaveOut")
                for name in (RESUME_NAME, PAUSE_NAME):          # until it is kept again, this is a run like any other
                    if os.path.exists(os.path.join(home, name)) and name == PAUSE_NAME:
                        os.unlink(os.path.join(home, name))
            else:
                leave = bool(self.settings.get("leaveOut"))
                job.record = {"src": str(job.src), "dst": str(job.dst), "srs": job.srs, "leaveOut": leave,
                              "aoi": job.aoi and {k: job.aoi.get(k) for k in ("name", "polygons", "wkt", "epsg", "seq")}}
            if job.aoi:
                if not home:
                    self._note(job, "Clipping to " + job.aoi["name"])
                fd, aoi_file = tempfile.mkstemp(prefix="copc_aoi_", suffix=".json")
                with os.fdopen(fd, "w", encoding="utf-8") as fh:
                    json.dump({k: job.aoi[k] for k in ("polygons", "wkt", "epsg")}, fh)
            args += [aoi_file, home]
            here = os.path.join(sys.prefix, *(("Library", "bin") if os.name == "nt" else ("bin",)))
            job.proc = subprocess.Popen(
                args, env={**gdal_env(here), "COPC_CONCURRENT_JOBS": str(concurrent), "COPC_TEMP_RESERVED": str(self._reserved(job)),
                           "COPC_LEAVE_OUT": "1" if leave else "", "COPC_TEMP_MORE": "1" if self.settings.get("moreDrives") else "0"},
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, stdin=subprocess.DEVNULL,
                creationflags=CREATE_NO_WINDOW, text=True, bufsize=1)
            proc = job.proc
            if job.cancel.is_set():
                kill_tree(proc)
            th = threading.Thread(target=lambda: err_lines.extend(proc.stderr.read().splitlines()), daemon=True)
            th.start()
            for line in proc.stdout:
                line = line.strip()
                if line.startswith("PROG "):
                    with self.lock:
                        before = prog.now
                        prog.feed(json.loads(line[5:]))
                        job.stage, job.pct = prog.label() or job.stage, prog.pct
                        if prog.now != before:
                            self._note(job, prog.label())
                elif line.startswith("READERS "):
                    n = int(line[8:])
                    self._note(job, "One reader is the fastest here" if n == 1 else f"{n} readers at once are the fastest here")
                elif line.startswith("STAGE "):
                    raw = line[6:]
                    if raw.startswith("plan:"):
                        self._note(job, "Plan: " + raw[5:].strip())
                    else:
                        label = next((w for k, w in STAGES if raw.startswith(k)), raw)
                        self._note(job, label if label != "Building blocks" else raw[:1].upper() + raw[1:])
                        if not prog.now:
                            job.stage = label
                elif line.startswith("BUCKETS "):
                    path = line[8:]
                    if not job.temps:
                        prog.temp = drive_kind(path)
                        try:                     # from here on it can go on after a crash of this window too
                            with open(os.path.join(path, RESUME_NAME), "w", encoding="utf-8") as fh:
                                json.dump({**job.record, "log": job.log}, fh)
                        except OSError:
                            pass
                    job.temps.append(path)
                    track_temp(path)
                    if not home:
                        self._note(job, ("Temp files in " if len(job.temps) == 1 else "More of them, when that is full, in ") + path)
                    if job.pausing and len(job.temps) == 1:
                        self._pause(job)
                elif line.startswith("RESUMED "):
                    self._note(job, "Going on with " + {"read": "Reading", "sort": "Sorting", "build": "Building"}.get(line[8:], line[8:]))
                elif line == "FRESH":
                    self._note(job, "What was kept can't be used, because the file or the settings changed. Starting over.")
                    job.temps, job.home, home, prog.base, prog.pct = [], "", "", 0.0, 0.0
                elif line == "PAUSED":
                    ended = "paused"
                elif line.startswith("NODES "):
                    n, out, whole, edge = map(int, line.split()[1:])
                    self._note(job, f"Clipping it as it is: of {n:,} blocks, {out:,} are outside, {whole:,} go over unchanged and {edge:,} are cut")
                elif line.startswith("DONE "):
                    job.points_written = int(line.split()[1])
                elif line.startswith("EMPTY "):
                    empty = line[6:]
            proc.wait()
            th.join(timeout=2)
            if job.cancel.is_set():
                with self.lock:
                    if job.keep and self._hold(job):         # the window closes: the next one can go on
                        ended = "paused"
                    job.home = job.home if ended else ""
                    job.status, job.detail = ("paused", "") if ended else ("ready", "") if job.pausing else ("cancelled", "Stopped")
                return
            if ended:
                if not self._hold(job):
                    raise OSError("The notes to go on from couldn't be saved.")
                self._note(job, "Paused")
                with self.lock:
                    job.status, job.detail, job.stage = "paused", "", ""
                return
            if empty and proc.returncode == 0:
                with self.lock:
                    job.status, job.detail, job.missed, job.dst = "skipped", empty, True, None
                    if job.aoi:
                        job.empty[job.aoi["seq"], job.srs] = empty
                    self._note(job, empty)
                return
            if proc.returncode != 0 or not tmp.is_file():
                tail = [l for l in err_lines if l.strip()]
                with self.lock:
                    job.status = "failed"
                    job.detail = tail[-1] if tail else f"The worker stopped with code {proc.returncode}"
                for l in tail[-12:]:
                    self._note(job, l)
                if self._hold(job):
                    ended = "held"
                    self._note(job, "What was done so far is kept. Convert goes on from there.")
                return
            try:
                self._save(job, tmp, prog)
            except Cancelled:
                with self.lock:
                    job.status, job.detail = "cancelled", "Stopped"
                return
            except Exception as exc:        # hours of work: keep it, wherever it is
                why = f"The COPC file is finished, but it couldn't be saved as {job.dst}: {getattr(exc, 'strerror', None) or exc}."
                kept = tmp.with_name(job.dst.name)
                if kept == job.dst or kept.exists():
                    kept = tmp.with_name(job.dst.name[:-len(".copc.laz")] + time.strftime(" %H%M%S.copc.laz"))
                try:
                    os.replace(tmp, kept)
                except OSError:
                    kept = tmp
                    track_temp(str(tmp), add=False)
                    tmp = None
                job.dst, job.detail = kept, f"{why} It is kept here: {kept}"
                self._note(job, job.detail)
            prog.end()
            with self.lock:
                self._learn(job, prog)
                job.out_size = job.dst.stat().st_size
                job.status, job.pct, job.stage = "done", 1.0, ""
                if job.aoi:
                    self._note(job, f"Kept {job.points_written:,} of {job.info['points']:,} points")
                self._note(job, "Written to " + str(job.dst))
        except Exception as exc:
            with self.lock:
                job.status, job.detail = "failed", str(exc) or type(exc).__name__
        finally:
            job.ended = time.perf_counter()
            job.proc = None
            if ended:
                tmp = None
            if tmp is not None and not remove_temp(str(tmp)):
                self._note(job, f"{tmp} is still locked. It goes when COPC Converter starts the next time.")
            if aoi_file:
                try:
                    os.unlink(aoi_file)
                except OSError:
                    pass
            if job.temps and not ended:
                files = list(dict.fromkeys(job.temps + [p for p in run_files(job.temps[0]) if p != str(job.dst)]))
                gone = all([remove_temp(p) for p in reversed(files)])       # the notes go last
                self._note(job, "Temp files removed" if gone else
                           "Some temp files are still locked. They go when COPC Converter starts the next time.")
            if not ended:
                job.home, job.held, job.record = "", 0, {}
            job.temps = []
            job.cleaning = False

    def busy(self) -> bool:
        return self.active or any(j.status == "running" or j.cleaning for j in list(self.jobs))

    def shutdown(self) -> None:
        with self.lock:
            self.active = False
            running = [j for j in self.jobs if j.status == "running"]
            for j in running:
                j.keep = True
                j.cancel.set()
        for j in running:
            if j.proc is not None:
                kill_tree(j.proc)
        deadline = time.time() + 45      # each job removes its own temp files; what is left goes at the next start
        while time.time() < deadline and any(j.proc is not None or j.cleaning for j in running):
            time.sleep(0.1)

    # ---- what the page shows ---------------------------------------------------------------------
    def disk(self) -> list[dict]:
        """Free space per drive against what the waiting files need: outputs stay, temp files are
        needed only while a file runs (the biggest few at once)."""
        s = self.settings
        waiting = [j for j in self.jobs if j.info and not j.home and j.status in ("ready", "queued", "running", "failed", "cancelled")]
        need: dict[str, dict] = {}

        def slot(path):
            d = _drive(path)
            if d not in need:
                need[d] = {"drive": d, "free": _free(path), "out": 0, "temp": 0, "busy": False}
            return need[d]
        plans, pending = [], 0
        for j in waiting:
            if j.status == "running":
                continue
            clip = self._aoi_for(j)
            if clip["do"] in ("none", "ask"):
                continue
            folder = s["outFolder"] if s["outMode"] == "folder" and s["outFolder"] else str(j.src.parent)
            share = self.share_of(j, clip["aoi"]) if clip["aoi"] else None if clip["do"] == "wait" else 1.0
            if share is None:
                pending += 1
                share = 1.0
            out = int(out_estimate(j) * share)
            slot(folder)["out"] += out
            fast = j.is_copc() and j.info["pdrf"] >= 6 and not s.get("leaveOut")
            if j.info["points"] > SMALL_FILE_POINTS and not fast:
                plans.append((int(j.info["points"] * share * TEMP_BYTES_PER_POINT), folder, str(j.src), out))
        plans.sort(reverse=True)
        par, short, taken = max(1, int(s.get("parallel") or MAX_WORKERS)), 0, 0
        for size, folder, src, out in plans[:par]:           # the biggest that can run at the same time
            stage = staging_dir(Path(src), Path(folder) / "x")
            plan = plan_temp(size, stage, src, out, taken, bool(s.get("moreDrives")))
            short += plan["short"]
            for r in plan["folders"]:
                if r["use"]:
                    x = slot(r["path"])
                    x["temp"] += r["use"]
                    x["kind"] = r["kind"]
            taken += plan["size"]
        for j in self.jobs:
            for p in (j.temps if j.status == "running" else []):
                slot(p)["busy"] = True
        out = [v for v in need.values() if v["out"] or v["temp"] or v["busy"]]
        for v in out:
            v["pending"], v["short"] = pending, short
        return out

    def state(self, selected: int | None = None) -> dict:
        with self.lock:
            busy, both, at = self._cpu
            if self.active and time.time() - at > 1.5:
                b, a = cpu_times()
                if a > both and at and time.time() - at < 10:
                    self.cpu = (b - busy) / (a - both)
                self._cpu = (b, a, time.time())
            jobs, aois = [], self.aoi_views()
            for j in self.jobs:
                v = j.view(full=(j.id == selected))
                v.update(self.preview_dst(j))
                v.update(self.clip_view(j))
                jobs.append(v)
            return {"jobs": jobs, "active": self.active, "pausing": self.pausing, "summary": self.summary, "run": self.run, "aois": aois,
                    "aoi": aois[0] if aois else None,        # for the set-up's own test
                    "freed": self.freed, "cpu": round(self.cpu, 3),
                    "settings": {k: v for k, v in self.settings.items() if k not in ("window", "speeds")}}

    def set(self, patch: dict) -> None:
        with self.lock:
            for k, v in patch.items():
                if k in DEFAULTS:
                    self.settings[k] = v
            save_settings(self.settings)


# ---- Windows helpers -----------------------------------------------------------------------------
DIALOG_LOCK = threading.Lock()


def pick(kind: str, initial: str = "") -> list[str]:
    """Native Windows file / folder dialog, on top of the app window."""
    for var, name in (("TCL_LIBRARY", "tcl8.6"), ("TK_LIBRARY", "tk8.6")):
        folder = os.path.join(sys.prefix, "Library", "lib", name)
        if os.path.isdir(folder):        # conda's Tk looks where it was first installed, not where it is now
            os.environ[var] = folder
    import tkinter as tk
    from tkinter import filedialog
    with DIALOG_LOCK:
        root = tk.Tk()
        root.withdraw()
        try:
            root.attributes("-topmost", True)
            root.update()
            init = initial if initial and os.path.isdir(initial) else None
            if kind == "files":
                res = filedialog.askopenfilenames(parent=root, title="Add point clouds", initialdir=init,
                                                  filetypes=[("Point clouds", "*.las *.laz"), ("All files", "*.*")])
                return [os.path.normpath(p) for p in res or []]
            if kind == "aoi":
                every = " ".join("*" + e for e in AOI_EXTS if e != ".gdb")  # a geodatabase is a folder: drop or paste it
                res = filedialog.askopenfilenames(parent=root, title="AOIs to clip to", initialdir=init, filetypes=[
                    ("AOI files", every), ("Shapefile", "*.shp"), ("GeoPackage", "*.gpkg"), ("KML / KMZ", "*.kml *.kmz"),
                    ("GeoJSON", "*.geojson *.json"), ("DXF", "*.dxf"), ("All files", "*.*")])
                return [os.path.normpath(p) for p in res or []]
            title = "Add every LAS / LAZ file in a folder" if kind == "folder" else "Folder for the COPC files"
            res = filedialog.askdirectory(parent=root, title=title, initialdir=init, mustexist=kind == "folder")
            return [os.path.normpath(res)] if res else []
        finally:
            root.destroy()


def resolve_drop(items: list, hints: list) -> dict:
    """Full paths for files dropped on the page. The browser only gives names and sizes, so look in
    the open Explorer windows (their selection first, then their folders) and in folders the page
    already knows. A file must also match the dropped size."""
    script = ("$o=@();foreach($w in (New-Object -ComObject Shell.Application).Windows()){"
              "try{$d=$w.Document;$o+=[pscustomobject]@{f=$d.Folder.Self.Path;"
              "s=@($d.SelectedItems()|%{$_.Path})}}catch{}};ConvertTo-Json -Compress -Depth 3 @($o)")
    selected, folders = [], []
    try:
        res = subprocess.run(["powershell", "-NoProfile", "-NonInteractive", "-Command", script],
                             capture_output=True, timeout=10, creationflags=CREATE_NO_WINDOW)
        data = json.loads(res.stdout.decode("utf-8", "replace").strip() or "[]")
        for w in (data if isinstance(data, list) else [data]):
            if isinstance(w, dict):
                folders.append(w.get("f") or "")
                selected += [p for p in (w.get("s") or []) if isinstance(p, str)]
    except (OSError, ValueError, subprocess.SubprocessError):
        pass
    home = os.path.expanduser("~")
    folders += list(hints or []) + [os.path.join(home, "Desktop"), os.path.join(home, "OneDrive", "Desktop"),
                                    os.path.join(home, "Downloads")]
    folders = [f for f in dict.fromkeys(os.path.normpath(f) for f in folders if f) if os.path.isdir(f)]

    def fits(p, it):
        if it.get("dir"):
            return os.path.isdir(p)
        if not os.path.isfile(p):
            return False
        size = it.get("size")
        return not isinstance(size, int) or size < 0 or os.path.getsize(p) == size

    paths, missing = [], []
    for it in items or []:
        name = str(it.get("name") or "")
        if not name:
            continue
        cands = [p for p in selected if os.path.basename(p).lower() == name.lower()]
        cands += [os.path.join(f, name) for f in folders]
        hit = next((os.path.normpath(p) for p in cands if fits(p, it)), None)
        (paths if hit else missing).append(hit or name)
    return {"paths": paths, "missing": missing}


def reveal(path: str) -> None:
    path = os.path.normpath(path)
    try:
        if os.path.isfile(path):
            subprocess.Popen(["explorer", "/select,", path])
        elif os.path.isdir(path):
            os.startfile(path)
    except OSError:
        pass


# ---- HTTP ------------------------------------------------------------------------------------------
def serve(files: list[str], no_browser: bool, want_port: int, wait: float = 0) -> None:
    import base64
    import secrets
    from http.server import BaseHTTPRequestHandler
    from urllib.parse import parse_qs, urlparse

    token = secrets.token_urlsafe(18)
    conv = Converter()
    threading.Thread(target=conv.sweep, daemon=True).start()
    pages: dict[str, float] = {}
    life = {"seen": False, "closed": None}
    life_lock = threading.Lock()
    lock_file = os.path.join(_data_dir(), "server.json")
    fonts = {k: base64.b64decode(v) for k, v in FONTS.items()}

    def take(paths):                      # from the command line, or from a second launch
        aois = conv.add(paths)["aois"]
        if aois:
            threading.Thread(target=lambda: [conv.add_aoi(a) for a in aois], daemon=True).start()

    if files:
        take(files)

    class Handler(BaseHTTPRequestHandler):
        server_version = "COPCConverter/2"

        def log_message(self, *args):
            pass

        def _host_ok(self):
            return (self.headers.get("Host") or "").split(":")[0] in ("127.0.0.1", "localhost")

        def _send(self, code, body, ctype, cache="no-store"):
            self.send_response(code)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", cache)
            self.send_header("X-Content-Type-Options", "nosniff")
            self.end_headers()
            self.wfile.write(body)

        def _json(self, obj, code=200):
            self._send(code, json.dumps(obj, ensure_ascii=False).encode("utf-8"), "application/json; charset=utf-8")

        def do_GET(self):
            url = urlparse(self.path)
            if not self._host_ok():
                return self._json({"error": "forbidden"}, 403)
            if url.path in ("/", "/index.html"):
                page = HTML_PAGE.replace("__TOKEN__", token).replace("__VERSION__", VERSION).replace("__LOGO__", LOGO_SVG)
                return self._send(200, page.encode("utf-8"), "text/html; charset=utf-8")
            if url.path == "/api/who":
                return self._json({"setup": False, "python": "{}.{}.{}".format(*sys.version_info[:3]), "folder": sys.prefix,
                                   "bundle": os.environ.get("COPC_ENGINE") == "bundle", "version": VERSION})
            if url.path in ("/favicon.ico", "/favicon.svg"):
                return self._send(200, FAVICON_SVG.encode("utf-8"), "image/svg+xml", "max-age=86400")
            if url.path.startswith("/f/") and url.path[3:] in fonts:
                kind = "font/woff2" if url.path.endswith(".woff2") else "font/woff"
                return self._send(200, fonts[url.path[3:]], kind, "max-age=31536000, immutable")
            return self._json({"error": "not found"}, 404)

        def do_POST(self):
            url = urlparse(self.path)
            if url.path == "/api/bye":
                qs = parse_qs(url.query)
                if self._host_ok() and qs.get("t", [""])[0] == token:
                    try:
                        win = {k: int(float(qs.get(k, ["0"])[0])) for k in ("w", "h", "x", "y")}
                        if win["w"] > 500 and win["h"] > 350:
                            with conv.lock:
                                conv.settings["window"] = win
                                save_settings(conv.settings)
                    except ValueError:
                        pass
                    with life_lock:
                        pages.pop(qs.get("page", ["?"])[0], None)
                        if not pages:
                            life["closed"] = time.time()
                return self._json({"ok": True})
            if not self._host_ok() or self.headers.get("X-Token") != token:
                return self._json({"error": "forbidden"}, 403)
            n = int(self.headers.get("Content-Length") or 0)
            try:
                body = json.loads(self.rfile.read(n).decode("utf-8") or "{}") if n else {}
                return self._json(route(url.path, body))
            except Exception as exc:
                import traceback
                traceback.print_exc()
                return self._json({"error": str(exc) or type(exc).__name__}, 400)

    def route(path, b):
        if path == "/api/ping":
            if b.get("page"):
                with life_lock:
                    pages[b["page"]] = time.time()
                    life["seen"], life["closed"] = True, None
            return {"ok": True}
        if path == "/api/state":
            out = conv.state(b.get("selected"))
            if b.get("disk"):
                out["disk"] = conv.disk()
            return out
        if path == "/api/add":
            return conv.add(b.get("paths") or [])
        if path == "/api/pick":
            kind = b.get("kind", "files")
            initial = conv.settings.get({"outfolder": "outFolder", "aoi": "aoiDir"}.get(kind, "lastDir")) or ""
            if kind == "aoi" and not initial:
                initial = conv.settings.get("lastDir") or ""
            got = pick(kind, initial)
            if not got:
                return {"cancelled": True}
            if kind == "outfolder":
                conv.set({"outFolder": got[0], "outMode": "folder"})
                return {"folder": got[0]}
            if kind == "aoi":
                conv.set({"aoiDir": os.path.dirname(got[0])})
                return {"paths": got}
            conv.set({"lastDir": got[0] if kind == "folder" else os.path.dirname(got[0])})
            return conv.add(got)
        if path == "/api/drop":
            hints = [str(j.src.parent) for j in conv.jobs][-20:] + [conv.settings.get(k) or "" for k in ("lastDir", "aoiDir")]
            res = resolve_drop(b.get("items") or [], hints)
            out = conv.add(res["paths"]) if res["paths"] else {"added": 0, "dupes": 0, "ignored": 0, "aois": []}
            out["missing"] = res["missing"]
            return out
        if path == "/api/aoi":
            if b.get("path"):
                return conv.add_aoi(b["path"], b.get("layer"))
            aoi = next((a for a in conv.aois if a["id"] == b.get("id")), None)
            if aoi is None:
                return {"error": "That AOI is no longer in the list."}
            return conv.remove_aoi(aoi["id"]) if b.get("remove") else conv.add_aoi(aoi["path"], b.get("layer"), aoi["id"])
        if path == "/api/clip":
            return conv.choose_aoi([int(i) for i in b.get("ids") or []], b.get("pick"))
        if path == "/api/settings":
            conv.set(b)
            return {"ok": True}
        if path == "/api/start":
            return conv.start()
        if path == "/api/stop":
            conv.stop()
            return {"ok": True}
        if path == "/api/pause":
            conv.pause()
            return {"ok": True}
        if path == "/api/discard":
            conv.discard(int(b.get("id") or 0))
            return {"ok": True}
        if path == "/api/cancel":
            conv.cancel(int(b.get("id") or 0))
            return {"ok": True}
        if path == "/api/retry":
            conv.retry(int(b.get("id") or 0))
            return {"ok": True}
        if path == "/api/remove":
            conv.remove([int(i) for i in b.get("ids") or []])
            return {"ok": True}
        if path == "/api/clear":
            conv.clear(b.get("which") or "finished")
            return {"ok": True}
        if path == "/api/reveal":
            reveal(b.get("path") or "")
            return {"ok": True}
        if path == "/api/queue":           # a second launch handing over its files
            take(b.get("files") or [])
            return {"ok": True}
        if path == "/api/python":          # opens the page that lists the Pythons, in this window
            if conv.active:
                raise ValueError("Wait for the conversion to finish, or stop it first.")
            subprocess.Popen([sys.executable, os.path.abspath(__file__), "--choose-python", "--no-browser", "--port", str(port),
                              "--handover", token], stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                             stderr=subprocess.DEVNULL, creationflags=CREATE_NO_WINDOW)
            return {"ok": True}
        if path == "/api/ready":           # that page has started: give it the queue and let go of the port
            threading.Timer(0.4, server.shutdown).start()
            left = [str(j.src) for j in conv.jobs if j.status not in ("done", "skipped")]
            return {"files": left + [a["path"] for a in conv.aois]}
        raise ValueError("unknown request " + path)

    server = local_server(want_port, Handler, wait)
    port = server.server_address[1]
    url = f"http://127.0.0.1:{port}/"
    try:
        os.makedirs(_data_dir(), exist_ok=True)
        with open(lock_file, "w", encoding="utf-8") as fh:
            json.dump({"port": port, "token": token, "pid": os.getpid(), "version": VERSION}, fh)
    except OSError:
        pass
    if sys.stdout:
        print(f"{APP} {VERSION} running at {url}", flush=True)

    def watchdog():
        start = last = time.time()
        while True:
            time.sleep(1)
            now = time.time()
            pause, last = now - last, now
            with life_lock:
                for pid, t in list(pages.items()):
                    if pause > 30 or conv.busy():         # the PC slept, or there is work: silence means nothing
                        pages[pid] = now
                    elif now - t > SILENT_S:
                        pages.pop(pid, None)
                        if not pages:
                            life["closed"] = now
                seen, closed, alive = life["seen"], life["closed"], bool(pages)
            if (not seen and now - start > FIRST_WINDOW_S) or (seen and not alive and closed and now - closed > GRACE_S):
                conv.shutdown()
                threading.Thread(target=server.shutdown, daemon=True).start()
                return

    threading.Thread(target=watchdog, daemon=True).start()
    if os.environ.get("COPC_ENGINE") == "own":
        clean = threading.Timer(20, drop_leftovers, args=(sys.prefix,))
        clean.daemon = True
        clean.start()
    if not no_browser or (wait and port != want_port):
        threading.Timer(0.2, open_window, args=(url, conv.settings.get("window") or {})).start()
    try:
        server.serve_forever(poll_interval=0.5)
    except KeyboardInterrupt:
        conv.shutdown()
    finally:
        drop_lock_file(lock_file)
        server.server_close()


def _find_browser() -> str | None:
    for base in (os.environ.get("ProgramFiles(x86)"), os.environ.get("ProgramFiles"), os.environ.get("LOCALAPPDATA")):
        if base:
            for rel in (("Microsoft", "Edge", "Application", "msedge.exe"), ("Google", "Chrome", "Application", "chrome.exe")):
                p = os.path.join(base, *rel)
                if os.path.isfile(p):
                    return p
    return None


def open_window(url: str, win: dict | None = None) -> None:
    exe = _find_browser()
    if exe:
        win = win or {}
        args = ["--window-size={},{}".format(max(980, win.get("w", 1320)), max(640, win.get("h", 820)))]
        if "x" in win and -200 < win["x"] < 10000 and -200 < win.get("y", 0) < 10000:
            args.append("--window-position={},{}".format(win["x"], win["y"]))
        try:
            subprocess.Popen([exe, "--app=" + url] + args, creationflags=CREATE_NO_WINDOW)
            return
        except OSError:
            pass
    import webbrowser
    webbrowser.open(url)


def _post(info: dict, path: str, payload: dict) -> dict:
    import urllib.request
    req = urllib.request.Request(f"http://127.0.0.1:{info['port']}{path}", data=json.dumps(payload).encode("utf-8"),
                                 headers={"X-Token": info["token"], "Content-Type": "application/json"})
    direct = urllib.request.build_opener(urllib.request.ProxyHandler({}))  # never through a company proxy
    with direct.open(req, timeout=3) as resp:
        return json.loads(resp.read().decode())


# ---- the Python it runs on -----------------------------------------------------------------------------
# Any Python 3.8 or later can open this file. Converting needs copclib, laspy, lazrs and numpy, and PDAL and
# GDAL for coordinate systems and the AOI. A start goes like this:
#   1. The Python used last time (engine.json, next to settings.json) takes over, if it isn't this one already.
#   2. This Python has everything: open the window.
#   3. Otherwise the window opens on a page that looks through the Pythons on this PC and hands over to the first
#      one that has everything. If none has, it offers to download a private one: conda-forge packages at fixed
#      versions, each checked against its SHA-256, into %LOCALAPPDATA%\COPCConverter. The other Pythons and PATH
#      are left alone, and no admin rights are needed.
# Handing over keeps the window: the next process takes the port as soon as the one before it lets go.
BASIC_MODULES = ("copclib", "laspy", "lazrs", "numpy")
ENGINE_ID = "2026.12"               # written when the private Python is complete; a new id installs a new one
ENGINE_DISK = 565_000_000           # what it takes on disk
ENGINE_FREE = 1_000_000_000         # free space to ask for: the packages are unpacked next to it first
CONDA_FORGE = "https://conda.anaconda.org/conda-forge/"
ENGINE_TOOLS = """\
win-64/micromamba-1.5.12-0.tar.bz2 3712577 078a87f3f009586fed9450b085ed4801bf2aab552bb88da72d881db2cee40f89
win-64/vs2015_runtime-14.29.30139-h890b9b1_9.tar.bz2 1300267 fb91b1a1c8a67b5c12eab1ac2c539200bb0569d9e2713e03e8aff99efb899a6a
"""                        # micromamba and the C++ runtime it needs; only used while installing
ENGINE_WHEEL = "https://files.pythonhosted.org/packages/14/bf/0cbae2c7f9ba9d6a4e228f15d165e62085e30932d8188b3087750c648bb0/copclib-2.6.3-cp313-cp313-win_amd64.whl 656317 85e94818bd0953abc04f07422d6adb3a54dd3df92171f9cd6243c493d6889a19"
ENGINE_PACKAGES = """\
win-64/libexpat-2.11.0-h5461014_0.conda 76121 3821f2020adeeb3f9f43d25a160f97f062b75406cc66e651af62620eaeccd53b
win-64/ucrt-10.0.28000.0-h57928b3_0.conda 682593 46c94185993682f9173d51757b10e4d1856b5c32bc9e4fc77f6be5bba9a14e77
win-64/vcomp14-14.52.37029-h54d7a3b_46.conda 167036 a4f93f374563607c7411bd1538e49bcfee42f82fb07bfd7891cb692937aafff8
win-64/vc14_runtime-14.52.37029-h0e191be_46.conda 836967 8291fefd950b3cab8770327ce3db243bb9c6cbe9a4fb9e635dd260bb2bb514d7
win-64/vc-14.5-h17caf24_46.conda 18571 791a1c2304b9bf130e83e9a2bf623271453d4d1ad3add64aeef573cca9664245
win-64/lzo-2.10-h6a83c73_1003.conda 165289 e26c855c4b5d797ba5a9e96a6392d58676981660849b99fdb939aee3164e8323
win-64/icu-79.1-h5112557_0.conda 16937940 f5ffc5548ff51e7fb8949eca909b919ff465401f8d8a79f5fec1d11f9d27b832
win-64/bzip2-1.0.8-h0ad9c76_10.conda 55919 04767466ee9227c9c57ab2c6503e0149177d34111c7418d2f420297acb1eb229
win-64/libffi-3.7.0-h3d046cb_1.conda 49992 613e8077c5cca5df7fe84ade7d5050301bee3c6c4c450ffe61d34a349ab4f11c
win-64/libmpdec-4.0.0-hfd05255_2.conda 89109 f07e451de3db1836b87f7aedf95c8e65cdb06c0e6105329ba24bb5f7b5c75e2a
win-64/tk-8.6.13-h967ab96_4.conda 3782376 f19618a3a82cc483dacf1c70a30367ee7b0c7e71b90f1f80e14feff44fbd3688
win-64/uriparser-1.0.3-h5461014_0.conda 58077 a36816e3d4d2765be39a63e483394469e6dbd1cca85919a825f827ac68ac5461
win-64/libwebp-base-1.6.0-h4d5522a_1.conda 278886 4470d98d3178b0d45492eed4808afe421d2e7808352b8d06c2dc29166b75d94d
win-64/libiconv-1.18-hc1393d2_3.conda 694899 35e04e3ddac7720fc7c550a1c9f998604299d6a7bd1f3ec9b2825d825061daa2
win-64/muparser-2.3.5-h5112557_1.conda 164026 65c4ae59ba5b4b557b4ce79632fb0d01cdcfe0894ed742d9f129442353de7b4a
win-64/libjpeg-turbo-3.2.2-h7a3f0e1_2.conda 1167373 9cc01c78d6aa053098b77700645da3d0630036677dc842374c0b37c4b9a721a1
win-64/xerces-c-3.3.0-hac47afa_3.conda 3587935 3fe6814b7acbd373943ef5c679ccd082c6d8cdc7982798e2dcf9b4eb57a4b339
win-64/geos-3.15.1-he7359fe_1.conda 2080089 69fa39dda1b509ec4c3ba34ab88ab9261a5dd6fe086fef05a1bbc112779cf8cd
win-64/libopenblas-0.3.34-pthreads_h952cde7_2.conda 4772945 138056f68cf8f92cb1830fe1ed950d70856cc840f5f4b2569f9e849cb109bf7e
win-64/snappy-1.3.1-hc23be69_2.conda 69935 1db196cb4fa3ea79c6c7d6e2435e6673ba0432dda83a18c95c59c45969d6bb58
win-64/libzlib-1.3.2-h6590445_4.conda 58893 49fabae8c6e54e79121eebd0e627f564c6680ae7b7c8bf8c49a604f3002a8a42
win-64/libbrotlicommon-1.2.1-hf02afa3_1.conda 82173 ed187235399123ab072168af25ecf8be23f6d1e513a007c35b8bd2942d12eb8d
win-64/libhwy-1.4.0-h2419aca_2.conda 567801 1025cfd41fde07c7b99020ac0e177bf20b2b95c9268b0d27a6b016677333ec36
win-64/libpython-3.13.18-h33ed8cb_101_cp313.conda 49821 76230b40050fdf1ae91f30d78ab40516a1de7a7a46c3bc12b0f127edbd37f75b
win-64/lz4-c-1.11.1-h6a83c73_0.conda 170769 2a24b345cf469865d5d84d6daf4cc7b02cf135af1f88041c3933ac58ca523139
win-64/libdeflate-1.27-h22eda64_0.conda 162338 818c63ac4d871eacfbe36db93d65e1cc6a9f2faff2f020c15965918a799aa01d
win-64/libsqlite-3.55.0-h6990d8e_100.conda 1355311 d54bb174f8366766280a1383561afb923c0053e9eb350d47ac72d670597fe66b
win-64/lerc-4.3.0-hd936e49_0.conda 174409 e96230bcb2e65df55c14c52ef2cbd5b688482fbb8760de59688879edcdfa3679
win-64/liblzma-5.8.5-h6590445_0.conda 105727 c8704a72b5f515d1d952fcc0b9ded8c1b525b67443dd3968c7b382aecede0345
win-64/libpsl-0.23.3-h6a2ebfe_0.conda 73697 e8231d56df5c9d273e8518e9e111379eca39f39774c416d7bca18a16e9596787
win-64/librttopo-1.1.0-h11614bb_24.conda 476313 af8cab153ca1bca967a650a5ed8cb60e98bf776f231d2c137ab0234203147742
win-64/libblas-3.11.0-12_h0adab6e_openblas.conda 67016 e019adbf481a7b84de39b535a9dd4beafcb2afad772a5f34d7bf6b360d90e9ee
win-64/libkml-1.3.0-h74b88fe_1024.conda 1659609 3aa464592d2d418ea1bd14091b9c46b874af4fb65ba00044cb327f74410758bb
win-64/zlib-1.3.2-h6590445_4.conda 851175 588e31559e6af9f50522208980ebccbea8df08ce526a6f1130f6dc3cf50f0b4c
win-64/zstd-1.6.0-h49982e4_0.conda 368181 695ba7625e42c1daf7d8bc1182ffa323c3792c56bda054bf29a2a4536b40b039
win-64/libpng-1.6.59-hdc8cecf_0.conda 385760 36050852deae6edc98d7b71489b8d07254e2753c69bd524bf5784927cd1f0b2c
win-64/pcre2-10.49-h8466c1e_0.conda 1008282 78f6df5c499f668989dc8967c6ab24af3e2529d0bf53ce983c7a8d713c39239f
win-64/libbrotlienc-1.2.1-he2a975b_1.conda 253370 09fb371c65cea8a0b81870dd08d012b5280ce85ef614293641dd0c748897bdc1
win-64/libbrotlidec-1.2.1-h84f9c24_1.conda 34689 55a5c6ed5b70f92abee4761462b79179ddfd8aed79594bcc7dfd1e7eb6db6be3
win-64/sqlite-3.55.0-h9c079cd_100.conda 458602 02d9a284650623aaa4bc02dbdd1cc279f77b22001e3fa44fa6a737c3e32122bb
win-64/libxml2-16-2.15.4-hff74698_2.conda 515719 644c4dacc70fdeba91fb073789d9efbcdb2442d389c0489764f0dede226a8849
win-64/libcblas-3.11.0-12_h2a8eebe_openblas.conda 67523 b9557316891f401956e2fd643c249550683dd3bfabcf7a331f41ce7d7a5d4cb6
win-64/liblapack-3.11.0-12_hd232482_openblas.conda 79547 2cd61d177472f91a50087c07a44609086fc3aa5f18b7b4c49f3bb487117fa2b9
win-64/minizip-4.2.2-h4751c50_3.conda 128700 f9d55c550c8e1afff703843db1f0b0eede0abe4f5c601f0ce4dabba3e98dff87
win-64/libtiff-4.7.2-h6a3b6d3_4.conda 1015345 fc42f52a57c2c246d75fe0f749bc65a90977e1cf110ff817fdd281bb0e314fbd
win-64/blosc-1.21.7-hfbd7581_3.conda 50446 cf8e9411fa000f056e4e18f01fa82fd3e45fca157240b6a7da1dbceb950312b7
win-64/libjxl-0.13.0-h932607e_0.conda 1211440 70ab2aa13da58f8071708b8c277066f7f11cb23c7478e0a9846e140176bdfc20
win-64/libxml2-2.15.4-hf08daa0_2.conda 43654 0679c5b2c00c2f11ce416de0e88a4bfb5a9f8a511cff30d9d33d442b3d55cea9
win-64/freexl-2.0.0-h037be62_3.conda 86923 32cb8a3f4c818bccf88bd82f1959f4a62f700234a0639009fc24b81aa5201b25
win-64/libxml2-devel-2.15.4-hf08daa0_2.conda 123443 b49b6f055e95e904c19b4781314acd2c45955b5b98c31a066bd08c1d011ab498
noarch/python_abi-3.13-9_cp313.conda 6769 9dc0cb6a20ebc7e9bcd8c6868f2bec083c114b0ba20b7118405c036533d5c522
noarch/tzdata-2026e-h5d301ff_0.conda 119208 2b7ca858879f183ce2dcc65b300f48a0133d5430550f35b23d80d405a0788dbf
noarch/ca-certificates-2026.11.20-h4c7d964_0.conda 123558 9e92b9ee484d3042c22db7d6b731f57e821c96f793c05531b37fd714c6041d48
win-64/openssl-3.6.5-hf411b9b_0.conda 9402647 bc44625e0c6d83f3e02b5f6adc01e0e3ca7001d3d94e24959591a57f5a011b9a
win-64/libssh2-1.11.1-h7d29b90_3.conda 300068 39fecd90ac3ba723c9ee94d39de17d67ef013c1a99cd091f921beb716167331d
win-64/krb5-1.22.5-pl5321hc8d586f_1.conda 859984 d0b8e83e6bcab123e5246643e89d7ac6549c6679be9a266ccae3d1fd50bb1cc9
win-64/libarchive-3.8.12-gpl_hbd9c514_100.conda 1177083 a027c31b98b47e8ed6f51b0fa2df5e815349840e60334d3e0c42282b2c0e1473
win-64/python-3.13.18-h749f706_101_cp313.conda 16801309 00eedbe88625925181052786c0af8237430436889b75bd0d3a696286c813b967
win-64/libcurl-8.24.0-hbbc124c_0.conda 428961 f9c3bfd734192f0a85d3e9b44c57223df2c651729c147105790966bc51ad3451
win-64/numpy-2.5.5-py313ha8dc839_1.conda 7474506 109c9a3f838bfe33142e064d28b7aa96ea899abcbc58aaa43385d08a6d288e9e
win-64/lazrs-python-0.9.0-py313hfbe8231_0.conda 400734 1708ed83c252cdf0a4bf4dad0a49422cb71c5d68b9a2c274454497ae929012d0
win-64/proj-9.9.0-hd30e2cd_1.conda 3211672 c389c09ba963c2e9288b77dab3ee817dc3edd4aeabd534d945c0760c9db14108
win-64/libspatialite-5.1.0-gpl_h78c30c2_24.conda 10434881 c3866a5c2491b6e18ea6c837ea668a837520a3260652bc5896921e4f90a30845
win-64/geotiff-1.7.4-hee642f2_7.conda 137677 5b407c2bf83c6ba022980b07178d2674fd843a129e6c463e27cea9e27476624f
win-64/libgdal-core-3.13.3-hc750d8e_17.conda 11747665 88fdb19c248a5b5bd1319a3274aee8fe3e70e3df49b578afb455ca729c2be51c
win-64/libpdal-core-2.10.2-hba9e0b2_12.conda 2491742 0b5ab8d185130fd6a7510060e07ee3225dace7ae897681af6743885b286c46a6
win-64/python-pdal-3.5.5-np2py313hfce034f_1.conda 451701 3e0ce8436a84316ed9b0c25d2d3eb859e15714ac2a7c461b7706be7bf341bc8b
noarch/typing_extensions-4.16.0-pyhcf101f3_0.conda 52631 2d888f90af0686044882c74193ec80a90ec1943145d94a7b1b048958acda1848
noarch/docutils-0.23.2-pyh5ded981_0.conda 459860 77acb1453ef80f09117f8974fa3e8c77b53b48f80ad5fda0fb95246a9b949e73
noarch/pip-26.3.1-pyh145f28c_0.conda 1132396 6af74714374c2e31cbcf04343fd131e8dcef517a3c0a68fb3592020633234b8b
noarch/mistune-3.3.4-pyhcf101f3_0.conda 93811 306af633cb4ac85d04024d7c243ac2031c488bf5b0912207e7304c27a5d65a85
noarch/m2r2-2.1.0-pyh5ded981_0.conda 35358 d004bd12163cedffecffc47f7f4fe21bad1cabcd0a2c7905e1d91f7e2c69dd04
win-64/laspy-2.7.0-np2py313h68149a2_2.conda 1849830 d6946d1ddbb79a3d02811b6e51b6a38baacd5501ed5d538cb69abd8bf935a73a
"""


class Cancelled(Exception):
    pass


def engine_base() -> str:
    if os.environ.get("COPC_ENGINE_DIR"):
        return os.environ["COPC_ENGINE_DIR"]
    local = os.environ.get("LOCALAPPDATA")
    if local and "windowsapps" not in (sys.base_prefix + sys.executable).lower():
        return os.path.join(local, "COPCConverter")
    return os.path.join(os.path.expanduser("~"), ".copc-converter")  # AppData is redirected for the Store's Python


def own_roots() -> list[str]:
    import glob
    return sorted(glob.glob(os.path.join(glob.escape(engine_base()), "envs", f"engine-{ENGINE_ID}*")))


def is_complete(root: str) -> bool:
    try:
        with open(os.path.join(root, "copc-engine.txt"), "r", encoding="utf-8") as fh:
            return fh.read().strip() == ENGINE_ID
    except (OSError, ValueError):
        return False


def own_root() -> str:
    """The folder of the private Python; "" when there is none."""
    return next((r for r in own_roots() if is_complete(r)), "")


def drop_leftovers(keep: str) -> None:
    """Remove copies that were replaced or never finished. Not while one is being set up (`tools` is there then)."""
    for root in own_roots():
        if not same_path(root, keep) and not same_path(root, sys.prefix):
            try:
                os.remove(os.path.join(root, "copc-engine.txt"))
            except OSError:
                pass
            if not os.path.exists(os.path.join(engine_base(), "tools")):
                shutil.rmtree(root, ignore_errors=True)


def python_in(root: str) -> str:
    return os.path.join(root, "python.exe") if os.name == "nt" else os.path.join(root, "bin", "python")


def same_path(a: str, b: str) -> bool:
    return os.path.normcase(os.path.realpath(a)) == os.path.normcase(os.path.realpath(b))


def qgis_roots() -> list[str]:
    import glob
    if os.name != "nt":
        return []
    roots = [d for drive in ("C:\\", "D:\\") for d in glob.glob(drive + "OSGeo4W*")]
    for var in ("ProgramFiles", "ProgramW6432", "LOCALAPPDATA"):
        if os.environ.get(var):
            folder = os.path.join(os.environ[var], *(["Programs"] if var == "LOCALAPPDATA" else []))
            for name in ("QGIS*", "OSGeo4W*"):
                roots += glob.glob(os.path.join(glob.escape(folder), name))
    return sorted(set(roots), reverse=True)


def find_pythons() -> list[dict]:
    """The Pythons on this PC: this one, conda and its environments, python.org's, and those inside QGIS."""
    import glob
    import re
    out, seen = [], set()

    def add(exe, kind="python", name="", bin_dir=""):
        exe = os.path.normpath(exe)
        if exe.lower().endswith("pythonw.exe"):
            exe = exe[:-5] + ".exe"
        if "windowsapps" in exe.lower() and not same_path(os.path.dirname(exe), os.path.dirname(sys.executable)):
            return                       # the Microsoft Store's placeholder, not a Python
        key = os.path.normcase(os.path.realpath(exe))
        if key in seen or not os.path.isfile(exe):
            return
        seen.add(key)
        root = os.path.dirname(exe)
        if os.path.basename(root).lower() in ("scripts", "bin"):
            root = os.path.dirname(root)
        if kind == "python" and os.path.isdir(os.path.join(root, "conda-meta")):
            kind = "conda"
        if not name and kind == "conda":
            up = os.path.dirname(root)
            name = os.path.basename(root)
            if os.path.basename(up) == "envs":
                name += f" ({os.path.basename(os.path.dirname(up))})"
        out.append({"python": exe, "root": root, "kind": kind, "name": name or "Python", "bin": bin_dir})

    if own_root():
        add(python_in(own_root()), "own", "Downloaded by COPC Converter")
    add(sys.executable)
    home = os.path.expanduser("~")
    for parent in (home, os.environ.get("LOCALAPPDATA"), os.environ.get("ProgramData"), "C:\\"):
        for name in ("miniforge3", "mambaforge", "miniconda3", "anaconda3"):
            base = os.path.join(parent or home, name)
            if os.path.isdir(base):
                add(python_in(base))
                for env in sorted(glob.glob(os.path.join(glob.escape(base), "envs", "*"))):
                    add(python_in(env))
    try:
        with open(os.path.join(home, ".conda", "environments.txt"), "r", encoding="utf-8") as fh:
            for line in fh:
                if line.strip():
                    add(python_in(line.strip()))
    except (OSError, ValueError):
        pass
    if os.name == "nt":
        for cmd in (["py", "-0p"], ["where", "python"]):
            try:
                text = subprocess.run(cmd, capture_output=True, text=True, errors="replace", timeout=15,
                                      stdin=subprocess.DEVNULL, creationflags=CREATE_NO_WINDOW).stdout
            except (OSError, subprocess.SubprocessError):
                continue
            for exe in re.findall(r"[A-Za-z]:\\.*?python\.exe", text, re.I):
                add(exe)
        for var, sub in (("LOCALAPPDATA", ("Programs", "Python")), ("ProgramFiles", ()), ("SystemDrive", ("\\",))):
            if os.environ.get(var):
                pattern = os.path.join(glob.escape(os.environ[var]), *sub, "Python3*", "python.exe")
                for exe in sorted(glob.glob(pattern), reverse=True):
                    add(exe)
        for root in qgis_roots():
            for exe in sorted(glob.glob(os.path.join(glob.escape(root), "apps", "Python3*", "python.exe")))[-1:]:
                add(exe, "qgis", os.path.basename(root), os.path.join(root, "bin"))
    else:
        for name in ("python3", "python"):
            if shutil.which(name):
                add(shutil.which(name))
    return out


def engine_env(eng: dict) -> dict[str, str]:
    env = dict(os.environ)
    if env.get("COPC_ENGINE") in ("own", "bundle"):
        env.pop("PYTHONNOUSERSITE", None)
    for k in ("PYTHONHOME", "PYTHONPATH", "TCL_LIBRARY", "TK_LIBRARY"):
        env.pop(k, None)
    env["COPC_ENGINE"] = eng["kind"]
    if eng["kind"] == "own":
        env["PYTHONNOUSERSITE"] = "1"
    root, dirs = eng["root"], []
    if eng["kind"] in ("own", "conda"):
        dirs = [root] + [os.path.join(root, "Library", *d) for d in (("mingw-w64", "bin"), ("usr", "bin"), ("bin",))]
        dirs += [os.path.join(root, "Scripts")]
        if os.name != "nt":
            dirs = [os.path.join(root, "bin")]
    elif eng.get("bin"):
        dirs = [eng["bin"]]
    env["PATH"] = os.pathsep.join(dirs + [env.get("PATH", "")])
    return env


def probe_here() -> None:
    """`--probe`: say what the Python running this has. The scan runs it in every Python it finds."""
    import importlib
    import importlib.util
    out: dict = {"version": "{}.{}.{}".format(*sys.version_info[:3]), "prefix": sys.prefix, "missing": []}
    for name in BASIC_MODULES:
        try:
            if out["missing"]:           # one is missing already: no need to load the others
                if importlib.util.find_spec(name) is None:
                    out["missing"].append(name)
            else:
                importlib.import_module(name)
        except Exception as exc:
            out["missing"].append(name)
            if not isinstance(exc, ModuleNotFoundError):
                out["error"] = f"{name}: {exc}"
    if not out["missing"]:
        try:
            import pdal
            out["pdal"] = str(getattr(pdal, "__version__", "yes"))
        except Exception as exc:
            if not isinstance(exc, ModuleNotFoundError):
                out["error"] = f"pdal: {exc}"
        try:
            for tool in ("ogrinfo", "ogr2ogr"):
                gdal_tool(tool)
            xy = run_gdal("gdaltransform", "-s_srs", "EPSG:4326", "-t_srs", "EPSG:32640", "-output_xy", text="57 23\n")
            if abs(float(xy.split()[0]) - 500000) < 1:
                out["gdal"] = run_gdal("ogrinfo", "--version").split(",")[0].replace("GDAL ", "")
        except (AoiError, ValueError, IndexError) as exc:
            out["gdal_error"] = str(exc)
    print("@@PROBE@@" + json.dumps(out), flush=True)


def probe(eng: dict, timeout: float = 90) -> dict:
    """Run `--probe` in that Python. Adds level: full, basic (no PDAL or no GDAL), or "" (can't convert)."""
    out = {"level": "", "note": "", "error": ""}
    try:
        r = subprocess.run([eng["python"], os.path.abspath(__file__), "--probe"], capture_output=True, timeout=timeout,
                           env=engine_env(eng), stdin=subprocess.DEVNULL, creationflags=CREATE_NO_WINDOW)
    except subprocess.TimeoutExpired:
        return {**out, "note": "no answer"}
    except OSError as exc:
        return {**out, "note": "does not start", "error": str(exc)}
    text, err = r.stdout.decode("utf-8", "replace"), r.stderr.decode("utf-8", "replace").strip()
    if "@@PROBE@@" not in text:
        old = "SyntaxError" in err or "from __future__" in err
        return {**out, "note": "too old" if old else "does not start", "error": err[-1500:]}
    out.update(json.loads(text.split("@@PROBE@@", 1)[1].splitlines()[0]))
    if out["missing"]:
        out["note"] = "no " + " or ".join([", ".join(out["missing"][:-1])] * (len(out["missing"]) > 1) + out["missing"][-1:])
    elif out.get("pdal") and out.get("gdal"):
        out.update(level="full", note="has everything")
    else:
        out.update(level="basic", note="no " + " or ".join(n for n, k in (("PDAL", "pdal"), ("GDAL", "gdal")) if not out.get(k)))
    return out


def level_here() -> str:
    """The same question about this Python, without loading anything."""
    import importlib.util

    def has(name):
        try:
            return importlib.util.find_spec(name) is not None
        except (ImportError, ValueError):
            return False

    if not all(has(m) for m in BASIC_MODULES):
        return ""
    try:
        gdal_tool("ogrinfo")
    except AoiError:
        return "basic"
    return "full" if has("pdal") else "basic"


def engine_file() -> str:
    return os.path.join(_data_dir(), "engine.json")


def load_engine() -> dict | None:
    try:
        with open(engine_file(), "r", encoding="utf-8") as fh:
            eng = json.load(fh)
        if os.path.isfile(eng["python"]) and eng["root"] and eng["kind"] and (eng["kind"] != "own" or is_complete(eng["root"])):
            return eng
    except (OSError, ValueError, KeyError, TypeError):
        pass
    return None


def save_engine(eng: dict) -> None:
    try:
        os.makedirs(_data_dir(), exist_ok=True)
        with open(engine_file(), "w", encoding="utf-8") as fh:
            json.dump({k: eng.get(k, "") for k in ("python", "root", "kind", "name", "bin", "level", "version")}, fh, indent=1)
    except OSError:
        pass


def start_with(eng: dict, args: list[str]) -> subprocess.Popen:
    exe = eng["python"]
    quiet = exe[:-4] + "w.exe"
    if exe.lower().endswith("python.exe") and os.path.isfile(quiet):
        exe = quiet
    return subprocess.Popen([exe, os.path.abspath(__file__), *args], env=engine_env(eng), stdin=subprocess.DEVNULL,
                            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, creationflags=CREATE_NO_WINDOW)


def local_server(port: int, handler, wait: float = 0):
    """A server on 127.0.0.1:port, waiting up to `wait` seconds for the port; on any free port if it stays taken."""
    from http.server import ThreadingHTTPServer

    class Server(ThreadingHTTPServer):
        daemon_threads = True
        allow_reuse_address = os.name != "nt"  # on Windows this would let two servers share one port

    end = time.time() + wait
    while True:
        try:
            return Server(("127.0.0.1", port), handler)
        except OSError:
            if time.time() >= end:
                return Server(("127.0.0.1", 0), handler)
            time.sleep(0.1)


def show_error(title: str, text: str) -> None:
    try:
        if os.name == "nt":
            import ctypes
            ctypes.windll.user32.MessageBoxW(None, text, title, 0x10)
            return
    except Exception:
        pass
    if sys.stderr:
        print(f"{title}\n{text}", file=sys.stderr, flush=True)


def package_rows(text: str) -> list[tuple[str, int, str]]:
    return [(p[0], int(p[1]), p[2]) for p in (line.split() for line in text.splitlines()) if p]


def file_sha256(path: str) -> str:
    import hashlib
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for block in iter(lambda: fh.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest()


class Setup:
    """Looks for a Python that can convert, or downloads one, and hands over to it."""

    def __init__(self, files: list[str], choose: bool, port: int = 0, token: str = "", release=None):
        self.lock = threading.RLock()
        self.files, self.choose = list(files), choose     # choose: the user wants to pick, so don't start by itself
        self.port, self.token, self.release = port, token, release
        self.phase = "scan"                               # scan, ask, download, install, check, start, done
        self.found: list[dict] = []
        self.error = self.detail = self.failed = ""       # failed: which step the error is from, "download" or "start"
        self.stop = threading.Event()
        self.handed = threading.Event()
        self.proc: subprocess.Popen | None = None
        self.root = ""
        self.keep = False                                 # keep the packages after setting up (for the setup file)
        self.got, self.t0 = 0, 0.0
        self.tools, self.packages = package_rows(ENGINE_TOOLS), package_rows(ENGINE_PACKAGES)
        self.wheel = package_rows(ENGINE_WHEEL)[0]
        self.total = sum(r[1] for r in [*self.tools, *self.packages, self.wheel])

    # ---- the scan
    def scan(self) -> None:
        with self.lock:
            self.phase, self.error, self.detail, self.found = "scan", "", "", []
            self.stop.clear()
        rows = [{**e, "state": "wait", "note": "", "level": "", "version": ""} for e in find_pythons()]
        with self.lock:
            self.found = rows

        def look(row):
            if self.stop.is_set():
                return row
            row["state"] = "busy"
            info = probe(row)
            with self.lock:
                row.update({k: info[k] for k in ("level", "note", "error")}, version=info.get("version", ""),
                           state=info["level"] or "no", root=info.get("prefix") or row["root"])
            return row

        with ThreadPoolExecutor(max_workers=max(2, min(6, os.cpu_count() or 2))) as pool:
            looks = [pool.submit(look, r) for r in rows]
            for f in as_completed(looks):
                if not f.cancelled() and f.result()["level"] == "full" and not self.choose and self.use(f.result(), "scan"):
                    for other in looks:
                        other.cancel()
        with self.lock:
            if self.phase == "scan":
                self.phase = "ask"

    # ---- handing over
    def use(self, row: dict, came_from: str) -> bool:
        """Start the app with that Python; it says when it is ready to take this window over (see `ready`)."""
        with self.lock:
            if self.phase != came_from:
                return False
            self.phase, self.error, self.detail, self.using = "start", "", "", row
            self.handed.clear()
        problem = ""
        try:
            child = start_with(row, ["--no-browser", "--port", str(self.port), "--handover", self.token])
            end = time.time() + 90
            while not self.handed.wait(0.1):
                if child.poll() is not None:
                    problem = f"It stopped with code {child.returncode} while starting."
                    break
                if time.time() > end:
                    child.kill()
                    problem = "It did not answer within 90 seconds."
                    break
        except OSError as exc:
            problem = str(exc)
        if not problem and not self.error:
            return True
        with self.lock:
            row.update(state="no", level="", note="does not start")
            self.phase, self.failed, self.detail = "scan" if came_from == "scan" else "ask", "start", self.error or problem
            self.error = f"{row['name']} has what is needed, but COPC Converter could not start with it."
        return False

    def ready(self, error: str) -> dict:
        """The Python that was started: it can run the app (it gets the files and, in a moment, the port) or not."""
        with self.lock:
            self.error = error
            if not error:
                self.phase = "done"
                save_engine(self.using)
            files = list(self.files)
        self.handed.set()
        if not error and self.release:
            self.release()
        return {"files": files}

    # ---- the download
    def download(self) -> None:
        with self.lock:
            if self.phase != "ask":
                return
            self.phase, self.error, self.detail, self.got, self.t0 = "download", "", "", 0, time.time()
            self.stop.clear()
        try:
            own = self._download()
        except Cancelled:
            with self.lock:
                self.phase = "ask"
            return
        except Exception as exc:
            with self.lock:
                self.phase, self.failed, self.error = "ask", "download", str(exc) or type(exc).__name__
                self.stop.set()                  # the other downloads
            return
        with self.lock:
            self.found = [own] + [r for r in self.found if r["kind"] != "own"]
        self.use(own, "check")

    def _download(self) -> dict:
        base = engine_base()
        if len(base) > 110:
            raise RuntimeError(f"The folder {base} is too deep for Windows path lengths.")
        try:
            os.makedirs(os.path.join(base, "pkgs"), exist_ok=True)
            os.makedirs(os.path.join(base, "tools"), exist_ok=True)
            free = shutil.disk_usage(base).free
        except OSError as exc:
            raise RuntimeError(f"Can't write to {base}: {exc}") from None
        if free < ENGINE_FREE:
            raise RuntimeError(f"The set-up needs {ENGINE_FREE / 1e9:.0f} GB free on {_drive(base) or base}; {free / 1e9:.1f} GB is free.")
        # A folder left over from a set-up that didn't finish is used again. One that is running (this page may be
        # shown by a damaged copy) stays until the new one works.
        for name in (f"engine-{ENGINE_ID}", *(f"engine-{ENGINE_ID}-{i}" for i in range(2, 9))):
            root = os.path.join(base, "envs", name)
            if not same_path(root, sys.prefix):
                shutil.rmtree(root, ignore_errors=True)
                if not os.path.exists(root):
                    break
        else:
            raise RuntimeError(f"Could not clear {os.path.join(base, 'envs')}. Close other COPC Converter windows and try again.")
        self.root = root
        jobs = [(CONDA_FORGE + p, n, h, os.path.join(base, "tools", p.replace("/", "_"))) for p, n, h in self.tools]
        jobs += [(CONDA_FORGE + p, n, h, os.path.join(base, "pkgs", p.split("/")[1])) for p, n, h in self.packages]
        wheel = os.path.join(base, "tools", self.wheel[0].rsplit("/", 1)[1])
        jobs.append((*self.wheel, wheel))
        with ThreadPoolExecutor(max_workers=6) as pool:
            futures = [pool.submit(self._fetch, *j) for j in jobs]
            try:
                for f in futures:
                    f.result()
            except BaseException:
                self.stop.set()
                raise
        with self.lock:
            self.phase = "install"
        self._install(base, root, wheel)
        with self.lock:
            self.phase = "check"
        own = {"python": python_in(root), "root": root, "kind": "own", "name": "Downloaded by COPC Converter", "bin": ""}
        info = probe(own, 300)                               # the first run is slow: antivirus looks at every file
        if info["level"] != "full":
            self.detail = info.get("error") or info.get("gdal_error") or info["note"]
            raise RuntimeError("Python was downloaded but it doesn't run on this PC. Antivirus or a company policy may be blocking it.")
        with open(os.path.join(root, "copc-engine.txt"), "w", encoding="utf-8") as fh:
            fh.write(ENGINE_ID)
        for name in () if self.keep else ("pkgs", "tools"):
            shutil.rmtree(os.path.join(base, name), ignore_errors=True)
        drop_leftovers(root)
        return {**own, "level": "full", "state": "full", "note": info["note"], "version": info["version"]}

    def _fetch(self, url: str, size: int, sha: str, dest: str) -> None:
        """Download one file, checked against its SHA-256. A file that arrived in an earlier attempt is kept."""
        if os.path.isfile(dest) and os.path.getsize(dest) == size and file_sha256(dest) == sha:
            with self.lock:
                self.got += size
            return
        part, why = dest + ".part", ""
        ways = [self._get, self._get, self._get, self._curl]
        while ways:
            way = ways.pop(0)
            if self.stop.is_set():
                raise Cancelled
            took = [0]
            try:
                if os.path.exists(part):
                    os.remove(part)
                way(url, part, took)
                if os.path.getsize(part) == size and file_sha256(part) == sha:
                    os.replace(part, dest)
                    return
                why = "the file arrived damaged"
            except Cancelled:
                raise
            except Exception as exc:
                why = str(getattr(exc, "reason", "") or exc) or type(exc).__name__
                if "CERTIFICATE" in why.upper() or "unknown url type" in why:
                    ways = [w for w in ways if w == self._curl]  # Windows' own curl uses Windows' certificates
            with self.lock:
                self.got -= took[0]
            if ways and self.stop.wait(1):
                raise Cancelled
        host = url.split("/")[2]
        raise RuntimeError(f"Could not download {url.rsplit('/', 1)[1]} from {host}: {why}")

    def _get(self, url: str, part: str, took: list) -> None:
        import urllib.request
        req = urllib.request.Request(url, headers={"User-Agent": f"COPC-Converter/{VERSION}"})
        with urllib.request.urlopen(req, timeout=30) as resp, open(part, "wb") as fh:
            while True:
                block = resp.read(1 << 16)
                if not block:
                    return
                if self.stop.is_set():
                    raise Cancelled
                fh.write(block)
                with self.lock:
                    self.got += len(block)
                    took[0] += len(block)

    def _curl(self, url: str, part: str, took: list) -> None:
        import urllib.request
        exe = shutil.which("curl")
        if not exe:
            raise RuntimeError("no secure connection")
        proxy = urllib.request.getproxies().get("https")
        cmd = [exe, "-sSfL", "--retry", "2", "-o", part, *(["--proxy", proxy] if proxy else []), url]
        # company networks often block the check for revoked certificates; an older curl doesn't know the option (code 2)
        for args in ([*cmd, "--ssl-revoke-best-effort"], cmd) if os.name == "nt" else (cmd,):
            proc = subprocess.Popen(args, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE,
                                    creationflags=CREATE_NO_WINDOW)
            while proc.poll() is None:
                if self.stop.wait(0.2):
                    proc.kill()
                    raise Cancelled
                with self.lock:
                    now = os.path.getsize(part) if os.path.exists(part) else 0
                    self.got, took[0] = self.got + now - took[0], now
            if proc.returncode != 2:
                break
        if proc.returncode:
            raise RuntimeError(proc.stderr.read().decode("utf-8", "replace").strip()[-300:] or f"curl stopped with code {proc.returncode}")
        with self.lock:
            now = os.path.getsize(part)
            self.got, took[0] = self.got + now - took[0], now

    def _install(self, base: str, root: str, wheel: str) -> None:
        import tarfile
        import zipfile
        tools = os.path.join(base, "tools")
        for path, _, _ in self.tools:
            with tarfile.open(os.path.join(tools, path.replace("/", "_")), "r:bz2") as tar:
                for m in tar.getmembers():
                    name = m.name.rsplit("/", 1)[-1]
                    if m.isfile() and (name.lower().endswith((".exe", ".dll")) or name == "micromamba"):
                        with tar.extractfile(m) as src, open(os.path.join(tools, name), "wb") as dst:
                            shutil.copyfileobj(src, dst)
                        os.chmod(os.path.join(tools, name), 0o755)
        with open(os.path.join(base, "tools", "packages.txt"), "w", encoding="ascii") as fh:
            fh.write("@EXPLICIT\n" + "".join(f"{CONDA_FORGE}{p}\n" for p, _, _ in self.packages))
        exe = os.path.join(tools, "micromamba" + (".exe" if os.name == "nt" else ""))
        env = {k: v for k, v in os.environ.items() if not k.upper().startswith(("CONDA", "MAMBA", "PYTHON"))}
        home = os.path.join(tools, "home")                    # it keeps notes in the home folder; keep them here
        os.makedirs(home, exist_ok=True)
        env.update(HOME=home, USERPROFILE=home)
        log = os.path.join(base, "setup.log")
        ok = False
        for offline in (["--offline"], []):                  # every package is here already; if not, let it fetch
            with open(log, "wb") as fh:
                self.proc = subprocess.Popen(
                    [exe, "create", "-y", "--no-rc", "--no-env", "--no-shortcuts", *offline,
                     "-r", base if base.isascii() else ".", "-n", os.path.basename(root), "-f", os.path.join("tools", "packages.txt")],
                    cwd=base, env=env, stdin=subprocess.DEVNULL, stdout=fh, stderr=subprocess.STDOUT, creationflags=CREATE_NO_WINDOW)
                if self.stop.is_set():
                    kill_tree(self.proc)
                code = self.proc.wait()
            self.proc = None
            if self.stop.is_set():
                raise Cancelled
            ok = code == 0 and os.path.isfile(python_in(root))
            if ok:
                break
            shutil.rmtree(root, ignore_errors=True)
        if not ok:
            with open(log, "r", encoding="utf-8", errors="replace") as fh:
                self.detail = fh.read()[-1500:].strip()
            raise RuntimeError("The download is complete but unpacking it failed.")
        site = os.path.join(root, "Lib", "site-packages")
        if os.name != "nt":
            import glob
            site = glob.glob(os.path.join(glob.escape(root), "lib", "python3.*", "site-packages"))[0]
        with zipfile.ZipFile(wheel) as z:
            z.extractall(site)

    def cancel(self) -> None:
        self.stop.set()
        proc = self.proc
        if proc is not None:
            kill_tree(proc)

    # ---- for the page
    def state(self) -> dict:
        base = engine_base()
        with self.lock:
            out = {"phase": self.phase, "error": self.error, "detail": self.detail, "failed": self.failed, "choose": self.choose,
                   "own": bool(own_root()) and not any(r["kind"] == "own" and r["state"] == "no" for r in self.found),
                   "found": [{k: r[k] for k in ("name", "python", "kind", "version", "state", "level", "note")} for r in self.found],
                   "got": min(self.got, self.total), "total": self.total, "disk": ENGINE_DISK, "folder": base,
                   "secs": time.time() - self.t0 if self.t0 else 0, "files": len(self.files)}
        if out["phase"] == "ask":
            out["free"] = _free(base)
        if out["phase"] == "install":
            def count(*sub, ext=""):
                try:
                    with os.scandir(os.path.join(base, *sub)) as it:
                        return sum(e.name.endswith(ext) if ext else e.is_dir() for e in it)
                except OSError:
                    return 0
            out["done"] = count("pkgs") + count("envs", os.path.basename(self.root), "conda-meta", ext=".json")
            out["steps"] = 2 * len(self.packages)
        return out


def serve_setup(files: list[str], no_browser: bool, want_port: int, choose: bool, wait: float) -> None:
    import base64
    import secrets
    from http.server import BaseHTTPRequestHandler
    from urllib.parse import parse_qs, urlparse

    token = secrets.token_urlsafe(18)
    fonts = {k: base64.b64decode(v) for k, v in FONTS.items()}
    lock_file = os.path.join(_data_dir(), "server.json")
    theme = load_settings().get("theme") or "dark"
    pages: dict[str, float] = {}
    life = {"start": time.time(), "closed": 0.0}
    style = HTML_PAGE.split("<style>", 1)[1].split("</style>", 1)[0]
    sprite = HTML_PAGE[HTML_PAGE.index('<svg class="sprite"'):HTML_PAGE.index('<header class="top">')]
    html = (SETUP_PAGE.replace("__STYLE__", style).replace("__SPRITE__", sprite).replace("__LOGO__", LOGO_SVG)
            .replace("__TOKEN__", token).replace("__VERSION__", VERSION).replace("__THEME__", "light" if theme == "light" else "dark"))

    class Handler(BaseHTTPRequestHandler):
        server_version = "COPCConverter/2"

        def log_message(self, *args):
            pass

        def _send(self, code, body, ctype, cache="no-store"):
            self.send_response(code)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", cache)
            self.send_header("X-Content-Type-Options", "nosniff")
            self.end_headers()
            self.wfile.write(body)

        def _json(self, obj, code=200):
            self._send(code, json.dumps(obj, ensure_ascii=False).encode("utf-8"), "application/json; charset=utf-8")

        def _host_ok(self):
            return (self.headers.get("Host") or "").split(":")[0] in ("127.0.0.1", "localhost")

        def do_GET(self):
            path = urlparse(self.path).path
            if not self._host_ok():
                return self._json({"error": "forbidden"}, 403)
            if path in ("/", "/index.html"):
                return self._send(200, html.encode("utf-8"), "text/html; charset=utf-8")
            if path == "/api/who":
                return self._json({"setup": True})
            if path in ("/favicon.ico", "/favicon.svg"):
                return self._send(200, FAVICON_SVG.encode("utf-8"), "image/svg+xml", "max-age=86400")
            if path.startswith("/f/") and path[3:] in fonts:
                return self._send(200, fonts[path[3:]], "font/woff2" if path.endswith(".woff2") else "font/woff", "max-age=31536000, immutable")
            return self._json({"error": "not found"}, 404)

        def do_POST(self):
            url = urlparse(self.path)
            if not self._host_ok():
                return self._json({"error": "forbidden"}, 403)
            if url.path == "/api/bye":
                qs = parse_qs(url.query)
                if qs.get("t", [""])[0] == token:
                    pages.pop(qs.get("page", ["?"])[0], None)
                    life["closed"] = time.time()
                return self._json({"ok": True})
            if self.headers.get("X-Token") != token:
                return self._json({"error": "forbidden"}, 403)
            n = int(self.headers.get("Content-Length") or 0)
            try:
                b = json.loads(self.rfile.read(n).decode("utf-8") or "{}") if n else {}
                return self._json(route(url.path, b))
            except Exception as exc:
                return self._json({"error": str(exc) or type(exc).__name__}, 400)

    def route(path, b):
        if path == "/api/ping":
            if b.get("page"):
                pages[b["page"]] = time.time()
            return {"ok": True}
        if path == "/api/state":
            return setup.state()
        if path == "/api/ready":           # from the Python that was started
            return setup.ready(b.get("error") or "")
        if path == "/api/queue":           # a second launch handing over its files
            with setup.lock:
                setup.files += [f for f in b.get("files") or [] if f not in setup.files]
            return {"ok": True}
        if path == "/api/download":
            threading.Thread(target=setup.download, daemon=True).start()
            return {"ok": True}
        if path == "/api/cancel":
            setup.cancel()
            return {"ok": True}
        if path == "/api/scan":
            if setup.phase == "ask":
                threading.Thread(target=setup.scan, daemon=True).start()
            return {"ok": True}
        if path == "/api/use":
            row = next(r for r in setup.found if r["python"] == b.get("python") and r["level"])
            threading.Thread(target=setup.use, args=(row, "ask"), daemon=True).start()
            return {"ok": True}
        raise ValueError("unknown request " + path)

    def release():                         # after the answer to /api/ready has gone out
        threading.Timer(0.4, server.shutdown).start()

    server = local_server(want_port, Handler, wait)
    port = server.server_address[1]
    setup = Setup(files, choose, port, token, release)
    try:
        os.makedirs(_data_dir(), exist_ok=True)
        with open(lock_file, "w", encoding="utf-8") as fh:
            json.dump({"port": port, "token": token, "pid": os.getpid(), "version": VERSION}, fh)
    except OSError:
        pass
    url = f"http://127.0.0.1:{port}/"
    if sys.stdout:
        print(f"{APP} {VERSION} set-up at {url}", flush=True)
    threading.Thread(target=setup.scan, daemon=True).start()

    def watchdog():
        seen = False
        while not setup.handed.is_set() or setup.phase != "done":
            time.sleep(1)
            now = time.time()
            for pid, t in list(pages.items()):
                if now - t > SILENT_S:
                    pages.pop(pid, None)
                    life["closed"] = now
            seen = seen or bool(pages)
            if (not seen and now - life["start"] > FIRST_WINDOW_S) or (seen and not pages and now - life["closed"] > GRACE_S):
                setup.cancel()
                server.shutdown()
                return

    threading.Thread(target=watchdog, daemon=True).start()
    if not no_browser or port != want_port:
        threading.Timer(0.1, open_window, args=(url, load_settings().get("window") or {})).start()
    try:
        server.serve_forever(poll_interval=0.1)
    except KeyboardInterrupt:
        setup.cancel()
    drop_lock_file(lock_file)
    server.server_close()                  # lets go of the port for the Python that takes over
    deadline = time.time() + 5
    while setup.proc is not None and time.time() < deadline:
        time.sleep(0.1)


def drop_lock_file(path: str) -> None:
    try:
        with open(path, "r", encoding="utf-8") as fh:
            mine = json.load(fh).get("pid") == os.getpid()
        if mine:
            os.remove(path)
    except Exception:
        pass


def hand_to_running(files: list[str], no_browser: bool) -> bool:
    """One window per machine: a second launch hands its files to the running one and shows it."""
    try:
        with open(os.path.join(_data_dir(), "server.json"), "r", encoding="utf-8") as fh:
            info = json.load(fh)
        if info.get("version") == VERSION and _post(info, "/api/ping", {}).get("ok"):
            if files:
                _post(info, "/api/queue", {"files": files})
            if not no_browser:
                open_window(f"http://127.0.0.1:{info['port']}/", load_settings().get("window"))
            return True
    except Exception:
        pass
    return False


def gui_main() -> None:
    args = sys.argv[1:]
    no_browser = "--no-browser" in args
    port = int(args[args.index("--port") + 1]) if "--port" in args else DEFAULT_PORT
    before = {"port": port, "token": args[args.index("--handover") + 1]} if "--handover" in args else None
    choose = "--choose-python" in args
    files = [os.path.abspath(a) for a in args if not a.startswith("--") and os.path.exists(a)]
    if before is None:
        if hand_to_running(files, no_browser):
            return
        last = load_engine()
        if last and not choose and not os.environ.get("COPC_ENGINE") and not same_path(last["root"], sys.prefix):
            try:
                child = start_with(last, args)
                child.wait(1.5)
                if child.returncode == 0:
                    return
            except subprocess.TimeoutExpired:
                return                      # still running, so it has taken over
            except OSError:
                pass
    # On which terms can this Python run the app? One without PDAL or GDAL only runs it if it was chosen.
    problem = "" if level_here() else "a package is missing"
    if not problem and not choose:
        last = load_engine()
        if before is None and level_here() == "basic" and not (last and same_path(last["root"], sys.prefix)):
            problem = "no PDAL or GDAL"
        try:
            for name in BASIC_MODULES[:3]:
                __import__(name)
        except Exception as exc:
            problem = f"{type(exc).__name__}: {exc}"
    if before is not None:
        files += _post(before, "/api/ready", {"error": "" if choose else problem}).get("files") or []
    if choose or (problem and before is None):
        serve_setup(files, no_browser, port, choose, 10 if before else 0)
    elif not problem:
        serve(files, no_browser, port, 10 if before else 0)


# ---- the page ------------------------------------------------------------------------------------------
LOGO_SVG = '<g fill="#b6c0cb"><circle cx="11.5" cy="17.5" r="3.2"/><circle cx="20.5" cy="14" r="2.5" fill-opacity="0.58"/><circle cx="8" cy="28.5" r="2.6" fill-opacity="0.65"/><circle cx="17" cy="27" r="3.5"/><circle cx="11.5" cy="39.5" r="3.3" fill-opacity="0.86"/><circle cx="21" cy="38" r="2.5" fill-opacity="0.58"/><circle cx="8.5" cy="49.5" r="2.4" fill-opacity="0.52"/><circle cx="18" cy="49" r="3.1"/></g><path d="M24 32 H29.5 M26.7 28.4 L30.3 32 L26.7 35.6" fill="none" stroke="#fa1228" stroke-width="3.6" stroke-linecap="round" stroke-linejoin="round"/><polygon points="44.5,17 56.5,24 56.5,38 44.5,45 32.5,38 32.5,24" fill="#fa1228" fill-opacity="0.16" stroke="#fa1228" stroke-width="3.6" stroke-linejoin="round"/><path d="M32.5 24 L44.5 31 L56.5 24 M44.5 31 V45" fill="none" stroke="#fa1228" stroke-width="3.1" stroke-linecap="round" stroke-linejoin="round"/><polygon points="44.5,24 50.5,27.5 50.5,34.5 44.5,38 38.5,34.5 38.5,27.5" fill="#fa1228"/><circle cx="44.5" cy="31" r="2.1" fill="#ffffff"/>'
FAVICON_SVG = '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 64 64"><g fill="#b6c0cb"><circle cx="11.5" cy="17.5" r="3.2"/><circle cx="20.5" cy="14" r="2.5" fill-opacity="0.58"/><circle cx="8" cy="28.5" r="2.6" fill-opacity="0.65"/><circle cx="17" cy="27" r="3.5"/><circle cx="11.5" cy="39.5" r="3.3" fill-opacity="0.86"/><circle cx="21" cy="38" r="2.5" fill-opacity="0.58"/><circle cx="8.5" cy="49.5" r="2.4" fill-opacity="0.52"/><circle cx="18" cy="49" r="3.1"/></g><path d="M24 32 H29.5 M26.7 28.4 L30.3 32 L26.7 35.6" fill="none" stroke="#fa1228" stroke-width="3.6" stroke-linecap="round" stroke-linejoin="round"/><polygon points="44.5,17 56.5,24 56.5,38 44.5,45 32.5,38 32.5,24" fill="#fa1228" fill-opacity="0.16" stroke="#fa1228" stroke-width="3.6" stroke-linejoin="round"/><path d="M32.5 24 L44.5 31 L56.5 24 M44.5 31 V45" fill="none" stroke="#fa1228" stroke-width="3.1" stroke-linecap="round" stroke-linejoin="round"/><polygon points="44.5,24 50.5,27.5 50.5,34.5 44.5,38 38.5,34.5 38.5,27.5" fill="#fa1228"/><circle cx="44.5" cy="31" r="2.1" fill="#ffffff"/></svg>'

HTML_PAGE = r'''<!doctype html>
<html lang="en" data-theme="dark">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>COPC Converter</title>
<link rel="icon" href="/favicon.svg" type="image/svg+xml">
<style>
/* COPC Converter. Instrument-panel layout, as in the other GeoTools: neutral greys with no hue in the chrome,
   frosted cards on a flat ground, hairline-ruled rows, large light numerals, colour kept for state, one accent blue
   for what is active. Two cards: the queue (left) and the settings with the run (right). Outfit sets the interface
   and every figure; Geist Mono sets paths and times. */
@font-face { font-family: "Outfit"; src: url(/f/outfit.woff) format("woff"); font-weight: 100 900; font-display: block; }
@font-face { font-family: "Geist Mono"; src: url(/f/geistmono.woff2) format("woff2"); font-weight: 400 600; font-display: block; }
:root {
  --ground: #0a1318; --surface: #16212a; --raised: #22313b; --raised-2: #2b3c47; --seg-on: #3a4d59; --control: #6a808c;
  --glass: rgba(18, 28, 34, .86); --glass-strong: rgba(18, 28, 34, .96); --hover: rgba(255, 255, 255, .05); --press: rgba(255, 255, 255, .09);
  --border: rgba(255, 255, 255, .10); --rule: rgba(255, 255, 255, .07); --track: rgba(255, 255, 255, .10);
  --text: #edf2f5; --text-2: #c6d0d6; --muted: #9aaab3; --faint: #8a9aa3;
  --accent: #edf2f5; --on-accent: #0e1b24; --brand: #fa1228; --red: #d42029; --red-hi: #e0333c; --accent-hi: #ffffff; --accent-ink: #edf2f5; --accent-soft: rgba(182, 192, 203, .14);
  --positive: #3fae70; --negative: #e5584d; --warning: #d99a2b;
  --pos-bg: #183229; --pos-ink: #63cf94; --neg-bg: #35211f; --neg-ink: #ff8f85;
  --warn-bg: #302a1c; --warn-ink: #f0b657; --neu-bg: rgba(182, 192, 203, .13); --neu-ink: #c6d0d6;
  --shadow: 0 18px 44px rgba(0, 0, 0, .45), 0 2px 6px rgba(0, 0, 0, .3); --shadow-sm: 0 6px 18px rgba(0, 0, 0, .3); --scrim: rgba(5, 10, 13, .62);
  --blur: saturate(1.4) blur(18px);
  --font: "Outfit", system-ui, -apple-system, "Segoe UI", sans-serif;
  --mono: "Geist Mono", "Cascadia Mono", Consolas, monospace;
  --r-card: 16px; --r-ctl: 10px; --gap: 12px; --ctl: 34px;
  --ease: cubic-bezier(.2, .7, .2, 1); --ease-out: cubic-bezier(.16, 1, .3, 1);
  color-scheme: dark;
}
:root[data-theme="light"] {
  --ground: #e6ebee; --surface: #ffffff; --raised: #e9edf0; --raised-2: #dde4e8; --seg-on: #ffffff; --control: #7c8993;
  --glass: rgba(255, 255, 255, .88); --glass-strong: rgba(251, 252, 252, .97); --hover: rgba(14, 27, 36, .05); --press: rgba(14, 27, 36, .085);
  --border: #dde3e7; --rule: #e8ecef; --track: #dde4e8;
  --text: #0e1b24; --text-2: #344550; --muted: #56636c; --faint: #5e6b74;
  --accent: #0e1b24; --on-accent: #ffffff; --brand: #e0242d; --red: #d42029; --red-hi: #bb1c24; --accent-hi: #344550; --accent-ink: #0e1b24; --accent-soft: #e6ecf0;
  --positive: #2e8b57; --negative: #cf3a2e; --warning: #cf8b1d;
  --pos-bg: #e4f1e8; --pos-ink: #1d7543; --neg-bg: #fbe7e5; --neg-ink: #b42318; --warn-bg: #f8eedc; --warn-ink: #8a5300; --neu-bg: #e9edf0; --neu-ink: #344550;
  --shadow: 0 18px 50px rgba(14, 27, 36, .20), 0 2px 8px rgba(14, 27, 36, .08); --shadow-sm: 0 1px 2px rgba(14, 27, 36, .06), 0 10px 30px rgba(14, 27, 36, .10); --scrim: rgba(14, 27, 36, .34);
  color-scheme: light;
}
*, *::before, *::after { box-sizing: border-box; }
html, body { margin: 0; height: 100%; }
body { background: var(--ground); color: var(--text); font: 400 13px/1.45 var(--font); font-feature-settings: "tnum"; -webkit-font-smoothing: antialiased;
  display: flex; flex-direction: column; overflow: hidden; }
[hidden] { display: none !important; }
button, select, input { font: inherit; color: inherit; }
button { cursor: pointer; }
button:disabled { cursor: default; opacity: .45; }
:focus-visible { outline: 2px solid var(--accent); outline-offset: 2px; border-radius: 6px; }
::selection { background: var(--accent-soft); }
::-webkit-scrollbar { width: 10px; height: 10px; }
::-webkit-scrollbar-thumb { background: var(--raised-2); border: 3px solid transparent; background-clip: padding-box; border-radius: 999px; }
::-webkit-scrollbar-thumb:hover { background-color: var(--control); }
::-webkit-scrollbar-track, ::-webkit-scrollbar-corner { background: transparent; }
.sprite { position: absolute; width: 0; height: 0; overflow: hidden; }
svg use { pointer-events: none; }
.ic { width: 16px; height: 16px; flex: none; fill: none; stroke: currentColor; stroke-width: 1.8; stroke-linecap: round; stroke-linejoin: round; }
.mono { font-family: var(--mono); font-size: 11.8px; }
.tipd { cursor: help; text-decoration: underline dotted var(--faint); text-underline-offset: 3px; text-decoration-thickness: 1px; }
kbd { display: inline-grid; place-items: center; min-width: 22px; height: 20px; padding: 0 5px; border-radius: 6px; background: var(--press); color: var(--text-2); font: 500 11px/1 var(--font); }

/* ---------- top bar ---------- */
.top { height: 58px; flex: none; display: flex; align-items: center; gap: 6px; padding: 0 14px 0 20px; min-width: 0; }
.brand { display: flex; align-items: center; gap: 11px; flex: none; user-select: none; }
.logo { width: 34px; height: 34px; flex: none; display: block; }
.brand h1 { margin: 0; font-size: 17px; line-height: 20px; font-weight: 600; letter-spacing: -.01em; white-space: nowrap; }
.stats { display: flex; align-items: center; margin-left: 26px; min-width: 0; overflow: hidden; }
.stat { display: inline-flex; align-items: baseline; gap: 6px; height: 36px; padding: 0 13px 0 0; margin-right: 13px; font-size: 12px; color: var(--muted); white-space: nowrap; flex: none; line-height: 36px; }
.stat + .stat { padding-left: 13px; border-left: 1px solid var(--border); }
.stat b { font-weight: 300; font-size: 23px; line-height: 1; letter-spacing: -.02em; color: var(--text); font-variant-numeric: tabular-nums; }
.stat.ok b { color: var(--pos-ink); }
.stat.err b { color: var(--neg-ink); }
.top .sp { flex: 1; }
.top .btn.icon { width: 36px; height: 36px; border-radius: 11px; }
.top .btn.icon .ic { width: 18px; height: 18px; }
.top .btn.primary { min-width: 118px; }
:root[data-theme="light"] .top .btn:not(.primary):not(.stop):not(.icon) { background: var(--surface); }
:root[data-theme="light"] .top .btn:not(.primary):not(.stop):not(.icon):hover:not(:disabled) { background: var(--raised-2); }

/* ---------- controls ---------- */
.btn { height: var(--ctl); display: inline-flex; align-items: center; justify-content: center; gap: 7px; border: 0; background: var(--raised); border-radius: var(--r-ctl);
  padding: 0 14px; font-size: 13px; font-weight: 500; white-space: nowrap; color: var(--text); flex: none; transition: background .15s, color .15s, transform .1s; }
.btn:hover:not(:disabled) { background: var(--raised-2); }
.btn:active:not(:disabled) { transform: scale(.98); }
.btn.primary { background: var(--red); color: #fff; }
.btn.primary:hover:not(:disabled) { background: var(--red-hi); }
.btn.primary:disabled { background: var(--raised); color: var(--muted); opacity: 1; }
.btn.stop { background: var(--neg-bg); color: var(--neg-ink); }
.btn.stop:hover:not(:disabled) { background: var(--neg-bg); filter: brightness(1.15); }
.btn.ghost { background: transparent; color: var(--muted); padding: 0 11px; }
.btn.ghost:hover:not(:disabled) { color: var(--text); background: var(--hover); }
.btn.icon { width: var(--ctl); padding: 0; }
.btn.sm { height: 28px; font-size: 12px; padding: 0 10px; gap: 6px; }
.btn.sm .ic { width: 14px; height: 14px; }
.btn.icon.sm { width: 28px; padding: 0; }
.btn.wide { width: 100%; }
.seg { display: inline-flex; padding: 3px; gap: 2px; background: var(--raised); border-radius: 11px; flex: none; }
.seg button { height: 26px; border: 0; background: transparent; padding: 0 10px; font-size: 12.5px; font-weight: 500; color: var(--muted); border-radius: 8px; white-space: nowrap;
  transition: color .15s, background .2s, box-shadow .2s; }
.seg button:hover { color: var(--text); }
.seg button[aria-pressed="true"] { background: var(--seg-on); color: var(--text); box-shadow: 0 1px 3px rgba(0, 0, 0, .2); }
.seg.sm button { height: 22px; padding: 0 9px; font-size: 11.5px; }
select { height: 30px; border: 0; border-radius: 9px; background: var(--raised); padding: 0 8px; font-size: 12.5px; font-weight: 500; color: var(--text); cursor: pointer; min-width: 0; }
select:hover { background: var(--raised-2); }
input:not([type]), input[type="text"] { height: 30px; border: 0; border-radius: 9px; background: var(--raised); padding: 0 9px; font-size: 13px; color: var(--text); min-width: 0; outline: none; }
input:not([type]):focus, input[type="text"]:focus { box-shadow: inset 0 0 0 1.5px var(--accent); }
input.bad { box-shadow: inset 0 0 0 1.5px var(--negative) !important; }
input::placeholder { color: var(--faint); }
.toggle { position: relative; width: 34px; height: 20px; flex: none; appearance: none; -webkit-appearance: none; margin: 0; background: var(--control); border-radius: 999px; cursor: pointer; transition: background .2s; }
.toggle::after { content: ""; position: absolute; left: 3px; top: 3px; width: 14px; height: 14px; border-radius: 50%; background: #fff; transition: transform .2s var(--ease-out); box-shadow: 0 1px 2px rgba(0, 0, 0, .3); }
.toggle:checked { background: var(--accent); }
.toggle:checked::after { transform: translateX(14px); background: var(--on-accent); }
.toggle:disabled { opacity: .45; cursor: default; }
.tag { display: inline-block; font-size: 10.5px; line-height: 17px; padding: 0 7px; border-radius: 99px; background: var(--neu-bg); color: var(--neu-ink); white-space: nowrap; font-weight: 500; }
.tag.ok { background: var(--pos-bg); color: var(--pos-ink); }
.tag.err { background: var(--neg-bg); color: var(--neg-ink); }
.tag.warn { background: var(--warn-bg); color: var(--warn-ink); }
.tag.acc { background: var(--accent-soft); color: var(--accent-ink); }

/* ---------- the two cards ---------- */
main { flex: 1; min-height: 0; padding: 0 14px 14px; display: grid; grid-template-columns: minmax(0, 1fr) 348px; gap: var(--gap); }
.pane { position: relative; background: var(--glass); border: 1px solid var(--border); border-radius: var(--r-card); box-shadow: var(--shadow-sm);
  -webkit-backdrop-filter: var(--blur); backdrop-filter: var(--blur); display: flex; flex-direction: column; min-width: 0; min-height: 0; overflow: hidden; }
.pane-h { display: flex; align-items: center; gap: 8px; padding: 0 10px 0 18px; height: 52px; flex: none; border-bottom: 1px solid var(--border); }
.pane-h h2 { margin: 0; font-size: 14px; font-weight: 500; }
.pane-h .count { font-size: 12px; color: var(--faint); }
.sp { flex: 1; }
.scroll { flex: 1; min-height: 0; overflow-y: auto; overflow-x: hidden; }

/* queue table */
.tbl-wrap { flex: 1; min-height: 0; overflow: auto; }
.tbl { width: 100%; border-collapse: collapse; font-size: 12.5px; font-variant-numeric: tabular-nums; table-layout: fixed; }
.tbl th { position: sticky; top: 0; z-index: 1; background: var(--surface); color: var(--muted); font-weight: 500; font-size: 11.3px; text-align: right; padding: 7px 10px; white-space: nowrap; border-bottom: 1px solid var(--border); }
.tbl td { padding: 0 10px; height: 46px; text-align: right; white-space: nowrap; border-bottom: 1px solid var(--rule); overflow: hidden; text-overflow: ellipsis; }
.tbl th.l, .tbl td.l { text-align: left; }
.tbl col.c-st { width: 40px; } .tbl col.c-pts { width: 92px; } .tbl col.c-size { width: 84px; } .tbl col.c-fmt { width: 122px; }
.tbl col.c-crs { width: 132px; } .tbl col.c-status { width: 30%; } .tbl col.c-act { width: 76px; }
.tbl th:first-child, .tbl td:first-child { padding: 0 0 0 16px; text-align: left; }
.tbl tbody tr { cursor: default; }
.tbl tbody tr:hover td { background: var(--hover); }
.tbl tbody tr.sel td { background: var(--accent-soft); }
.two { display: flex; flex-direction: column; line-height: 1.3; min-width: 0; }
.two > * { overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.two b { font-weight: 500; font-size: 12.8px; }
.two small { color: var(--faint); font-size: 11.2px; }
.two.odd small { color: var(--warn-ink); }
/* folders are cut at the start, so the folder the file is in stays readable */
.two small.lpath { direction: rtl; text-align: left; }
.no-tr *, .no-tr *::before, .no-tr *::after { transition: none !important; }
.tbl td.r .two { align-items: flex-end; }
.k { color: var(--muted); }
.st { width: 18px; height: 18px; display: block; }
.st.ok { color: var(--pos-ink); } .st.err { color: var(--neg-ink); } .st.warn { color: var(--warn-ink); } .st.mute { color: var(--faint); } .st.acc { color: var(--accent-ink); }
.spin { width: 16px; height: 16px; border-radius: 50%; border: 2px solid var(--track); border-top-color: var(--accent); animation: spin .8s linear infinite; margin-left: 1px; }
@keyframes spin { to { transform: rotate(360deg); } }
.s-ok { color: var(--pos-ink); font-weight: 500; } .s-err { color: var(--neg-ink); font-weight: 500; } .s-warn { color: var(--warn-ink); }
.s-run { color: var(--accent-ink); font-weight: 500; } .s-mute { color: var(--muted); }
.bar { height: 4px; border-radius: 99px; background: var(--track); overflow: hidden; margin: 3px 0 5px; }
.bar i { display: block; height: 100%; width: 0; background: var(--accent); border-radius: 99px; transition: width .4s var(--ease); }
.bar.ok i { background: var(--positive); }
.prog-l { display: flex; gap: 8px; font-size: 11.3px; color: var(--muted); }
.prog-l span:first-child { flex: 1; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; color: var(--text-2); }
.acts { display: flex; justify-content: flex-end; gap: 2px; opacity: 0; transition: opacity .12s; }
tr:hover .acts, tr.sel .acts, .acts:focus-within { opacity: 1; }
.acts .btn { background: transparent; color: var(--muted); }
.acts .btn:hover:not(:disabled) { background: var(--press); color: var(--text); }
.acts .btn.danger:hover:not(:disabled) { background: var(--neg-bg); color: var(--neg-ink); }
.dim { opacity: .55; }

/* the empty queue */
.empty { position: absolute; inset: 52px 0 0; display: flex; align-items: center; justify-content: center; padding: 30px; text-align: center; }
.empty-card { max-width: 470px; display: flex; flex-direction: column; align-items: center; }
.empty .big { width: 58px; height: 58px; margin-bottom: 16px; }
.empty h3 { margin: 0 0 8px; font-size: 21px; font-weight: 400; }
.empty p { margin: 0 0 18px; color: var(--muted); line-height: 1.55; }
.empty p.small { font-size: 12px; color: var(--faint); margin: 16px 0 0; }
.row-btns { display: flex; gap: 8px; justify-content: center; }

/* details of the selected file */
.detail { flex: none; border-top: 1px solid var(--border); padding: 12px 16px 14px 18px; max-height: 44%; overflow-y: auto; }
.d-h { display: flex; align-items: center; gap: 8px; margin: 0 -4px 10px 0; min-width: 0; }
.d-h h3 { margin: 0; font-size: 15px; font-weight: 500; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; min-width: 0; }
.dgrid { display: grid; grid-template-columns: repeat(4, minmax(0, 1fr)); gap: 9px 14px; }
.dgrid div { font-size: 11px; color: var(--muted); min-width: 0; }
.dgrid b { display: block; font-size: 16px; font-weight: 300; color: var(--text); line-height: 1.35; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; font-variant-numeric: tabular-nums; }
.dgrid b small { font-size: 11.5px; color: var(--muted); font-weight: 400; margin-left: 3px; }
.d-row { display: grid; grid-template-columns: 74px minmax(0, 1fr); gap: 4px 10px; margin-top: 12px; font-size: 12px; align-items: baseline; }
.d-row > span { color: var(--muted); font-size: 11px; }
.d-row code { font-family: var(--mono); font-size: 11.3px; color: var(--text-2); word-break: break-all; }
.pg { padding: 2px 0 14px; margin-bottom: 12px; border-bottom: 1px solid var(--rule); }
.pg-t { display: flex; align-items: baseline; gap: 14px; }
.pg-t b { font-size: 28px; font-weight: 300; line-height: 1.1; letter-spacing: -.02em; font-variant-numeric: tabular-nums; }
.pg-t b small { font-size: 15px; color: var(--muted); }
.pg-t span { font-size: 12.5px; color: var(--text-2); }
.pg-t span:last-child { margin-left: auto; color: var(--muted); font-variant-numeric: tabular-nums; }
.pg-s { display: grid; grid-auto-flow: column; grid-auto-columns: minmax(0, 1fr); gap: 8px; margin: 12px 0 14px; }
.pg-s .bar { margin: 0 0 7px; height: 5px; }
.pg-s b { display: block; font-size: 12.5px; font-weight: 500; color: var(--text); white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
.pg-s small { font-size: 11.3px; color: var(--muted); font-variant-numeric: tabular-nums; }
.pg-s .next b, .pg-s .skip b { color: var(--muted); font-weight: 400; }
.pg svg.gr { display: block; width: 100%; height: 44px; margin: 12px 0 0; }
.pg svg.gr polyline { fill: none; stroke: var(--accent); stroke-width: 1.6; vector-effect: non-scaling-stroke; stroke-linejoin: round; }
.pg svg.gr polygon { fill: var(--accent); opacity: .1; }
.pg-l { font-size: 12px; color: var(--text-2); margin-top: 8px; }
.held { margin: 8px 0 12px; font-size: 12.3px; color: var(--text-2); }
.log-c { text-align: right; line-height: 1; }
.log { margin: 0; padding: 6px 0; list-style: none; border-radius: 10px; background: var(--raised); max-height: 150px; overflow-y: auto; }
.log li { display: grid; grid-template-columns: 52px minmax(0, 1fr); gap: 8px; padding: 2px 10px; font-size: 11.8px; color: var(--text-2); line-height: 1.45; }
.log li time { font-family: var(--mono); font-size: 11px; color: var(--faint); text-align: right; }
.err-box { margin-top: 10px; padding: 8px 11px; border-radius: 9px; background: var(--neg-bg); color: var(--neg-ink); font-size: 12px; line-height: 1.45; word-break: break-word; }

/* settings card: sections of hairline-ruled rows */
.side .scroll { padding-bottom: 6px; }
.sec { padding: 2px 0 8px; border-bottom: 1px solid var(--border); }
.sec-h { display: flex; align-items: center; gap: 8px; padding: 13px 16px 6px 18px; }
.sec-h h2 { margin: 0; font-size: 14px; line-height: 20px; font-weight: 500; }
.sec.fold > .sec-h { width: 100%; border: 0; background: none; text-align: left; padding: 13px 16px 7px 12px; gap: 6px; color: var(--text); }
.sec.fold > .sec-h:hover { background: var(--hover); }
.sec.fold > .sec-h .chev { width: 14px; height: 14px; stroke: var(--muted); stroke-width: 2; transform: rotate(90deg); transition: transform .2s var(--ease); }
.sec.fold > .sec-h .sum { margin-left: auto; font-size: 11.5px; color: var(--faint); white-space: nowrap; opacity: 0; transition: opacity .15s; }
.sec.fold.closed { padding-bottom: 0; }
.sec.fold.closed > .sec-h { padding-bottom: 13px; }
.sec.fold.closed > .sec-h .chev { transform: none; }
.sec.fold.closed > .sec-h .sum { opacity: 1; }
.sec.fold.closed > .sec-b { display: none; }
.prow { display: flex; align-items: center; gap: 10px; min-height: 40px; padding: 5px 14px 5px 18px; border-top: 1px solid var(--rule); }
.prow:first-child { border-top: 0; }
.prow > label, .prow > .lbl { flex: 1; min-width: 0; color: var(--text-2); font-size: 12.8px; line-height: 1.3; }
.prow > label small, .prow > .lbl small { display: block; color: var(--faint); font-size: 11.2px; margin-top: 1px; }
.prow.dis > label, .prow.dis > .lbl { opacity: .5; }
.prow select { max-width: 150px; }
.pick #aoiPath { direction: ltr; }
.aoi { border-top: 1px solid var(--rule); padding: 7px 14px 8px 18px; }
.aoi:first-child { border-top: 0; }
.aoi + .aoi, .aoi { display: grid; gap: 4px; }
.aoi-t { display: flex; align-items: center; gap: 6px; }
.aoi-t b { flex: 1; min-width: 0; font-size: 12.8px; font-weight: 500; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
.aoi-l { display: flex; align-items: center; gap: 10px; font-size: 12px; color: var(--text-2); }
.aoi-l select { flex: 1; min-width: 0; }
.aoi small { font-size: 11.5px; color: var(--faint); line-height: 1.45; }
#aois:not(:empty) + .prow { border-top: 1px solid var(--rule); }
.fix { display: flex; align-items: center; gap: 12px; }
.fix .two { flex: 0 1 auto; }
.fix .btn { flex: none; }
.clip-p { display: flex; align-items: center; gap: 10px; flex-wrap: wrap; }
.clip-p select { max-width: 380px; min-width: 200px; }
.clip-p span { color: var(--text-2); }
.pick { display: flex; gap: 6px; flex: 1; min-width: 0; }
.pick .path { flex: 1; min-width: 0; height: 30px; line-height: 30px; padding: 0 10px; border-radius: 9px; background: var(--raised); font: 400 11.5px/30px var(--mono); color: var(--text-2);
  white-space: nowrap; overflow: hidden; text-overflow: ellipsis; direction: rtl; text-align: left; cursor: pointer; }
.pick .path.none { color: var(--faint); font-family: var(--font); font-size: 12.5px; direction: ltr; }
.epsg { display: inline-flex; align-items: center; background: var(--raised); border-radius: 9px; height: 30px; flex: none; transition: box-shadow .15s; }
.epsg:focus-within { box-shadow: inset 0 0 0 1.5px var(--accent); }
.epsg.bad { box-shadow: inset 0 0 0 1.5px var(--negative); }
.epsg span { padding: 0 0 0 10px; color: var(--muted); font-size: 12px; }
.epsg input { width: 92px; height: 30px; background: transparent !important; box-shadow: none !important; padding: 0 10px 0 5px; font-variant-numeric: tabular-nums; }
.note { margin: 2px 14px 4px 18px; font-size: 11.5px; color: var(--faint); line-height: 1.45; }
.note.warn { color: var(--warn-ink); }
.drives { display: grid; gap: 10px; padding: 4px 16px 6px 18px; }
.drv { display: grid; gap: 4px; }
.drv-t { display: flex; align-items: baseline; gap: 8px; font-size: 12.5px; }
.drv-t b { font-weight: 500; }
.drv-t .sp + span { color: var(--muted); font-size: 11.8px; }
.drv .bar { margin: 0; height: 5px; position: relative; }
.drv .bar i { background: var(--accent); }
.drv.low .bar i { background: var(--negative); }
.drv small { font-size: 11.2px; color: var(--faint); }
.drv.low small { color: var(--neg-ink); }

/* the run, at the foot of the settings card */
.run { flex: none; border-top: 1px solid var(--border); padding: 14px 16px 16px 18px; display: grid; gap: 9px; }
.run-n { display: flex; align-items: baseline; gap: 10px; }
.run-n b { font-size: 30px; font-weight: 300; line-height: 1; letter-spacing: -.02em; font-variant-numeric: tabular-nums; }
.run-n b small { font-size: 15px; color: var(--muted); margin-left: 1px; }
.run-n span { color: var(--muted); font-size: 12px; line-height: 1.35; }
.run .bar { height: 6px; margin: 0; }
.run .bar i { background: var(--brand); }
.run p { margin: 0; font-size: 12px; color: var(--muted); line-height: 1.5; }
.run.ok .run-n b { color: var(--pos-ink); }

/* ---------- overlays ---------- */
.drop { position: fixed; inset: 0; z-index: 50; background: var(--scrim); display: grid; place-items: center; pointer-events: none; }
.drop div { display: flex; flex-direction: column; align-items: center; gap: 6px; padding: 26px 44px; border: 2px dashed var(--accent); border-radius: 18px; background: var(--glass-strong); font-size: 18px; }
.drop small { font-size: 12.5px; color: var(--muted); }
.drop .ic { width: 30px; height: 30px; color: var(--accent-ink); margin-bottom: 4px; }
.toasts { position: fixed; right: 18px; bottom: 18px; z-index: 60; display: grid; gap: 8px; justify-items: end; }
.toast { max-width: 440px; padding: 10px 14px; border-radius: 12px; background: var(--glass-strong); -webkit-backdrop-filter: var(--blur); backdrop-filter: var(--blur);
  border: 1px solid var(--border); box-shadow: var(--shadow); font-size: 12.8px; line-height: 1.45; animation: pop .18s var(--ease-out); white-space: pre-line; display: flex; align-items: center; gap: 10px; }
.toast::before { content: ""; width: 8px; height: 8px; border-radius: 50%; background: var(--muted); flex: none; align-self: flex-start; margin-top: 6px; }
.toast.err::before { background: var(--negative); }
.toast.ok::before { background: var(--positive); }
.toast .btn { margin-left: 4px; }
@keyframes pop { from { opacity: 0; transform: scale(.97); } }
.modal { position: fixed; inset: 0; z-index: 70; background: var(--scrim); display: grid; place-items: center; padding: 30px; }
.dlg { width: min(640px, 100%); max-height: calc(100vh - 60px); display: flex; flex-direction: column; border-radius: 16px; background: var(--glass-strong); border: 1px solid var(--border);
  -webkit-backdrop-filter: var(--blur); backdrop-filter: var(--blur); box-shadow: var(--shadow); animation: pop .18s var(--ease-out); }
.dlg-body { padding: 22px 26px 6px; overflow-y: auto; line-height: 1.55; font-size: 13px; color: var(--text-2); }
.dlg-body h2 { margin: 0 0 10px; font-size: 19px; font-weight: 500; color: var(--text); }
.dlg-body h3 { margin: 16px 0 4px; font-size: 13.5px; font-weight: 600; color: var(--text); }
.dlg-body p { margin: 0 0 8px; }
.dlg-body ul { margin: 0 0 8px; padding-left: 18px; }
.dlg-body li { margin: 2px 0; }
.keys { display: grid; grid-template-columns: auto 1fr; gap: 6px 14px; align-items: center; }
.runs { display: flex; align-items: center; gap: 12px; padding: 10px 0 6px; border-top: 1px solid var(--rule); font-size: 12px; color: var(--muted); }
.runs > span { flex: 1; min-width: 0; }
.runs code { display: block; font-family: var(--mono); font-size: 11.2px; color: var(--faint); word-break: break-all; }
.dlg-btns { display: flex; justify-content: flex-end; gap: 8px; padding: 14px 18px 16px; }

@media (max-width: 1180px) { .tbl col.c-fmt, .tbl .c-fmt, .tbl col.c-size, .tbl .c-size { display: none; } .tbl col.c-status { width: 27%; } .tbl col.c-act { width: 64px; }
  main { grid-template-columns: minmax(0, 1fr) 318px; } .stat:nth-child(n+3) { display: none; } }
</style>
</head>
<body>
<svg class="sprite" aria-hidden="true">
  <symbol id="i-add" viewBox="0 0 24 24"><path d="M14 3.5H7a2 2 0 0 0-2 2v13a2 2 0 0 0 2 2h10a2 2 0 0 0 2-2V8.5z"/><path d="M14 3.5v5h5M12 11.5v6M9 14.5h6"/></symbol>
  <symbol id="i-folder" viewBox="0 0 24 24"><path d="M3 7.5V18a2 2 0 0 0 2 2h14a2 2 0 0 0 2-2V9.5a2 2 0 0 0-2-2h-7L10 5H5a2 2 0 0 0-2 2.5z"/></symbol>
  <symbol id="i-folder-add" viewBox="0 0 24 24"><path d="M3 7.5V18a2 2 0 0 0 2 2h14a2 2 0 0 0 2-2V9.5a2 2 0 0 0-2-2h-7L10 5H5a2 2 0 0 0-2 2.5z"/><path d="M12 11v6M9 14h6"/></symbol>
  <symbol id="i-pause" viewBox="0 0 24 24"><path d="M8.5 5.5v13M15.5 5.5v13"/></symbol>
  <symbol id="i-play" viewBox="0 0 24 24"><path d="M8 5.5v13l10.5-6.5z"/></symbol>
  <symbol id="i-stop" viewBox="0 0 24 24"><rect x="6.5" y="6.5" width="11" height="11" rx="2"/></symbol>
  <symbol id="i-sun" viewBox="0 0 24 24"><circle cx="12" cy="12" r="4"/><path d="M12 2.5v2M12 19.5v2M4.6 4.6 6 6M18 18l1.4 1.4M2.5 12h2M19.5 12h2M4.6 19.4 6 18M18 6l1.4-1.4"/></symbol>
  <symbol id="i-moon" viewBox="0 0 24 24"><path d="M20 14.5A8 8 0 0 1 9.5 4a8 8 0 1 0 10.5 10.5z"/></symbol>
  <symbol id="i-help" viewBox="0 0 24 24"><circle cx="12" cy="12" r="9"/><path d="M9.6 9.3a2.5 2.5 0 0 1 4.8.9c0 1.7-2.4 2.2-2.4 3.8M12 17.2v.1"/></symbol>
  <symbol id="i-copy" viewBox="0 0 24 24"><rect x="8.5" y="8.5" width="11" height="11" rx="2.5"/><path d="M15.5 5.5A2 2 0 0 0 13.500 4.500H7A2.500 2.500 0 0 0 4.500 7v6.500a2 2 0 0 0 1 2"/></symbol>
  <symbol id="i-x" viewBox="0 0 24 24"><path d="M6.5 6.5l11 11M17.5 6.5l-11 11"/></symbol>
  <symbol id="i-trash" viewBox="0 0 24 24"><path d="M4.5 7h15M9.5 7V4.5h5V7M6.5 7l1 12.5h9l1-12.5"/></symbol>
  <symbol id="i-retry" viewBox="0 0 24 24"><path d="M4.5 12a7.5 7.5 0 0 1 12.8-5.3L19.5 9M19.5 4.5V9H15M19.5 12a7.5 7.5 0 0 1-12.8 5.3L4.5 15M4.5 19.5V15H9"/></symbol>
  <symbol id="i-reveal" viewBox="0 0 24 24"><path d="M3 7.5V18a2 2 0 0 0 2 2h6M3 7.5a2 2 0 0 1 2-2.5h5l2 2.5h7a2 2 0 0 1 2 2V12"/><circle cx="17" cy="17" r="3"/><path d="m19.2 19.2 2.3 2.3"/></symbol>
  <symbol id="i-chev" viewBox="0 0 24 24"><path d="m9 6 6 6-6 6"/></symbol>
  <symbol id="i-check" viewBox="0 0 24 24"><circle cx="12" cy="12" r="8.5"/><path d="m8.3 12.2 2.6 2.6 4.9-5.2"/></symbol>
  <symbol id="i-fail" viewBox="0 0 24 24"><circle cx="12" cy="12" r="8.5"/><path d="M9.3 9.3l5.4 5.4M14.7 9.3l-5.4 5.4"/></symbol>
  <symbol id="i-warn" viewBox="0 0 24 24"><path d="M12 4 21.5 20h-19z"/><path d="M12 10v4.5M12 17.3v.1"/></symbol>
  <symbol id="i-wait" viewBox="0 0 24 24"><circle cx="12" cy="12" r="8.5"/><path d="M12 7.5V12l3 2"/></symbol>
  <symbol id="i-ready" viewBox="0 0 24 24"><circle cx="12" cy="12" r="8.5" stroke-dasharray="2.6 2.6"/></symbol>
  <symbol id="i-skip" viewBox="0 0 24 24"><circle cx="12" cy="12" r="8.5"/><path d="M8.5 12h7"/></symbol>
  <symbol id="i-cloud" viewBox="0 0 24 24"><path d="M12 3.5 19.5 7.7v8.6L12 20.5l-7.5-4.2V7.7z"/><path d="M4.5 7.7 12 12l7.5-4.3M12 12v8.5"/></symbol>
  <symbol id="i-logo" viewBox="0 0 64 64">__LOGO__</symbol>
</svg>

<header class="top">
  <div class="brand">
    <svg class="logo" viewBox="0 0 64 64" aria-hidden="true"><use href="#i-logo"/></svg>
    <h1>COPC Converter</h1>
  </div>
  <div class="stats" id="stats"></div>
  <div class="sp"></div>
  <button class="btn" id="addFolderBtn" title="Add every LAS / LAZ file in a folder and its subfolders (Ctrl+Shift+O)"><svg class="ic"><use href="#i-folder-add"/></svg>Add folder</button>
  <button class="btn" id="addFilesBtn" title="Add LAS / LAZ files (Ctrl+O)"><svg class="ic"><use href="#i-add"/></svg>Add files</button>
  <button class="btn" id="pauseBtn" title="Finish the pieces in hand and keep everything, to go on later" hidden><svg class="ic"><use href="#i-pause"/></svg><span>Pause</span></button>
  <button class="btn primary" id="goBtn" title="Convert the files in the queue (Ctrl+Enter)" disabled><svg class="ic"><use href="#i-play"/></svg><span>Convert</span></button>
  <button class="btn icon ghost" id="themeBtn" title="Light / dark"><svg class="ic"><use href="#i-sun"/></svg></button>
  <button class="btn icon ghost" id="helpBtn" title="How it works (F1)"><svg class="ic"><use href="#i-help"/></svg></button>
</header>

<main>
  <section class="pane" id="queuePane">
    <div class="pane-h">
      <h2>Queue</h2><span class="count" id="qCount"></span>
      <span class="sp"></span>
      <button class="btn ghost sm" id="clearDoneBtn" title="Take converted and skipped files off the list" hidden>Clear finished</button>
      <button class="btn ghost sm" id="clearAllBtn" title="Empty the queue (files being converted stay)" hidden>Clear all</button>
    </div>
    <div class="tbl-wrap" id="tblWrap">
      <table class="tbl" id="tbl">
        <colgroup><col class="c-st"><col><col class="c-pts"><col class="c-size"><col class="c-fmt"><col class="c-crs"><col class="c-status"><col class="c-act"></colgroup>
        <thead><tr><th></th><th class="l">File</th><th>Points</th><th class="c-size">Size</th><th class="l c-fmt">Format</th><th class="l">Coordinate system</th><th class="l">Status</th><th></th></tr></thead>
        <tbody id="rows"></tbody>
      </table>
    </div>
    <div class="empty" id="empty"><div class="empty-card">
      <svg class="big logo" viewBox="0 0 64 64" aria-hidden="true"><use href="#i-logo"/></svg>
      <h3>Add point clouds</h3>
      <p>LAS or LAZ files of any size. Each one is written as a Cloud Optimized Point Cloud (.copc.laz), with every point, attribute and extra field kept.</p>
      <div class="row-btns">
        <button class="btn primary" id="emptyFiles"><svg class="ic"><use href="#i-add"/></svg>Add files…</button>
        <button class="btn" id="emptyFolder"><svg class="ic"><use href="#i-folder-add"/></svg>Add a folder…</button>
      </div>
      <p class="small">Or drop files or folders anywhere on this window.</p>
    </div></div>
    <div class="detail" id="detail" hidden></div>
  </section>

  <section class="pane side">
    <div class="scroll">
      <div class="sec">
        <div class="sec-h"><h2>Output</h2></div>
        <div class="prow"><span class="lbl">Save to</span>
          <div class="seg sm" id="outMode"><button data-v="beside" title="Each .copc.laz goes in the folder of its source file">Source folder</button><button data-v="folder">One folder</button></div></div>
        <div class="prow" id="folderRow"><div class="pick"><div class="path none" id="outFolder" title="Choose the folder">Choose a folder</div>
          <button class="btn sm" id="outBrowse">Browse…</button></div></div>
        <div class="prow"><label for="exists">If the file exists<small id="existsNote"></small></label>
          <select id="exists"><option value="overwrite">Replace it</option><option value="skip">Skip the file</option><option value="rename">Keep both</option></select></div>
        <div class="prow"><label for="leaveOut">Leave out confidence and normals<small>Smaller files. Those fields are not in the COPC then.</small></label><input type="checkbox" class="toggle" id="leaveOut"></div>
      </div>
      <div class="sec">
        <div class="sec-h"><h2>Clip to AOI</h2></div>
        <div id="aois"></div>
        <div class="prow"><div class="pick"><div class="path none" id="aoiPath"></div><button class="btn sm" id="aoiBrowse">Browse…</button></div></div>
        <p class="note" id="aoiNote" hidden></p>
      </div>
      <div class="sec">
        <div class="sec-h"><h2>Coordinate system</h2></div>
        <div class="prow"><label for="crs"><span class="tipd" title="Written into the COPC header of files that have no coordinate system. Leave it empty to keep them without one.">For files without one</span><small id="crsNote"></small></label>
          <div class="epsg" id="crsBox"><span>EPSG</span><input id="crs" spellcheck="false" placeholder="none" autocomplete="off"></div></div>
        <div class="prow" id="crsAllRow"><label for="crsAll">Use it for every file<small>Replaces the system in their headers</small></label><input type="checkbox" class="toggle" id="crsAll"></div>
      </div>
      <div class="sec fold closed" data-sec="perf">
        <button class="sec-h" type="button"><svg class="ic chev"><use href="#i-chev"/></svg><h2>Performance</h2><span class="sum" id="sum-perf"></span></button>
        <div class="sec-b">
          <div class="prow"><span class="lbl"><span class="tipd" title="Each file already uses every core. Two at once keeps the disk and the cores busy between stages; one is best on a slow disk or with little free memory.">Files at once</span></span>
            <div class="seg sm" id="parallel"><button data-v="1">1</button><button data-v="2">2</button><button data-v="3">3</button></div></div>
          <div class="prow"><label for="notify">Notify me at the end<small>For runs longer than 20 seconds</small></label><input type="checkbox" class="toggle" id="notify"></div>
          <div class="prow"><label for="moreDrives">Temp files on every built-in drive<small>Fills those with room before the network</small></label><input type="checkbox" class="toggle" id="moreDrives"></div>
          <div class="prow"><label for="keepDays">Keep paused files for<small>Then their temp files are removed</small></label><select id="keepDays"><option value="3">3 days</option><option value="7">7 days</option><option value="14">14 days</option><option value="30">30 days</option></select></div>
          <p class="note">Memory is measured when each file starts, and the work is sized to what is free.</p>
        </div>
      </div>
      <div class="sec" id="diskSec" hidden>
        <div class="sec-h"><h2>Disk space</h2></div>
        <div class="drives" id="drives"></div>
      </div>
    </div>
    <div class="run" id="run"></div>
  </section>
</main>

<div class="drop" id="drop" hidden><div><svg class="ic"><use href="#i-cloud"/></svg>Drop to add<small>LAS or LAZ files, folders, or an AOI to clip to</small></div></div>
<div class="toasts" id="toasts"></div>
<div class="modal" id="modal" hidden><div class="dlg" role="dialog" aria-modal="true"><div class="dlg-body" id="dlgBody"></div><div class="dlg-btns"><button class="btn primary" id="dlgOk">Close</button></div></div></div>

<script>
"use strict";
const TOKEN = "__TOKEN__", VERSION = "__VERSION__";
const PAGE = Math.random().toString(36).slice(2);
const $ = s => document.querySelector(s), $$ = s => [...document.querySelectorAll(s)];
const S = { jobs: [], active: false, settings: {}, summary: null, run: null, sel: new Set(), focus: null, anchor: null, disk: [], lastSummary: null, ready: false, aois: [], back: new Set() };

async function api(path, body = {}) {
  const r = await fetch(path, { method: "POST", headers: { "X-Token": TOKEN, "Content-Type": "application/json" }, body: JSON.stringify(body) })
    .catch(() => { throw Object.assign(new Error("COPC Converter isn't answering. It may have stopped."), { lost: true }); });
  const j = await r.json().catch(() => ({}));
  if (!r.ok || j.error) throw new Error(j.error || ("HTTP " + r.status));
  return j;
}

// ---------- formatting ----------
const esc = s => String(s ?? "").replace(/[&<>"']/g, c => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
const fmtRate = n => fmtPts(n == null || n >= 1e6 ? n : Number(n.toPrecision(3)));
function fmtPts(n) {
  if (n == null) return "";
  if (n >= 1e9) return (n / 1e9).toFixed(n >= 1e10 ? 1 : 2) + " B";
  if (n >= 1e6) return (n / 1e6).toFixed(n >= 1e8 ? 0 : 1) + " M";
  return n.toLocaleString("en-US");
}
function fmtBytes(b) {
  if (b == null) return "";
  const u = ["B", "KB", "MB", "GB", "TB"]; let i = 0;
  while (b >= 1024 && i < u.length - 1) { b /= 1024; i++; }
  return (i === 0 ? b : b.toFixed(b >= 100 ? 0 : b >= 10 ? 1 : 2)) + " " + u[i];
}
function fmtDur(s) {
  s = Math.max(0, Math.round(s));
  if (s < 60) return s + " s";
  const h = Math.floor(s / 3600), m = Math.floor(s % 3600 / 60), r = s % 60;
  return h ? `${h}:${String(m).padStart(2, "0")}:${String(r).padStart(2, "0")}` : `${m}:${String(r).padStart(2, "0")}`;
}
function fmtClock(s) { s = Math.max(0, Math.round(s)); return Math.floor(s / 60) + ":" + String(s % 60).padStart(2, "0"); }
function fmtLeft(s) {
  if (!isFinite(s) || s <= 0) return "";
  if (s < 50) return "under a minute left";
  if (s < 5400) return "about " + Math.max(1, Math.round(s / 60)) + " min left";
  return "about " + (s / 3600).toFixed(1) + " h left";
}
function fmtTook(s) { return s < 90 ? Math.max(1, Math.round(s)) + " s" : s < 5400 ? Math.round(s / 60) + " min" : (s / 3600).toFixed(1) + " h"; }
function fmtPct(p) { return p >= 1 ? "100%" : (Math.floor(p * 1000) / 10).toFixed(1) + "%"; }
function fmtSpeed(b) { return fmtBytes(b) + "/s"; }
function fmtLen(v) { const a = Math.abs(v); return a >= 10000 ? (v / 1000).toFixed(1) + " k" : a >= 100 ? v.toFixed(0) : a >= 1 ? v.toFixed(1) : v.toPrecision(2); }
const icon = (id, cls = "") => `<svg class="ic ${cls}"><use href="#i-${id}"/></svg>`;

// ---------- toasts and dialogs ----------
function toast(msg, kind = "", ms = 4500, action) {
  const t = document.createElement("div");
  t.className = "toast " + kind;
  t.innerHTML = `<span>${esc(msg)}</span>`;
  if (action) {
    const b = document.createElement("button");
    b.className = "btn sm"; b.textContent = action.label;
    b.onclick = () => { action.run(); t.remove(); };
    t.appendChild(b);
  }
  $("#toasts").appendChild(t);
  setTimeout(() => t.remove(), ms);
}
function modal(html) { $("#dlgBody").innerHTML = html; $("#modal").hidden = false; $("#dlgOk").focus(); }
$("#dlgOk").onclick = () => { $("#modal").hidden = true; };
$("#modal").addEventListener("mousedown", e => { if (e.target.id === "modal") $("#modal").hidden = true; });

// ---------- state ----------
const WAITING = new Set(["ready", "queued", "failed", "cancelled"]);
const noAoi = j => j.clip === "out" || j.clip === "ask";                // no AOI is found for it, so it is skipped
const willRun = j => j.status === "paused" || WAITING.has(j.status) && !noAoi(j);
const job = id => S.jobs.find(j => j.id === id);

let pollTimer = null, diskTick = 0, busyPoll = false;
async function poll() {
  clearTimeout(pollTimer);
  if (busyPoll) return;
  busyPoll = true;
  try {
    const wantDisk = (diskTick++ % 6) === 0;
    const st = await api("/api/state", { selected: S.focus, disk: wantDisk });
    if (S.lost > 5) $("#modal").hidden = true;
    S.lost = 0;
    const missed = new Set(S.jobs.filter(j => j.missed).map(j => j.id));
    S.jobs = st.jobs; S.active = st.active; S.pausing = st.pausing; S.run = st.run; S.summary = st.summary; S.aois = st.aois; S.cpu = st.cpu;
    for (const j of S.jobs) {                  // skipped before, and an AOI was found for it since
      const on = S.active && (j.status === "queued" || j.status === "running");
      if (on && missed.has(j.id)) S.back.add(j.id);
      if (S.back.has(j.id) && !(on && !j.clipAoi)) {
        S.back.delete(j.id);
        if (on) toast(`${j.name} is back in this run, clipped to ${j.clipAoi}.`, "ok", 7000);
      }
    }
    if (!S.ready) { S.settings = st.settings; applySettings(); S.ready = true; }
    if (st.disk) S.disk = st.disk;
    for (const id of [...S.sel]) if (!job(id)) S.sel.delete(id);
    if (S.focus != null && !job(S.focus)) S.focus = null;
    render();
    if (st.freed > 1e6 && !S.freed) toast(`Removed ${fmtBytes(st.freed)} of temp files from a conversion that was cut off.`, "ok", 9000);
    S.freed = st.freed;
    const sid = st.summary ? st.summary.id : 0;
    if (S.lastSummary === null) S.lastSummary = sid;          // a run that ended before this window opened
    else if (sid && sid !== S.lastSummary) { S.lastSummary = sid; announce(st.summary); }
  } catch (e) {                            // busy: try again. Gone: say so
    if (e.lost && !S.moving && (S.lost = (S.lost || 0) + 1) === 6)
      modal(`<h2>COPC Converter has stopped</h2><p>This window shows the last it knew, and nothing is being converted. Close it and start COPC Converter again. Temp files that were left behind are removed then.</p>`);
  }
  busyPoll = false;
  const fast = S.active || S.jobs.some(j => j.status === "reading" || j.status === "running");
  pollTimer = setTimeout(poll, fast ? 500 : 1500);
}
function soon() { diskTick = 0; setTimeout(poll, 30); }

function announce(sm) {
  const parts = [];
  if (sm.done) parts.push(`${sm.done} converted`);
  if (sm.failed) parts.push(`${sm.failed} failed`);
  if (sm.cancelled) parts.push(`${sm.cancelled} stopped`);
  if (sm.skipped) parts.push(`${sm.skipped} skipped`);
  if (!parts.length) return;
  const msg = parts.join(", ") + " in " + fmtDur(sm.secs) + ".";
  const folder = sm.folders && sm.folders.length === 1 ? sm.folders[0] : null;
  toast(msg, sm.failed ? "err" : "ok", 9000, folder ? { label: "Show folder", run: () => api("/api/reveal", { path: folder }) } : null);
}

// ---------- render ----------
function statusIcon(j) {
  switch (j.status) {
    case "running": return `<div class="spin" title="Converting"></div>`;
    case "done": return `<svg class="st ok ic"><use href="#i-check"/></svg>`;
    case "failed": case "invalid": return `<svg class="st err ic"><use href="#i-fail"/></svg>`;
    case "queued": return `<svg class="st acc ic"><use href="#i-wait"/></svg>`;
    case "paused": return `<svg class="st acc ic"><use href="#i-pause"/></svg>`;
    case "skipped": case "cancelled": return `<svg class="st mute ic"><use href="#i-skip"/></svg>`;
    case "reading": return `<div class="spin" title="Reading the header" style="border-top-color:var(--faint)"></div>`;
    default: return `<svg class="st mute ic"><use href="#i-ready"/></svg>`;
  }
}
function crsCell(j) {
  const i = j.info; if (!i) return "";
  const set = (S.settings.crs || "").trim();
  const code = /^\d+$/.test(set) ? "EPSG:" + set : set;
  if (code && (S.settings.crsAll || !i.hasCrs) && WAITING.has(j.status))
    return `<div class="two"><b style="color:var(--accent-ink)">${esc(code)}</b><small>${i.hasCrs ? "replaces " + esc(i.epsg ? "EPSG:" + i.epsg : i.crsName) : "assigned"}</small></div>`;
  if (j.srs && (j.status === "done" || j.status === "running"))
    return `<div class="two"><b>${esc(j.srs)}</b><small>${i.hasCrs ? "replaced the file's own" : "assigned"}</small></div>`;
  if (!i.hasCrs) return `<span class="tag warn" title="The file has no coordinate system. Set one under Coordinate system.">None</span>`;
  return `<div class="two" title="${esc(i.crsName)}"><b>${i.epsg ? "EPSG:" + esc(i.epsg) : esc(i.crsName || "Custom")}</b><small>${esc(i.epsg ? i.crsName : "no EPSG code")}</small></div>`;
}
function existsNote(j) {
  if (!j.exists) return "";
  const p = S.settings.exists;
  return p === "skip" ? "Output exists, will be skipped" : p === "rename" ? "Output exists, saved under a new name" : "Will replace the existing output";
}
function waitNote(j) {
  return j.clip === "out" ? (j.pick !== "auto" || S.aois.length === 1 ? "Outside the AOI, will be skipped" : "Outside every AOI, will be skipped")
    : j.clip === "ask" ? "Needs an AOI chosen, or it will be skipped" : j.clip === "misfit" ? "Can't be matched to the AOI" : existsNote(j);
}
const fixAoi = (j, cell) => `<div class="fix">${cell}<button class="btn sm" data-act="aoi" title="Choose the AOI file for this point cloud">Choose AOI…</button></div>`;
function waitCell(j, word, cls) {
  const n = waitNote(j), aoi = !n && S.aois.length > 1 && j.clipAoi ? `<small title="${esc(j.clipAoi)}">${esc(j.clipAoi)}</small>` : "";
  const h = `<div class="two${j.clip === "misfit" ? " odd" : ""}" title="${esc(j.clipWhy)}"><span class="${cls}">${word}</span>${n ? `<small class="s-warn">${esc(n)}</small>` : aoi}</div>`;
  return noAoi(j) ? fixAoi(j, h) : h;
}
const LEAVE_OUT = /^(confidence|normals?|normal[ _]?[xyz]|n[xyz])$/i;
function fmtShare(j) {
  const p = j.kept / j.info.points * 100;
  return (p < 10 ? +p.toPrecision(2) : j.kept < j.info.points ? Math.min(99, Math.round(p)) : 100) + "%";
}
function statusCell(j) {
  switch (j.status) {
    case "reading": return `<span class="s-mute">Reading the header…</span>`;
    case "ready": return waitCell(j, "Ready", "s-mute");
    case "queued": return waitCell(j, "Queued", "s-run");
    case "running": {
      const p = j.pct, g = j.prog, left = g && g.left != null ? fmtLeft(g.left) : "";
      const at = g && g.bytes ? ", " + fmtSpeed(g.bytes) : g && g.rate ? ", " + fmtRate(g.rate) + " points/s" : "";
      return `<div class="bar"><i style="width:${(p * 100).toFixed(1)}%"></i></div><div class="prog-l"><span>${esc((j.stage || "Starting") + at)}</span><span>${fmtPct(p)}</span><span>${left || fmtDur(j.elapsed)}</span></div>`;
    }
    case "done": if (j.detail) return `<div class="two" title="${esc(j.detail)}"><span class="s-warn">Converted, saved elsewhere</span><small>${esc(j.dst)}</small></div>`;
      return `<div class="two"><span class="s-ok">Converted</span><small>${fmtBytes(j.outSize)} in ${fmtDur(j.elapsed)}${j.kept == null ? "" : ", " + fmtShare(j) + " of the points"}</small></div>`;
    case "paused": return `<div class="two"><span class="s-run">Paused at ${fmtPct(j.heldPct)}</span><small>${fmtBytes(j.held)} of temp files kept</small></div>`;
    case "failed": return `<div class="two" title="${esc(j.detail)}"><span class="s-err">${j.held ? "Failed, can go on from " + fmtPct(j.heldPct) : "Failed"}</span><small>${esc(j.detail)}</small></div>`;
    case "invalid": return `<div class="two" title="${esc(j.detail)}"><span class="s-err">Can't be read</span><small>${esc(j.detail)}</small></div>`;
    case "cancelled": return `<div class="two"><span class="s-mute">Stopped</span><small>Convert again to restart it</small></div>`;
    case "skipped": { const h = `<div class="two" title="${esc(j.detail)}"><span class="s-mute">Skipped</span><small>${esc(j.detail)}</small></div>`; return j.missed ? fixAoi(j, h) : h; }
  }
  return "";
}
function actCell(j) {
  const b = (act, ic, title, cls = "") => `<button class="btn icon sm ${cls}" data-act="${act}" title="${title}">${icon(ic)}</button>`;
  if (j.status === "running") return b("cancel", "x", "Stop this file", "danger");
  let h = "";
  if (j.status === "done") h += b("reveal", "reveal", "Show the COPC file in its folder");
  if (j.held && !S.active) h += b("discard", "retry", "Discard what was kept, and start over");
  else if (j.status === "failed" || j.status === "cancelled") h += b("retry", "retry", "Convert this file again");
  if (j.status === "queued") h += b("cancel", "x", "Take it out of this run");
  else h += b("remove", "trash", j.held ? "Remove from the list, with what was kept" : "Remove from the list", "danger");
  return h;
}
function fmtCell(j) {
  const i = j.info; if (!i) return "";
  const ext = j.name.toLowerCase().endsWith(".laz") ? "LAZ" : "LAS";
  const up = i.pdrfOut !== i.pdrf ? ` → ${i.pdrfOut}` : "";
  return `<div class="two"><b>${ext} ${esc(i.version)}</b><small title="${up ? "COPC needs point format 6, 7 or 8, so this one is upgraded" : ""}">point format ${i.pdrf}${up}</small></div>`;
}
const rowCache = new Map();
function rowSig(j) {
  return JSON.stringify([j.status, j.detail, j.srs, j.info && j.info.points, j.exists, j.outSize, j.clip, j.clipWhy, j.clipAoi, j.pick, j.missed, S.aois.length, j.kept, j.held, j.heldPct, S.active, S.settings.crs, S.settings.crsAll, S.settings.exists, j.status === "running" ? 0 : j.elapsed, S.sel.has(j.id)]);
}
function render() {
  const body = $("#rows");
  const ids = new Set(S.jobs.map(j => j.id));
  for (const [id, tr] of rowCache) if (!ids.has(id)) { tr.remove(); rowCache.delete(id); }
  let prev = null;
  for (const j of S.jobs) {
    let tr = rowCache.get(j.id);
    if (!tr) { tr = document.createElement("tr"); tr.dataset.id = j.id; rowCache.set(j.id, tr); }
    const sig = rowSig(j);
    if (tr._sig !== sig) {
      tr._sig = sig;
      const dim = j.status === "skipped" || j.status === "invalid" || noAoi(j) ? " dim" : "";
      tr.className = S.sel.has(j.id) ? "sel" : "";
      tr.innerHTML = `<td>${statusIcon(j)}</td>
        <td class="l${dim}"><div class="two" title="${esc(j.path)}"><b>${esc(j.name)}</b><small class="lpath">&lrm;${esc(j.folder)}&lrm;</small></div></td>
        <td class="r${dim}">${j.info ? fmtPts(j.info.points) : ""}</td>
        <td class="r c-size${dim}">${fmtBytes(j.size)}</td>
        <td class="l c-fmt${dim}">${fmtCell(j)}</td>
        <td class="l${dim}">${crsCell(j)}</td>
        <td class="l st-cell">${statusCell(j)}</td>
        <td><div class="acts">${actCell(j)}</div></td>`;
    } else if (j.status === "running") {
      tr.querySelector(".st-cell").innerHTML = statusCell(j);
    }
    const want = prev ? prev.nextSibling : body.firstChild;
    if (want !== tr) body.insertBefore(tr, want);
    prev = tr;
  }
  renderTop(); renderDetail(); renderRun(); renderDisk(); renderNotes(); renderAoi();
}
function counts() {
  const c = { all: S.jobs.length, done: 0, failed: 0, todo: 0, points: 0, running: 0 };
  for (const j of S.jobs) {
    if (j.status === "done") c.done++;
    if (j.status === "failed" || j.status === "invalid") c.failed++;
    if (j.status === "running") c.running++;
    if (willRun(j) || j.status === "running" || j.status === "reading") { c.todo++; if (j.info) c.points += j.info.points; }
  }
  return c;
}
function renderTop() {
  const c = counts();
  const st = [];
  if (c.all) {
    st.push(`<div class="stat"><b>${c.all}</b>${c.all === 1 ? "file" : "files"}</div>`);
    if (c.points) st.push(`<div class="stat"><b>${fmtPts(c.points)}</b>points to convert</div>`);
    if (c.done) st.push(`<div class="stat ok"><b>${c.done}</b>converted</div>`);
    if (c.failed) st.push(`<div class="stat err"><b>${c.failed}</b>failed</div>`);
  }
  $("#stats").innerHTML = st.join("");
  $("#qCount").textContent = c.all ? `${c.all} ${c.all === 1 ? "file" : "files"}` : "";
  $("#empty").hidden = c.all > 0;
  $("#tblWrap").style.visibility = c.all ? "" : "hidden";
  $("#clearDoneBtn").hidden = !S.jobs.some(j => j.status === "done" || j.status === "skipped");
  $("#clearAllBtn").hidden = !c.all || S.active;
  const go = $("#goBtn"), hold = $("#pauseBtn");
  hold.hidden = !S.active; hold.disabled = !!S.pausing; hold.lastElementChild.textContent = S.pausing ? "Pausing…" : "Pause";
  if (S.active) {
    go.className = "btn stop"; go.disabled = false; go.title = "Stop converting and drop what the running files have done. Pause keeps it";
    go.innerHTML = icon("stop") + "<span>Stop</span>";
  } else {
    const n = S.jobs.filter(j => WAITING.has(j.status) || j.status === "paused").length, todo = S.jobs.filter(willRun), k = todo.length;
    const on = k > 0 && todo.every(j => j.held);
    go.className = "btn primary"; go.disabled = !n; go.title = "Convert the files in the queue (Ctrl+Enter)";
    go.innerHTML = icon("play") + `<span>${on ? "Continue" : "Convert"}${k > 1 ? " " + k : ""}</span>`;
  }
  document.title = S.active ? `${Math.floor(overall().p * 100)}% COPC Converter` : "COPC Converter";
}
function overall() {
  // weighted by points over the files of this run (waiting, running, and finished since it started)
  const inRun = S.jobs.filter(j => j.info && j.status !== "skipped" && (j.status === "queued" || j.status === "running" || (j.run === (S.run && S.run.id))));
  let tot = 0, got = 0;
  for (const j of inRun) {
    const w = j.info.points;
    tot += w;
    got += w * (j.status === "running" ? j.pct : j.status === "queued" ? 0 : 1);
  }
  const done = inRun.filter(j => !["queued", "running"].includes(j.status)).length;
  return { p: tot ? got / tot : 0, n: inRun.length, done };
}
function renderRun() {
  const box = $("#run"), c = counts();
  box.className = "run";
  if (S.active) {
    const o = overall(), secs = S.run ? Date.now() / 1000 - S.run.started : 0;
    const live = S.jobs.filter(j => j.status === "running" || j.status === "queued"), one = live.length === 1 && live[0].prog;
    const left = S.pausing ? "pausing" : one ? (one.left != null ? fmtLeft(one.left) : one.trying ? "finding the best speed" : "measuring the speed")
      : o.p > 0.03 ? fmtLeft(secs * (1 - o.p) / o.p) : "measuring the speed";
    const [whole, tenth] = fmtPct(o.p).replace("%", "").split(".");
    box.innerHTML = `<div class="run-n"><b>${whole}<small>${tenth ? "." + tenth : ""}%</small></b><span>${o.done} of ${o.n} files<br>${left}</span></div>
      <div class="bar"><i style="width:${(o.p * 100).toFixed(1)}%"></i></div>
      <p>Running for ${fmtDur(secs)}. ${S.pausing ? "Finishing the pieces in hand." : "Files and AOIs added now join this run."}</p>`;
    return;
  }
  const waiting = S.jobs.filter(willRun);
  if (waiting.length) {
    const pts = waiting.reduce((a, j) => a + (j.info ? j.info.points : 0), 0);
    const folder = S.settings.outMode === "folder";
    box.innerHTML = `<div class="run-n"><b>${waiting.length}</b><span>${waiting.length === 1 ? "file" : "files"} to convert<br>${fmtPts(pts)} points</span></div>
      <p>${folder && !S.settings.outFolder ? '<span class="s-warn">Choose the output folder first.</span>' : S.aois.some(a => a.error) ? `<span class="s-warn">${esc(S.aois.find(a => a.error).name)} can't be used. Remove it from the AOIs, or choose another file.</span>`
        : S.aois.length === 1 ? `Only the points inside ${esc(S.aois[0].name)} are kept. Press Convert to start.` : S.aois.length ? "Each file is clipped to the AOI that touches it. Press Convert to start." : "Press Convert to start. Each file gets its own progress bar in the queue."}</p>`;
    return;
  }
  if (S.jobs.some(j => WAITING.has(j.status))) {
    box.innerHTML = `<p><span class="s-warn">${S.aois.length === 1 ? esc(S.aois[0].name) + " doesn't touch" : "None of the AOIs touches"} any of the files that are left.</span> Add the right AOI, or remove the ones here.</p>`;
    return;
  }
  if (c.done) {
    box.className = "run ok";
    const folders = [...new Set(S.jobs.filter(j => j.status === "done" && j.dst).map(j => j.dst.replace(/[\\/][^\\/]*$/, "")))];
    box.innerHTML = `<div class="run-n"><b>${c.done}</b><span>${c.done === 1 ? "file" : "files"} converted${c.failed ? `, <span class="s-err">${c.failed} failed</span>` : ""}</span></div>
      ${folders.length === 1 ? `<button class="btn sm" id="showOut">${icon("folder")}Show the output folder</button>` : ""}`;
    const so = $("#showOut"); if (so) so.onclick = () => api("/api/reveal", { path: folders[0] });
    return;
  }
  box.innerHTML = `<p>${c.all ? "Nothing left to convert." : "Add LAS or LAZ files to start."}</p>`;
}
function renderDisk() {
  const d = S.disk || [];
  const show = S.jobs.some(j => WAITING.has(j.status) || j.status === "running");
  $("#diskSec").hidden = !show || !d.length;
  if (!show || !d.length) return;
  const short = d[0].short, wait = d[0].pending;
  $("#drives").innerHTML = d.map(v => {
    const need = (v.out || 0) + (v.temp || 0), low = v.free != null && need > v.free;
    const what = [v.temp ? "about " + fmtBytes(v.temp) + " of temp files" : "", v.out ? fmtBytes(v.out) + " for the outputs" : ""].filter(Boolean).join(", ");
    const pct = v.free ? Math.min(100, need / v.free * 100) : need ? 100 : 0;
    return `<div class="drv${low ? " low" : ""}"><div class="drv-t"><b>${esc(v.drive)}</b><span class="sp"></span><span>${v.free == null ? "unknown" : fmtBytes(v.free) + " free"}</span></div>
      <div class="bar"><i style="width:${pct.toFixed(1)}%"></i></div><small>${low ? "Not enough room: needs about " + fmtBytes(need) : what ? "Gets " + what : "Holds the temp files of this run"}${v.busy && what ? ". Holds those of this run too" : ""}</small></div>`;
  }).join("") + (short ? `<p class="s-warn" style="margin:6px 18px 0;font-size:12px">The temp files need ${fmtBytes(short)} more than all these drives have. Free some space, or convert fewer files at once.</p>` : "")
    + (wait ? `<p style="margin:6px 18px 0;font-size:12px;color:var(--faint)">Looking how much the AOI keeps. Until then every point is counted.</p>` : "");
}
function renderNotes() {
  const noCrs = S.jobs.filter(j => j.info && !j.info.hasCrs && WAITING.has(j.status)).length;
  const anyInfo = S.jobs.some(j => j.info && WAITING.has(j.status));
  $("#crsNote").textContent = noCrs ? `${noCrs} ${noCrs === 1 ? "file has" : "files have"} none` : anyInfo ? "Every file to convert has one" : "";
  $("#crsNote").className = noCrs && !(S.settings.crs || "").trim() ? "s-warn" : "";
  const ex = S.jobs.filter(j => j.exists && WAITING.has(j.status)).length;
  $("#existsNote").textContent = ex ? `${ex} ${ex === 1 ? "output exists" : "outputs exist"} already` : "";
  $("#existsNote").className = ex ? "s-warn" : "";
}
const AOI_FILES = "Shapefile, GeoPackage, KML, KMZ, GeoJSON, DXF, GML, FlatGeobuf or MapInfo. Only the points inside its polygons are converted. Add one per site: each point cloud is clipped to the AOI that touches it.";
function fmtArea(a) { return a >= 1e6 ? (a / 1e6).toFixed(2) + " km²" : a >= 1e4 ? (a / 1e4).toFixed(1) + " ha" : Math.round(a).toLocaleString("en-US") + " m²"; }
function aoiHtml(a) {
  const n = S.jobs.filter(j => WAITING.has(j.status) && j.clipId === a.id).length;
  const info = a.busy ? "Reading the AOI…" : a.error ? `<span class="s-err">${esc(a.error)}</span>`
    : esc([`${a.count.toLocaleString("en-US")} ${a.count === 1 ? "polygon" : "polygons"}`, a.area ? fmtArea(a.area) : "", a.epsg ? "EPSG:" + a.epsg : a.crsName].filter(Boolean).join(", "))
      + (a.warn ? `<br><span class="s-warn">${esc(a.warn)}</span>` : "") + (n ? `<br>For ${n} ${n === 1 ? "file" : "files"} in the queue` : "");
  const layers = (a.layers || []).length < 2 ? "" : `<label class="aoi-l">Layer<select data-layer="${a.id}"${a.busy ? " disabled" : ""}><option value="">All ${a.layers.length} layers</option>${
    a.layers.map(l => `<option value="${esc(l.name)}"${l.name === a.layer ? " selected" : ""}>${esc(l.name)}</option>`).join("")}</select></label>`;
  return `<div class="aoi" data-id="${a.id}"><div class="aoi-t"><b title="${esc(a.path)}">${esc(a.name)}</b><button class="btn icon ghost sm" data-drop="${a.id}" title="Remove this AOI">${icon("x")}</button></div>${layers}<small>${info}</small></div>`;
}
function renderAoi() {
  const box = $("#aois"), note = $("#aoiNote"), p = $("#aoiPath"), list = S.aois.map(aoiHtml).join("");
  if (box._h !== list && !(box.contains(document.activeElement) && document.activeElement.tagName === "SELECT")) { box.innerHTML = list; box._h = list; }
  p.textContent = S.aois.length ? "Add another AOI file" : "Choose an AOI file";
  p.title = $("#aoiBrowse").title = AOI_FILES;
  let h = "";
  if (S.aois.length) {
    const tell = (n, one, many, warn) => { h += `${h ? "<br>" : ""}<span class="${warn ? "s-warn" : ""}">${n} ${n === 1 ? one : many}</span>`; };
    const count = c => S.jobs.filter(j => j.clip === c), out = count("out").length, ask = count("ask").length, odd = count("misfit"), it = S.aois.length === 1 ? "it" : "every AOI";
    if (out) tell(out, `file is outside ${it} and will be skipped.`, `files are outside ${it} and will be skipped.`, true);
    if (ask) tell(ask, "file needs an AOI chosen by hand.", "files need an AOI chosen by hand.", true);
    if (odd.length && !S.aois.some(a => a.warn) && odd.every(j => !j.info.hasCrs))
      tell(odd.length, "file has no coordinate system to match it with. Set one below.", "files have no coordinate system to match it with. Set one below.", true);
    else if (odd.length) tell(odd.length, "file can't be matched to it.", "files can't be matched to it.", true);
  }
  note.hidden = !h;
  if (note._h !== h) { note.innerHTML = h; note._h = h; }
}
function clipText(j) {
  if (j.kept != null) return `${j.kept.toLocaleString("en-US")} points inside ${esc(j.aoi)}, ${fmtShare(j)} of the file`;
  if (j.status === "running" || j.fixed) return j.clipAoi ? "Only the points inside " + esc(j.clipAoi) : "";
  if (j.missed) return "Choose one that fits, and the file goes back in " + (S.active ? "this run." : "the queue.");
  const t = { in: "The whole file is inside it.", part: "Its edge runs through this file.", out: `<span class="s-warn">${esc(j.clipWhy)}, so it will be skipped.</span>`,
    ask: `<span class="s-warn">${esc(j.clipWhy)}.</span>`, misfit: `<span class="s-warn">${esc(j.clipWhy)}</span>` }[j.clip] || "";
  return t + (j.touch > 1 ? ` ${j.touch} AOIs touch this file, and the one added last is used.` : "");
}
const alike = j => S.sel.size > 1 && S.sel.has(j.id) ? S.jobs.filter(x => S.sel.has(x.id) && x.status !== "running").map(x => x.id) : [j.id];   // the selected files
function clipRow(j) {
  if (!S.aois.length || j.fixed || j.status === "running" || j.status === "done" || j.status === "invalid" || j.status === "reading") return clipText(j);
  const many = alike(j).length, o = (v, text) => `<option value="${v}"${String(j.pick) === String(v) ? " selected" : ""}>${esc(text)}</option>`;
  return `<div class="clip-p"><select id="jobAoi" title="The AOI for ${many > 1 ? "the " + many + " selected files" : "this file"}">${o("auto", "Automatic: " + (j.autoAoi || "no AOI fits"))}${S.aois.map(a => o(a.id, a.name)).join("")}${
    o("none", "Don't clip, convert the whole file")}<option value="add">Choose another AOI file…</option></select><span>${clipText(j)}${many > 1 ? ` A change applies to the ${many} selected files.` : ""}</span></div>`;
}
function renderDetail() {
  const box = $("#detail"), j = S.focus != null ? job(S.focus) : null;
  if (!j) { box.hidden = true; return; }
  box.hidden = false;
  const i = j.info;
  const tag = { done: '<span class="tag ok">Converted</span>', failed: '<span class="tag err">Failed</span>', invalid: '<span class="tag err">Can\'t be read</span>',
    running: '<span class="tag acc">Converting</span>', queued: '<span class="tag acc">Queued</span>', skipped: '<span class="tag">Skipped</span>',
    paused: '<span class="tag">Paused</span>', cancelled: '<span class="tag">Stopped</span>', ready: '<span class="tag">Ready</span>', reading: '<span class="tag">Reading</span>' }[j.status] || "";
  let h = `<div class="d-h"><h3 title="${esc(j.path)}">${esc(j.name)}</h3>${tag}<span class="sp"></span>
    <button class="btn ghost sm" data-dact="src">${icon("folder")}Source</button>
    ${j.status === "done" ? `<button class="btn ghost sm" data-dact="out">${icon("reveal")}Output</button>` : ""}
    ${(j.status === "done" || j.status === "skipped") && (S.aois.length || !(i && i.isCopc)) ? `<button class="btn ghost sm" data-dact="again" title="Put this file back in the queue">${icon("retry")}Convert again</button>` : ""}
    ${j.held && !S.active ? `<button class="btn ghost sm" data-dact="discard" title="Remove the temp files that were kept, and start over">${icon("trash")}Discard</button>` : ""}</div>`;
  if (j.held && j.status !== "running") h += `<p class="held">What was done, ${fmtPct(j.heldPct)}, is kept with ${fmtBytes(j.held)} of temp files. ${S.active ? "" : "Press Continue or Convert to go on from there, with the settings it began with."}</p>`;
  if (j.status === "running") h += `<div class="pg" id="prog"></div>`;
  if (i) {
    const ext = [0, 1, 2].map(a => i.maxs[a] - i.mins[a]);
    const extra = i.extra.length ? i.extra.join(", ") : "none";
    h += `<div class="dgrid">
      <div>Points<b>${i.points.toLocaleString("en-US")}</b></div>
      <div>File size<b>${fmtBytes(j.size)}</b></div>
      <div>LAS version<b>${esc(i.version)}</b></div>
      <div>Point format<b>${i.pdrf}${i.pdrfOut !== i.pdrf ? `<small>→ ${i.pdrfOut} in COPC</small>` : ""}</b></div>
      <div>Extent E × N<b title="${ext[0].toFixed(3)} × ${ext[1].toFixed(3)}">${fmtLen(ext[0])} × ${fmtLen(ext[1])}</b></div>
      <div>Height range<b>${fmtLen(ext[2])}</b></div>
      <div>Scale<b>${i.scales.map(s => +s.toPrecision(3)).join(" / ")}</b></div>
      <div>Extra fields<b title="${esc(extra)}">${esc(i.extra.length ? i.extra.length + " (" + extra + ")" : "none")}${S.settings.leaveOut && WAITING.has(j.status) && i.extra.some(x => LEAVE_OUT.test(x)) ? "<small>" + i.extra.filter(x => LEAVE_OUT.test(x)).length + " left out</small>" : ""}</b></div>
    </div>`;
    h += `<div class="d-row"><span>Coordinates</span><div>${i.hasCrs ? esc([i.epsg ? "EPSG:" + i.epsg : "", i.crsName].filter(Boolean).join(", ")) : '<span class="s-warn">No coordinate system in the header</span>'}</div>`;
    const clip = clipRow(j);
    if (clip) h += `<span>Clip</span><div>${clip}</div>`;
    const target = j.dst || j.planned;
    if (target) h += `<span>${j.dst ? "Output" : "Will write"}</span><code>${esc(target)}</code>`;
    if (j.status === "done") h += `<span>Result</span><div>${fmtBytes(j.outSize)} (${Math.round(j.outSize / Math.max(1, j.size) * 100)}% of the source) in ${fmtDur(j.elapsed)}, ${(i.points / Math.max(1, j.elapsed) / 1e6).toFixed(1)} M points a second</div>`;
    if (j.status === "done" && j.times && j.times.length) h += `<span>Steps</span><div>${j.times.map(([n, t, v]) => `${esc(n)} ${fmtTook(t)}${v && t >= 1 ? " (" + fmtSpeed(v) + ")" : ""}`).join(", ")}</div>`;
    if (j.status === "done" && j.aoi) h += `<span>Kept</span><div>${(j.kept || 0).toLocaleString("en-US")} of ${i.points.toLocaleString("en-US")} points, ${fmtShare(j)}</div>`;
    h += `</div>`;
  }
  if (["failed", "invalid", "done"].includes(j.status) && j.detail) h += `<div class="err-box">${esc(j.detail)}</div>`;
  if (j.log && j.log.length) h += `<div class="d-row"><span>Log</span><div class="log-c"><button class="btn icon ghost sm" id="copyLog" title="Copy the log" aria-label="Copy the log">${icon("copy")}</button></div></div><ul class="log">${j.log.map(([t, s]) => `<li><time>${fmtClock(t)}</time><span>${esc(s)}</span></li>`).join("")}</ul>`;
  if (box._h !== h) {
    const keep = box.querySelector(".log"), atEnd = keep && keep.scrollTop + keep.clientHeight >= keep.scrollHeight - 4;
    box.innerHTML = h; box._h = h;
    const lg = box.querySelector(".log"); if (lg && (atEnd || !keep)) lg.scrollTop = lg.scrollHeight;
  }
  if (j.status === "running") renderProg(j);
}
const DRIVE = { network: "the network drive", hdd: "the hard disk", ssd: "the disk", "?": "the disk" };
function graph(v) {
  if (v.length < 4) return "";
  const top = Math.max(...v) * 1.08 || 1, pt = v.map((y, x) => `${(x / (v.length - 1) * 100).toFixed(2)},${(40 - y / top * 38).toFixed(2)}`).join(" ");
  return `<svg class="gr" viewBox="0 0 100 40" preserveAspectRatio="none" role="img" aria-label="Speed of this step so far"><polygon points="0,40 ${pt} 100,40"/><polyline points="${pt}"/></svg>`;
}
function renderProg(j) {
  const box = $("#prog"), g = j.prog;
  if (!box) return;
  if (!g || !g.steps) { box.innerHTML = `<div class="pg-t"><b>${fmtPct(j.pct).replace("%", "<small>%</small>")}</b><span>${esc(j.stage || "Starting")}</span></div>`; return; }
  const n = g.steps.findIndex(x => x.state === "now"), read = g.step === "read", unit = g.step === "save" ? fmtBytes : fmtPts;
  const left = g.left != null ? fmtLeft(g.left) : read && g.trying ? "finding the best speed" : "measuring the speed";
  const end = g.left != null && g.left >= 60 ? ", done near " + new Date(Date.now() + g.left * 1000).toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" }) : "";
  const note = x => x.state === "done" ? "took " + fmtTook(x.secs) : x.state === "skip" ? (g.base && x.k !== "sort" ? "done before" : "not needed")
    : x.state === "now" ? fmtPct(x.p) + (x.left > 0 ? ", " + fmtLeft(x.left).replace(" left", "") : "") : x.left != null ? "then about " + fmtTook(x.left) : "if needed";
  let h = `<div class="pg-t"><b>${fmtPct(j.pct).replace("%", "<small>%</small>")}</b><span>${n < 0 ? esc(j.stage) : `Step ${n + 1} of ${g.steps.length}: ${esc(g.label)} ${unit(g.done)} of ${unit(g.total)}${g.step === "save" ? "" : " points"}`}</span><span>${left}${end}</span></div>
    <div class="pg-s">${g.steps.map(x => `<div class="${x.state}"><div class="bar${x.state === "done" ? " ok" : ""}"><i style="width:${x.state === "done" ? 100 : x.state === "now" ? (x.p * 100).toFixed(1) : 0}%"></i></div><b>${esc(x.name)}</b><small>${note(x)}</small></div>`).join("")}</div>`;
  const cells = [`<div>Speed<b>${g.bytes ? fmtSpeed(g.bytes) : g.rate ? fmtRate(g.rate) + "<small>points/s</small>" : "–"}</b></div>`];
  if (g.bytes && g.step !== "save") cells.push(`<div>Points a second<b>${fmtRate(g.rate)}</b></div>`);
  if (g.clip && g.read) cells.push(`<div>Inside the AOI<b>${(g.kept / g.read * 100).toFixed(1)}%<small>${fmtPts(g.kept)} kept</small></b></div>`);
  if (g.temp) cells.push(`<div>Temp files<b>${fmtBytes(g.temp)}<small>${read ? "up to about " + fmtBytes(g.peak) : ""}</small></b></div>`);
  h += `<div class="dgrid">${cells.join("")}</div>${graph(g.hist)}`;
  const cpu = Math.round((S.cpu || 0) * 100), idle = cpu < 75;
  const why = read && g.trying ? `Trying how many readers are fastest here: ${g.readers} at once now.`
    : g.step === "save" ? `Copying to ${DRIVE[g.out]}.`
    : read && idle && g.wrote > 0.5 ? `Writing the temp files to ${DRIVE[g.tempOn]} takes most of the time. The processor is ${cpu}% busy.`
    : read && idle && g.wrote > 0.15 && g.wait + g.wrote > 0.5 ? `Waiting for ${DRIVE[g.src]} to read, and for ${DRIVE[g.tempOn]} to write the temp files. The processor is ${cpu}% busy.`
    : read && g.wait > 0.5 && idle ? `Waiting for ${DRIVE[g.src]} most of the time. The processor is ${cpu}% busy.`
    : g.step === "build" && g.wait > 0.5 && idle ? `Waiting for ${DRIVE[g.out]} most of the time, to write the output. The processor is ${cpu}% busy.`
    : g.wait == null ? "" : idle ? `The processor is ${cpu}% busy.` : `The processor sets the speed. It is ${cpu}% busy.`;
  if (why) h += `<div class="pg-l">${why}${read && !g.trying && g.readers ? ` ${g.readers} ${g.readers === 1 ? "reader" : "readers"} at work.` : ""}</div>`;
  box.innerHTML = h;
}

// ---------- settings ----------
function setPressed(seg, v) { for (const b of seg.querySelectorAll("button")) b.setAttribute("aria-pressed", String(b.dataset.v === String(v))); }
function applySettings() {
  const s = S.settings, root = document.documentElement, theme = s.theme === "light" ? "light" : "dark";
  if (root.dataset.theme !== theme) {      // switch at once, without every control fading over
    root.classList.add("no-tr"); root.dataset.theme = theme;
    requestAnimationFrame(() => requestAnimationFrame(() => root.classList.remove("no-tr")));
  }
  $("#themeBtn").innerHTML = icon(s.theme === "light" ? "moon" : "sun");
  setPressed($("#outMode"), s.outMode);
  $("#folderRow").hidden = s.outMode !== "folder";
  const of = $("#outFolder");
  of.textContent = s.outFolder || "Choose a folder"; of.classList.toggle("none", !s.outFolder); of.title = s.outFolder || "Choose the folder";
  $("#exists").value = s.exists;
  if (document.activeElement !== $("#crs")) $("#crs").value = (s.crs || "").replace(/^EPSG:/i, "");
  $("#crsAll").checked = !!s.crsAll;
  $("#crsAll").disabled = !(s.crs || "").trim();
  $("#crsAllRow").classList.toggle("dis", !(s.crs || "").trim());
  $("#leaveOut").checked = !!s.leaveOut; $("#notify").checked = !!s.notify;
  $("#moreDrives").checked = !!s.moreDrives; $("#keepDays").value = String(s.keepDays);
  setPressed($("#parallel"), s.parallel);
  $("#sum-perf").textContent = s.parallel + (s.parallel == 1 ? " file at once" : " files at once");
}
async function setSetting(patch) {
  Object.assign(S.settings, patch);
  applySettings(); for (const tr of rowCache.values()) tr._sig = ""; render();
  try { await api("/api/settings", patch); } catch (e) { toast(e.message, "err"); }
  soon();
}
$("#outMode").onclick = e => { const b = e.target.closest("button"); if (!b) return; if (b.dataset.v === "folder" && !S.settings.outFolder) pickOut(); else setSetting({ outMode: b.dataset.v }); };
async function pickOut() {
  try { const r = await api("/api/pick", { kind: "outfolder" }); if (r.folder) { S.settings.outFolder = r.folder; setSetting({ outMode: "folder", outFolder: r.folder }); } } catch (e) { toast(e.message, "err"); }
}
$("#outBrowse").onclick = pickOut; $("#outFolder").onclick = pickOut;
$("#exists").onchange = e => setSetting({ exists: e.target.value });
$("#parallel").onclick = e => { const b = e.target.closest("button"); if (b) setSetting({ parallel: +b.dataset.v }); };
$("#crsAll").onchange = e => setSetting({ crsAll: e.target.checked });
$("#leaveOut").onchange = e => setSetting({ leaveOut: e.target.checked });
$("#notify").onchange = e => setSetting({ notify: e.target.checked });
$("#moreDrives").onchange = e => setSetting({ moreDrives: e.target.checked });
$("#keepDays").onchange = e => setSetting({ keepDays: +e.target.value });
function crsValue() {
  const v = $("#crs").value.trim().replace(/^EPSG:/i, "");
  const ok = v === "" || /^\d{4,6}$/.test(v);
  $("#crsBox").classList.toggle("bad", !ok);
  return ok ? v : null;
}
$("#crs").addEventListener("input", crsValue);
$("#crs").addEventListener("change", () => { const v = crsValue(); if (v !== null) setSetting({ crs: v, crsAll: v ? S.settings.crsAll : false }); });
$("#crs").addEventListener("keydown", e => { if (e.key === "Enter") e.target.blur(); });
$("#themeBtn").onclick = () => setSetting({ theme: S.settings.theme === "light" ? "dark" : "light" });
for (const sec of $$(".sec.fold")) sec.querySelector(".sec-h").onclick = () => sec.classList.toggle("closed");

// ---------- clip to AOI ----------
async function addAois(paths, ids) {      // ids: the files that one AOI is chosen for; else each file finds its own
  let got = null;
  for (const path of paths) {
    const going = api("/api/aoi", { path });
    setTimeout(soon, 60);
    try {
      const r = await going, a = r.aois.find(x => x.id === r.id);
      if (a && a.error) toast(`${a.name}: ${a.error}`, "err", 9000); else got = r.id;
    } catch (e) { toast(e.message, "err"); }
  }
  if (ids && got != null) await pickFor(ids, paths.length > 1 ? "auto" : got);
  soon(); setTimeout(soon, 700);         // how the files lie to it is known a moment later
}
async function pickFor(ids, pick) {
  try { await api("/api/clip", { ids, pick }); } catch (e) { toast(e.message, "err"); }
  soon(); setTimeout(soon, 700);
}
async function pickAoi(ids) {
  try { const r = await api("/api/pick", { kind: "aoi" }); if (r.paths) await addAois(r.paths, ids); } catch (e) { toast(e.message, "err"); }
}
$("#aoiBrowse").onclick = $("#aoiPath").onclick = () => pickAoi();
$("#aois").addEventListener("click", e => {
  const b = e.target.closest("button[data-drop]");
  if (b) api("/api/aoi", { id: +b.dataset.drop, remove: true }).then(soon, err => toast(err.message, "err", 9000));
});
$("#aois").addEventListener("change", e => {
  const id = +e.target.dataset.layer, layer = e.target.value;
  e.target.blur();
  if (id) api("/api/aoi", { id, layer }).then(r => {
    const a = r.aois.find(x => x.id === id);
    if (a && a.error) toast(`${a.name}: ${a.error}`, "err", 9000);
    soon(); setTimeout(soon, 700);
  }, err => toast(err.message, "err"));
});
$("#detail").addEventListener("change", e => {
  const j = job(S.focus); if (e.target.id !== "jobAoi" || !j) return;
  const v = e.target.value, ids = alike(j);
  e.target.blur();
  if (v === "add") { e.target.value = String(j.pick); pickAoi(ids); }
  else pickFor(ids, v === "auto" || v === "none" ? v : +v);
});

// ---------- actions ----------
async function addPick(kind) {
  try { const r = await api("/api/pick", { kind }); if (!r.cancelled) report(r); } catch (e) { toast(e.message, "err"); }
  soon();
}
function report(r) {
  const bits = [];
  const aois = r.aois || [];
  if (aois.length) addAois(aois);
  if (r.added === 0 && !r.dupes && !aois.length && !(r.missing || []).length) bits.push("No LAS or LAZ files found there.");
  if (r.dupes) bits.push(`${r.dupes} ${r.dupes === 1 ? "file was" : "files were"} already in the queue.`);
  if (r.ignored) bits.push(`${r.ignored} ${r.ignored === 1 ? "file is" : "files are"} not LAS or LAZ and ${r.ignored === 1 ? "was" : "were"} left out.`);
  if ((r.missing || []).length) bits.push(`Couldn't find ${r.missing.slice(0, 3).join(", ")}${r.missing.length > 3 ? " and " + (r.missing.length - 3) + " more" : ""}. Drop from an open Explorer window, or use Add files.`);
  if (bits.length) toast(bits.join("\n"), r.added || aois.length ? "" : "err", 7000);
  if (r.ids && r.ids.length && S.focus == null) { S.focus = r.ids[0]; }
}
$("#addFilesBtn").onclick = () => addPick("files");
$("#addFolderBtn").onclick = () => addPick("folder");
$("#emptyFiles").onclick = () => addPick("files");
$("#emptyFolder").onclick = () => addPick("folder");
$("#goBtn").onclick = async () => {
  try {
    if (S.active) { await api("/api/stop"); toast("Stopped. What the running files had done is removed."); }
    else {
      const v = crsValue();
      if (v === null) { toast("The EPSG code should be a number such as 32640.", "err"); $("#crs").focus(); return; }
      if (v !== (S.settings.crs || "")) await setSetting({ crs: v });
      await api("/api/start");
    }
  } catch (e) { toast(e.message, "err"); if (/output folder/.test(e.message)) pickOut(); }
  soon();
};
$("#pauseBtn").onclick = async () => {
  try { await api("/api/pause"); toast("Pausing. The pieces in hand are finished first, which can take a minute or two.", "", 7000); } catch (e) { toast(e.message, "err"); }
  soon();
};
$("#clearDoneBtn").onclick = () => api("/api/clear", { which: "finished" }).then(soon);
$("#clearAllBtn").onclick = () => api("/api/clear", { which: "all" }).then(soon);

$("#rows").addEventListener("click", e => {
  const tr = e.target.closest("tr"); if (!tr) return;
  const id = +tr.dataset.id, j = job(id);
  const b = e.target.closest("button[data-act]");
  if (b && j) {
    const a = b.dataset.act;
    if (a === "reveal") api("/api/reveal", { path: j.dst });
    else if (a === "aoi") pickAoi([id]);
    else if (a === "remove") { S.sel.delete(id); if (S.focus === id) S.focus = null; api("/api/remove", { ids: [id] }).then(soon); }
    else api("/api/" + a, { id }).then(soon);
    return;
  }
  if (e.shiftKey && S.anchor != null) {
    const ids = S.jobs.map(x => x.id), a = ids.indexOf(S.anchor), z = ids.indexOf(id);
    if (!e.ctrlKey) S.sel.clear();
    for (let k = Math.min(a, z); k <= Math.max(a, z); k++) S.sel.add(ids[k]);
  } else if (e.ctrlKey) { S.sel.has(id) ? S.sel.delete(id) : S.sel.add(id); S.anchor = id; }
  else { S.sel.clear(); S.sel.add(id); S.anchor = id; }
  S.focus = id;
  render(); soon();
});
$("#rows").addEventListener("dblclick", e => {
  const tr = e.target.closest("tr"); if (!tr || e.target.closest("button")) return;
  const j = job(+tr.dataset.id); if (j && j.status === "done") api("/api/reveal", { path: j.dst });
});
function logText(j) {
  const state = { done: "Converted", failed: "Failed", skipped: "Skipped", paused: "Paused", cancelled: "Stopped", running: "Running" }[j.status] || "Ready";
  const head = [`COPC Converter __VERSION__`, `File: ${j.path || j.name}`, j.info ? `Points: ${j.info.points.toLocaleString("en-US")}, ${fmtBytes(j.size)}` : "", `Status: ${state}${j.detail ? " - " + j.detail : ""}`];
  return [...head.filter(Boolean), "", ...j.log.map(([t, s]) => fmtClock(t).padStart(7) + "  " + s)].join("\r\n");
}
async function copyText(text) {
  try { await navigator.clipboard.writeText(text); return true; } catch (e) { /* not allowed: the old way */ }
  const t = document.createElement("textarea");
  t.value = text; t.style.cssText = "position:fixed;opacity:0"; document.body.append(t); t.select();
  try { return document.execCommand("copy"); } finally { t.remove(); }
}
$("#detail").addEventListener("click", async e => {
  const j = e.target.closest("#copyLog") && job(S.focus);
  if (j && j.log) { const ok = await copyText(logText(j)); toast(ok ? "Log copied." : "The log couldn't be copied.", ok ? "ok" : "err"); }
});
$("#detail").addEventListener("click", e => {
  const b = e.target.closest("button[data-dact]"); const j = job(S.focus); if (!b || !j) return;
  if (b.dataset.dact === "discard") { api("/api/discard", { id: j.id }).then(soon); return; }
  if (b.dataset.dact === "again") { api("/api/retry", { id: j.id }).then(soon); return; }
  api("/api/reveal", { path: b.dataset.dact === "out" ? j.dst : j.path });
});

// ---------- keyboard and paste ----------
const typing = () => /^(INPUT|SELECT|TEXTAREA)$/.test(document.activeElement.tagName);
document.addEventListener("keydown", e => {
  if (!$("#modal").hidden) { if (e.key === "Escape" || e.key === "Enter") { e.preventDefault(); $("#modal").hidden = true; } return; }
  if (e.key === "F1") { e.preventDefault(); help(); return; }
  if (e.ctrlKey && e.key.toLowerCase() === "o") { e.preventDefault(); addPick(e.shiftKey ? "folder" : "files"); return; }
  if (e.ctrlKey && e.key === "Enter") { e.preventDefault(); if (!S.active) $("#goBtn").click(); return; }
  if (typing()) return;
  if (e.key === "Escape") { if (S.sel.size) { S.sel.clear(); S.focus = null; render(); } return; }
  if (e.key === "Delete" && S.sel.size) {
    const ids = [...S.sel].filter(id => (job(id) || {}).status !== "running");
    S.sel.clear(); if (ids.includes(S.focus)) S.focus = null;
    api("/api/remove", { ids }).then(soon); return;
  }
  if (e.ctrlKey && e.key.toLowerCase() === "a") { e.preventDefault(); S.jobs.forEach(j => S.sel.add(j.id)); render(); return; }
  if (e.key === "ArrowDown" || e.key === "ArrowUp") {
    if (!S.jobs.length) return;
    e.preventDefault();
    const ids = S.jobs.map(j => j.id); let k = ids.indexOf(S.focus);
    k = k < 0 ? 0 : Math.max(0, Math.min(ids.length - 1, k + (e.key === "ArrowDown" ? 1 : -1)));
    S.focus = ids[k]; S.sel.clear(); S.sel.add(S.focus); S.anchor = S.focus; render(); soon();
    const tr = rowCache.get(S.focus); if (tr) tr.scrollIntoView({ block: "nearest" });
  }
});
document.addEventListener("paste", e => {
  if (typing()) return;
  const text = (e.clipboardData && e.clipboardData.getData("text")) || "";
  const paths = text.split(/\r?\n/).map(s => s.trim().replace(/^"|"$/g, "")).filter(s => /^([a-zA-Z]:\\|\\\\)/.test(s));
  if (paths.length) { e.preventDefault(); api("/api/add", { paths }).then(r => { report(r); soon(); }); }
  else if (e.clipboardData && e.clipboardData.files.length) {
    e.preventDefault();
    const items = [...e.clipboardData.files].map(f => ({ name: f.name, size: f.size }));
    api("/api/drop", { items }).then(r => { report(r); soon(); });
  }
});

// ---------- drag and drop from Explorer ----------
// The browser hides full paths, so the server looks for the dropped names in the open Explorer windows.
let dragDepth = 0;
const isFileDrag = e => e.dataTransfer && [...e.dataTransfer.types].includes("Files");
window.addEventListener("dragenter", e => { if (!isFileDrag(e)) return; e.preventDefault(); dragDepth++; $("#drop").hidden = false; });
window.addEventListener("dragover", e => { if (isFileDrag(e)) { e.preventDefault(); e.dataTransfer.dropEffect = "copy"; } });
window.addEventListener("dragleave", e => { if (isFileDrag(e) && --dragDepth <= 0) { dragDepth = 0; $("#drop").hidden = true; } });
window.addEventListener("drop", async e => {
  if (!isFileDrag(e)) return;
  e.preventDefault(); dragDepth = 0; $("#drop").hidden = true;
  const items = [];
  for (const it of e.dataTransfer.items) {
    if (it.kind !== "file") continue;
    const entry = it.webkitGetAsEntry && it.webkitGetAsEntry(), f = it.getAsFile();
    if (f) items.push({ name: f.name, size: entry && entry.isDirectory ? -1 : f.size, dir: !!(entry && entry.isDirectory) });
  }
  if (!items.length) return;
  try { const r = await api("/api/drop", { items }); report(r); } catch (err) { toast(err.message, "err"); }
  soon();
});

// ---------- help ----------
function help() {
  modal(`<h2>COPC Converter</h2>
  <p>Turns LAS and LAZ point clouds into <b>Cloud Optimized Point Clouds</b> (.copc.laz): a LAZ 1.4 file whose points are arranged in an octree, so viewers and web maps can stream just the part and the detail they need. Every point is kept, with all its attributes and extra fields.</p>
  <h3>How a file is converted</h3>
  <ul>
    <li>The points are read in parallel and sorted into small areas on disk, so a file of any size fits: memory only ever holds a few blocks at once.</li>
    <li>The top levels of the octree are filled from an even sample of the whole cloud; the blocks below are built and compressed on every core.</li>
    <li>Point formats 0 to 5 become 6 or 7, as COPC requires. Coordinate systems and extra-field names are carried over.</li>
  </ul>
  <h3>Clip to AOI</h3>
  <ul>
    <li>Choose or drop a Shapefile, GeoPackage, KML, KMZ, GeoJSON, DXF (closed lines), GML, FlatGeobuf or MapInfo file, or a .gdb folder. Only the points inside its polygons are converted, and holes are left out.</li>
    <li>For several sites, add an AOI file for each, or one file with all the polygons. Each point cloud is clipped to the AOI that touches it. Where several do, the one added last is used.</li>
    <li>To choose the AOI of a file yourself, or convert it whole, select the file and set Clip below the list. That works during a run too, except for the file that is being converted.</li>
    <li>Files that no AOI touches are skipped. Press Choose AOI beside one, or add the right AOI, and it goes back in the queue or in the current run.</li>
    <li>An AOI is reprojected to each file's coordinate system.</li>
    <li>The outputs get _clip in their names, so they don't replace a conversion of the whole file. With an AOI, COPC files can be converted too.</li>
    <li>AOIs are not remembered when the window closes.</li>
  </ul>
  <h3>Memory and disk</h3>
  <ul>
    <li>Each file looks at the free memory when it starts and sizes its work to fit; close other heavy programs for the fastest run.</li>
    <li>Temp files take about 42 bytes a point (about 25 GB for 600 million points) and are removed as soon as they are used, or when a file is stopped. On slower drives they are compressed to about a third. Drives with room are filled first, the network last; Disk space shows the plan.</li>
  </ul>
  <h3>Pause and continue</h3>
  <ul>
    <li>Pause finishes the pieces in hand and keeps the temp files. Continue goes on from there, also after closing the window or restarting the PC.</li>
    <li>A run that failed or was cut off is kept in the same way. Stop removes everything, and so does Discard.</li>
  </ul>
  <h3>Keys</h3>
  <div class="keys"><span><kbd>Ctrl</kbd> <kbd>O</kbd></span><span>Add files (with <kbd>Shift</kbd>: a folder)</span>
  <span><kbd>Ctrl</kbd> <kbd>Enter</kbd></span><span>Convert</span>
  <span><kbd>Esc</kbd></span><span>Clear the selection</span>
  <span><kbd>Del</kbd></span><span>Remove the selected files from the list</span>
  <span><kbd>Ctrl</kbd> <kbd>V</kbd></span><span>Add files whose paths, or which, you copied</span></div>
  <p style="margin-top:14px;color:var(--faint);font-size:12px">Version ${VERSION}. Uses copclib, laspy and PDAL. Closing the window stops conversions; what they have done is kept for the next start.</p>
  <div class="runs"><span id="runsOn"></span><button class="btn sm" id="pyBtn">Change…</button></div>`);
  fetch("/api/who").then(r => r.json()).then(w => { $("#runsOn").innerHTML = `Runs on ${w.bundle ? "its own " : ""}Python ${esc(w.python)}<code>${esc(w.folder)}</code>`; $("#pyBtn").hidden = w.bundle; });
  $("#pyBtn").onclick = async () => {
    try { await api("/api/python"); } catch (err) { $("#modal").hidden = true; toast(err.message, "err"); return; }
    $("#pyBtn").disabled = S.moving = true;
    for (let i = 0; i < 80; i++) {          // that page takes this address over, so the window stays
      await new Promise(r => setTimeout(r, 200));
      try { if ((await (await fetch("/api/who", { cache: "no-store" })).json()).setup) { location.replace("/"); return; } } catch { }
    }
  };
}
$("#helpBtn").onclick = help;

// ---------- lifecycle ----------
function bye() {
  const q = new URLSearchParams({ t: TOKEN, page: PAGE, w: window.outerWidth, h: window.outerHeight, x: window.screenX, y: window.screenY });
  navigator.sendBeacon("/api/bye?" + q.toString());
}
window.addEventListener("pagehide", bye);
window.addEventListener("beforeunload", e => { if (S.active) { e.preventDefault(); e.returnValue = ""; } });
const ping = () => api("/api/ping", { page: PAGE }).catch(() => {});
ping(); setInterval(ping, 5000);
document.addEventListener("visibilitychange", () => { if (!document.hidden) { ping(); soon(); } });
poll();
</script>
</body>
</html>
'''

# The page that looks for a Python. __STYLE__ and __SPRITE__ are taken from the page above.
SETUP_PAGE = r'''<!doctype html>
<html lang="en" data-theme="__THEME__">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>COPC Converter</title>
<link rel="icon" href="/favicon.svg" type="image/svg+xml">
<style>
__STYLE__
/* ---------- the set-up page: one card in the middle of the same window ---------- */
main.set { display: flex; padding: 0 14px 14px; overflow-y: auto; }
.wiz { width: min(640px, 100%); margin: auto; flex: none; }
.w-t { padding: 24px 26px 18px; }
.w-t h2 { margin: 0 0 6px; font-size: 21px; font-weight: 400; line-height: 1.25; }
.w-t p { margin: 0; color: var(--muted); line-height: 1.55; }
.pys { border-top: 1px solid var(--border); max-height: 292px; overflow-y: auto; }
.py { display: grid; grid-template-columns: 18px minmax(0, 1fr) auto; gap: 13px; align-items: center; min-height: 52px; padding: 6px 18px 6px 26px; }
.py + .py { border-top: 1px solid var(--rule); }
.py .two b { font-size: 13.2px; }
.py .two small { font-family: var(--mono); font-size: 11px; }
.py .end { display: flex; align-items: center; gap: 10px; font-size: 12px; color: var(--muted); white-space: nowrap; }
.w-s { border-top: 1px solid var(--border); padding: 18px 26px 20px; }
.w-s h3 { margin: 0 0 5px; font-size: 15px; font-weight: 500; }
.w-s > p { margin: 0 0 14px; color: var(--muted); line-height: 1.55; }
.w-s .dgrid { grid-template-columns: repeat(3, minmax(0, 1fr)); margin-bottom: 12px; }
.w-s .err-box { margin: 0 0 16px; }
.err-box pre { margin: 6px 0 0; max-height: 120px; overflow: auto; white-space: pre-wrap; font: 400 11px/1.5 var(--mono); opacity: .85; }
.where { font-size: 11.5px; color: var(--faint); margin-bottom: 16px; }
.where code { font-family: var(--mono); font-size: 11.2px; color: var(--muted); word-break: break-all; }
.w-b { display: flex; gap: 8px; }
.big-n { font-size: 34px; font-weight: 300; letter-spacing: -.02em; line-height: 1.1; }
.big-n small { font-size: 14px; font-weight: 400; color: var(--muted); letter-spacing: 0; margin-left: 5px; }
.w-s .bar { height: 5px; margin: 12px 0 8px; }
.w-l { display: flex; justify-content: space-between; gap: 12px; font-size: 12px; color: var(--muted); margin-bottom: 16px; min-height: 18px; }
</style>
</head>
<body>
__SPRITE__
<header class="top">
  <div class="brand">
    <svg class="logo" viewBox="0 0 64 64" aria-hidden="true"><use href="#i-logo"/></svg>
    <h1>COPC Converter</h1>
  </div>
</header>
<main class="set"><section class="pane wiz">
  <div class="w-t" id="head" aria-live="polite"></div>
  <div class="pys" id="pys"></div>
  <div class="w-s" id="step" hidden></div>
</section></main>
<script>
"use strict";
const TOKEN = "__TOKEN__", PAGE = Math.random().toString(36).slice(2);
const $ = s => document.querySelector(s), sleep = ms => new Promise(r => setTimeout(r, ms));
const esc = s => String(s ?? "").replace(/[&<>"']/g, c => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
const mb = b => (b / 1e6).toFixed(0), gb = b => (b / 1e9).toFixed(b >= 1e10 ? 0 : 1);
const icon = (id, cls) => `<svg class="ic st ${cls}"><use href="#i-${id}"/></svg>`;
async function api(path, body = {}) {
  const r = await fetch(path, { method: "POST", headers: { "X-Token": TOKEN, "Content-Type": "application/json" }, body: JSON.stringify(body) })
    .catch(() => { throw Object.assign(new Error("COPC Converter isn't answering. It may have stopped."), { lost: true }); });
  const j = await r.json();
  if (!r.ok) throw new Error(j.error || "HTTP " + r.status);
  return j;
}
const shown = {};
function put(id, html) { if (shown[id] !== html) { shown[id] = html; $(id).innerHTML = html; } }

const MARK = { busy: `<div class="spin"></div>`, wait: icon("wait", "mute"), no: icon("skip", "mute"), basic: icon("warn", "warn"), full: icon("check", "ok") };
function row(p, s) {
  const pick = s.phase === "ask" && p.level && (s.choose || p.level === "basic" || s.error);
  return `<div class="py">${MARK[p.state] || MARK.wait}<div class="two"><b>${esc(p.name)}${p.version && p.name === "Python" ? " " + esc(p.version) : ""}</b><small title="${esc(p.python)}">${esc(p.python)}</small></div>
    <div class="end"><span>${esc(p.state === "busy" ? "checking" : p.note)}</span>${pick ? `<button class="btn sm" data-use="${esc(p.python)}">Use it</button>` : ""}</div></div>`;
}

const SAY = {
  scan: ["Looking for Python", "COPC Converter needs a Python that has copclib, laspy, PDAL and GDAL. It is checking the ones on this PC."],
  download: ["Downloading Python", "Closing the window pauses the download. It carries on from there the next time."],
  install: ["Setting up Python", "Unpacking the packages. This takes a minute or two."],
  check: ["Setting up Python", "Checking that it runs."],
  start: ["Starting COPC Converter", "The converter opens in this window."],
};
SAY.done = SAY.start;

function draw(s) {
  let [t, p] = SAY[s.phase] || ["", ""];
  const basic = s.found.some(f => f.level === "basic"), n = s.found.length;
  if (s.phase === "ask") {
    if (s.error && s.failed === "download") [t, p] = ["The set-up didn't finish", "The Pythons on this PC are as they were. What has been downloaded is kept for the next try."];
    else if (s.choose) [t, p] = ["Choose a Python", "COPC Converter runs on the one you pick, and uses it again next time."];
    else if (s.error && s.failed === "start") [t, p] = ["Python was found but didn't start", "Look again to retry it, or let COPC Converter download its own."];
    else if (basic) [t, p] = ["Python was found, with parts missing", "It can convert, but clipping to an AOI needs GDAL, and files with an older kind of coordinate system (GeoTIFF keys) need PDAL."];
    else [t, p] = [n === 1 ? "This PC's Python doesn't have what's needed" : "No Python on this PC has what's needed", "COPC Converter can download one that does. The ones below stay as they are."];
  }
  put("#head", `<h2>${esc(t)}</h2><p>${esc(p)}</p>`);
  const list = ["scan", "ask", "start", "done"].includes(s.phase) && n > 0;
  $("#pys").hidden = !list;
  if (list) put("#pys", s.found.map(f => row(f, s)).join(""));

  const err = s.error && s.phase === "ask" ? `<div class="err-box">${esc(s.error)}${s.detail ? `<pre>${esc(s.detail)}</pre>` : ""}</div>` : "";
  let h = "";
  if (s.phase === "ask") {
    const offer = !s.own, tight = s.free != null && s.free < 1e9;
    h = err + (offer ? `<h3>Download Python for COPC Converter</h3>
      <p>Python 3.13 with copclib, laspy, PDAL and GDAL, from conda-forge and PyPI. It gets its own folder and needs no admin rights.</p>
      <div class="dgrid"><div>Download<b>${mb(s.total)}<small>MB</small></b></div><div>On disk<b>${mb(s.disk)}<small>MB</small></b></div>
      <div>Free now<b${tight ? ' style="color:var(--neg-ink)"' : ""}>${s.free == null ? "–" : gb(s.free) + "<small>GB</small>"}</b></div></div>
      <div class="where">Folder: <code>${esc(s.folder)}</code></div>` : "") +
      `<div class="w-b">${offer ? `<button class="btn${s.choose ? "" : " primary"}" data-do="download">${s.error && s.failed === "download" ? "Try again" : s.got ? "Continue the download" : "Download and set up"}</button>` : ""}<button class="btn ghost" data-do="scan">Look again</button></div>`;
  } else if (s.phase === "download") {
    const left = s.got > 2e6 && s.secs > 2 ? (s.total - s.got) / (s.got / s.secs) : 0;
    h = `<div class="big-n" id="n1"></div><div class="bar"><i id="n2"></i></div><div class="w-l"><span id="n3"></span><span id="n4"></span></div><div class="w-b"><button class="btn" data-do="cancel">Cancel</button></div>`;
    put("#step", h); h = null;
    put("#n1", `${mb(s.got)}<small>of ${mb(s.total)} MB</small>`); $("#n2").style.width = (100 * s.got / s.total).toFixed(1) + "%";
    put("#n3", s.secs > 2 ? `${(s.got / s.secs / 1e6).toFixed(1)} MB a second` : ""); put("#n4", left > 60 ? `about ${Math.round(left / 60)} min left` : left > 0 ? "under a minute left" : "");
  } else if (s.phase === "install" || s.phase === "check") {
    const f = s.phase === "check" ? 1 : Math.min(1, (s.done || 0) / (s.steps || 1));
    put("#step", `<div class="bar"><i id="n2"></i></div><div class="w-l"><span id="n3"></span></div>`); h = null;
    $("#n2").style.width = (100 * f).toFixed(1) + "%"; put("#n3", s.phase === "check" ? "Almost there" : `${Math.round(100 * f)}%`);
  }
  if (h !== null) { put("#step", h); for (const k of ["#n1", "#n3", "#n4"]) delete shown[k]; }
  $("#step").hidden = h === "";
}

document.addEventListener("click", async e => {
  const b = e.target.closest("button"); if (!b) return;
  b.disabled = true;
  try {
    if (b.dataset.use) await api("/api/use", { python: b.dataset.use });
    else await api("/api/" + b.dataset.do);
  } catch { }
  await sleep(150); b.disabled = false;
});

// The Python that was found or downloaded takes this address over, so the window stays where it is.
async function cross() {
  put("#head", `<h2>${SAY.start[0]}</h2><p>${SAY.start[1]}</p>`);
  for (const t0 = Date.now(); Date.now() - t0 < 30000; await sleep(200)) {
    try { const j = await (await fetch("/api/who", { cache: "no-store" })).json(); if (!j.setup) { location.replace("/"); return true; } } catch { }
  }
  put("#head", "<h2>COPC Converter has stopped</h2><p>If no other COPC Converter window has opened, close this one and start it again.</p>");
  $("#pys").hidden = $("#step").hidden = true;
}
(async () => {
  api("/api/ping", { page: PAGE }); setInterval(() => api("/api/ping", { page: PAGE }).catch(() => {}), 5000);
  for (let miss = 0; ; await sleep(300)) {
    let s; try { s = await api("/api/state"); miss = 0; } catch { if (++miss < 2) continue; await cross(); return; }
    draw(s);
    if (s.phase === "done") { await cross(); return; }
  }
})();
window.addEventListener("pagehide", () => navigator.sendBeacon("/api/bye?" + new URLSearchParams({ t: TOKEN, page: PAGE })));
</script>
</body>
</html>
'''

# Embedded typefaces, unmodified, served at /f/<name>:
#   outfit.woff     - Outfit 1.100, Copyright 2021 The Outfit Project Authors (https://github.com/Outfitio/Outfit-Fonts)
#   geistmono.woff2 - Geist Mono 1.701, Copyright 2024 The Geist Project Authors (https://github.com/vercel/geist-font)
# Both are licensed under the SIL Open Font License, Version 1.1. See OFL.txt and THIRD_PARTY_NOTICES.md.
FONTS = {
    "outfit.woff": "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",
    "geistmono.woff2": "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",
}


if __name__ == "__main__":
    if sys.argv[1:2] == ["--probe"]:
        probe_here()
        sys.exit(0)
    if len(sys.argv) == 5 and sys.argv[1] == "--share":
        sys.exit(look_at(*sys.argv[2:5]))
    if len(sys.argv) >= 4 and sys.argv[1] == "--worker":
        try:
            sys.exit(run_worker(*sys.argv[2:7]))
        except AoiError as exc:
            print(exc, file=sys.stderr, flush=True)
            sys.exit(1)
        except MemoryError as exc:
            print(f"Out of memory: {exc}. Close other programs, or set Files at once to 1.",
                  file=sys.stderr, flush=True)
            sys.exit(1)
        except Exception as exc:
            import traceback

            traceback.print_exc()
            print(f"{type(exc).__name__}: {exc}", file=sys.stderr, flush=True)
            sys.exit(1)
    try:
        gui_main()
    except Exception:
        import traceback

        show_error("COPC Converter - fatal error", traceback.format_exc())
