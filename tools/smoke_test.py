"""Checks a copy of COPC Converter with its own Python. build_setup.py runs it twice, on the folder that goes into
the setup file and on an installed copy:

    <copy>\\python\\python.exe smoke_test.py <copy> <version>

Everything has to come from that copy, on a PC where nothing else is installed. It makes small point clouds and
AOIs, converts them the way the window does, reads the results back and counts points.
"""
import importlib.machinery
import importlib.util
import json
import os
import re
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import urllib.request

COPY, VERSION = os.path.abspath(sys.argv[1]), sys.argv[2]
APP = os.path.join(COPY, "app", "COPC_Converter (copclib).pyw")
WINDOWS = os.name == "nt"
failures = []


def check(name, ok, info=""):
    print("{}  {}{}".format("PASS" if ok else "FAIL", name, ": " + str(info) if info != "" else ""), flush=True)
    if not ok:
        failures.append(name)


def inside(path):
    return os.path.normcase(os.path.realpath(path)).startswith(os.path.normcase(os.path.realpath(COPY)) + os.sep)


# ---- the parts (the app first: it tells Windows where the DLLs of this Python are)
loader = importlib.machinery.SourceFileLoader("copc_app", APP)
app = importlib.util.module_from_spec(importlib.util.spec_from_loader("copc_app", loader))
sys.modules["copc_app"] = app
loader.exec_module(app)
for name in ("copclib", "laspy", "lazrs", "numpy", "pdal"):
    try:
        mod = importlib.import_module(name)
        check(name + " comes with it", inside(mod.__file__), getattr(mod, "__version__", ""))
    except Exception as exc:
        check(name + " comes with it", False, repr(exc))

if failures:
    sys.exit("FAILED: " + ", ".join(failures))
import laspy  # noqa: E402
import numpy as np  # noqa: E402

check("version", app.VERSION == VERSION, app.VERSION)
for tool in ("ogrinfo", "ogr2ogr", "gdaltransform"):
    try:
        check(tool + " comes with it", inside(app.gdal_tool(tool)))
    except Exception as exc:
        check(tool + " comes with it", False, exc)
check("it has everything it needs", app.level_here() == "full", app.level_here())

if WINDOWS:
    r = subprocess.run([sys.executable, "-c", "import os,sys\n"
                        "for v,n in (('TCL_LIBRARY','tcl8.6'),('TK_LIBRARY','tk8.6')): os.environ[v]=os.path.join(sys.prefix,'Library','lib',n)\n"
                        "import tkinter; from tkinter import filedialog; t=tkinter.Tk(); t.withdraw(); print(t.eval('info patchlevel')); t.destroy()"],
                       capture_output=True, text=True)
    check("the Browse dialogs (Tk)", r.returncode == 0, (r.stdout or r.stderr).strip()[-300:])

# ---- point clouds and AOIs to work on
tmp = tempfile.mkdtemp(prefix="copc_smoke_")
rng = np.random.default_rng(1)
X0, Y0, SIDE = 640000.0, 2600000.0, 400.0
GEOKEYS = (1, 1, 0, 3, 1024, 0, 1, 1, 1025, 0, 1, 1, 3072, 0, 1, 32640)       # UTM 40N as GeoTIFF keys


def cloud(name, n, fmt, keys=False):
    head = laspy.LasHeader(point_format=fmt, version="1.4" if fmt >= 6 else "1.2")
    head.scales, head.offsets = [0.001] * 3, [X0, Y0, 0]
    if keys:
        head.vlrs.append(laspy.VLR("LASF_Projection", 34735, "", np.array(GEOKEYS, "<u2").tobytes()))
    las = laspy.LasData(head)
    las.x, las.y = X0 + rng.random(n) * SIDE, Y0 + rng.random(n) * SIDE
    las.z = 20 + 5 * np.sin(np.asarray(las.x) / 30) + rng.random(n)
    las.intensity = rng.integers(0, 60000, n, dtype="u2")
    path = os.path.join(tmp, name)
    las.write(path)
    return path


def points(path):
    with laspy.open(path) as f:
        las = f.read()
    return np.asarray(las.x), np.asarray(las.y), app.header_wkt(las.header)


def convert(src, crs="", aoi=None, env=None, timeout=600):
    """One file through the app's worker, as the window starts it."""
    dst = os.path.join(tmp, "out_{}.copc.laz".format(time.perf_counter_ns()))
    args = [sys.executable, APP, "--worker", src, dst, crs]
    if aoi:
        area = app.read_aoi(aoi)
        path = dst + ".json"
        with open(path, "w", encoding="utf-8") as fh:
            json.dump({k: area[k] for k in ("polygons", "wkt", "epsg")}, fh)
        args.append(path)
    here = os.path.join(sys.prefix, *(("Library", "bin") if WINDOWS else ("bin",)))
    r = subprocess.run(args, capture_output=True, text=True, timeout=timeout, env={**app.gdal_env(here), **(env or {})})
    return dst if r.returncode == 0 and os.path.exists(dst) else None, (r.stderr or r.stdout).strip()[-400:]


def converted(name, src, want, slack=0, epsg="32640", **kw):
    t = time.perf_counter()
    try:
        dst, why = convert(src, **kw)
        if not dst:
            return check(name, False, why)
        x, y, wkt = points(dst)
        crs_ok = not epsg or app.epsg_of(app.flat_crs(wkt)) == epsg
        check(name, abs(len(x) - want) <= slack and crs_ok,
              "{:,} points{} in {:.1f} s".format(len(x), ", EPSG:" + epsg if crs_ok and epsg else ", coordinate system lost" if epsg else "",
                                                 time.perf_counter() - t))
        return dst
    except Exception as exc:
        check(name, False, repr(exc))


print("\nConverting")
small, keys, big = cloud("small.laz", 300_000, 6), cloud("keys.las", 200_000, 1, keys=True), cloud("big.laz", 3_000_000, 7)
done = converted("LAZ, coordinate system set by hand (PDAL)", small, 300_000, crs="EPSG:32640")
converted("LAS 1.2 with GeoTIFF keys (PDAL)", keys, 200_000)
converted("3 million points, on several cores", big, 3_000_000, crs="EPSG:32640")

print("\nClipping")
box = (X0 + 100, Y0 + 50, X0 + 300, Y0 + 250)
corners = [(box[0], box[1]), (box[2], box[1]), (box[2], box[3]), (box[0], box[3]), (box[0], box[1])]
lonlat = app.run_gdal("gdaltransform", "-s_srs", "EPSG:32640", "-t_srs", "EPSG:4326", "-output_xy",
                      text="".join("{} {}\n".format(*c) for c in corners)).split()
ring = " ".join("{},{}".format(lonlat[i], lonlat[i + 1]) for i in range(0, len(lonlat), 2))
kml = os.path.join(tmp, "AOI 1 & 2 \u0645\u0648\u0642\u0639.kml")
with open(kml, "w", encoding="utf-8") as fh:
    fh.write('<?xml version="1.0" encoding="UTF-8"?><kml xmlns="http://www.opengis.net/kml/2.2"><Document><Placemark><name>AOI</name>'
             "<Polygon><outerBoundaryIs><LinearRing><coordinates>" + ring + "</coordinates></LinearRing></outerBoundaryIs></Polygon>"
             "</Placemark></Document></kml>")
x, y, _ = points(small)
want = int(((x >= box[0]) & (x <= box[2]) & (y >= box[1]) & (y <= box[3])).sum())
aois = {"KML": kml}
for name, driver, ext in (("Shapefile", "ESRI Shapefile", "shp"), ("GeoPackage", "GPKG", "gpkg"), ("GeoJSON", "GeoJSON", "geojson")):
    try:
        aois[name] = os.path.join(tmp, "aoi." + ext)
        app.run_gdal("ogr2ogr", "-f", driver, aois[name], kml)
    except Exception as exc:
        check("writing a " + name, False, exc)
if done:
    for name, path in aois.items():
        converted("clip to a " + name, done, want, slack=max(5, want // 5000), aoi=path)
    wrong = {"PROJ_LIB": tmp, "PROJ_DATA": tmp, "GDAL_DATA": tmp}
    os.environ.update(wrong)
    converted("the same with another program's PROJ_LIB and GDAL_DATA", done, want, slack=max(5, want // 5000), aoi=kml)
    for k in wrong:
        os.environ.pop(k)

# ---- the window's server, started by COPC Converter.exe
print("\nStarting it")


def ask(url, token="", body=None):
    req = urllib.request.Request(url, data=None if body is None else json.dumps(body).encode(),
                                 headers={"X-Token": token, "Content-Type": "application/json"})
    with urllib.request.build_opener(urllib.request.ProxyHandler({})).open(req, timeout=10) as r:
        return r.read().decode("utf-8")


exe = os.path.join(COPY, "COPC Converter.exe" if WINDOWS else "copc-converter")
with socket.socket() as s:
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
url = "http://127.0.0.1:{}/".format(port)
work = os.path.join(tmp, "My clouds & AOI")
os.makedirs(work)
shutil.copy(small, os.path.join(work, "site 1.laz"))
env = {**os.environ, "APPDATA": os.path.join(tmp, "appdata"), "PYTHONPATH": tmp, "PYTHONHOME": tmp}   # it has to ignore these two
t = time.perf_counter()
r = subprocess.run([exe, "--no-browser", "--port", str(port), os.path.join(work, "site 1.laz"), kml], env=env, timeout=60)
who = {}
while not who and time.perf_counter() - t < 60:
    try:
        who = json.loads(ask(url + "api/who"))
    except OSError:
        time.sleep(0.1)
check("the exe opens the app", who.get("version") == VERSION, "{:.1f} s".format(time.perf_counter() - t) if who else "no answer")
if who:
    check("on its own Python", who.get("bundle") is True and inside(os.path.join(who["folder"], "x")), who["python"])
    token = re.search(r'TOKEN = "([^"]+)"', ask(url)).group(1)
    ask(url + "api/ping", token, {"page": "smoke"})
    state, started, t = {}, False, time.perf_counter()
    while time.perf_counter() - t < 120:
        state = json.loads(ask(url + "api/state", token, {}))
        ask(url + "api/ping", token, {"page": "smoke"})
        jobs, aoi = state["jobs"], state["aoi"]
        if not started and jobs and jobs[0]["status"] == "ready" and aoi and not aoi["busy"]:
            ask(url + "api/settings", token, {"crs": "32640"})
            ask(url + "api/start", token, {})
            started = True
        elif started and jobs[0]["status"] in ("done", "failed", "skipped"):
            break
        time.sleep(0.2)
    job = (state.get("jobs") or [{}])[0]
    made = [f for f in os.listdir(work) if f.endswith(".copc.laz")]
    got = len(points(os.path.join(work, made[0]))[0]) if made else 0
    check("a file and an AOI dropped on it", job.get("status") == "done" and abs(got - want) <= max(5, want // 5000),
          "{}, {:,} points".format(made[0], got) if made else job.get("error") or job.get("status"))
    ask(url + "api/bye?t={}&page=smoke".format(token), token, {})
    t, gone = time.perf_counter(), False
    while not gone and time.perf_counter() - t < 20:
        try:
            ask(url + "api/who")
            time.sleep(0.3)
        except OSError:
            gone = True
    check("closing the window stops it", gone)

shutil.rmtree(tmp, ignore_errors=True)
print()
print("FAILED: " + ", ".join(failures) if failures else "All checks passed.", flush=True)
sys.exit(1 if failures else 0)
