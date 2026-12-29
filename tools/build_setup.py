"""Builds the setup file of COPC Converter: one .exe with the app and its own Python inside.

    "Build Setup.cmd"                      (double-click; it runs this file)
    python tools\\build_setup.py [--quick]   (--quick leaves out the test installation)

1. Python with copclib, laspy, PDAL and GDAL: the packages the app itself would download, at the same fixed versions
   and checked against the same SHA-256. They stay in %LOCALAPPDATA%\\COPCConverterBuild for the next build.
2. The folder to install: COPC Converter.exe, app, python, licenses.
3. A test of that folder, then the setup file (Inno Setup), then a test installation that is removed again.

Needs Windows 10 or later, any Python from 3.8 and Inno Setup 6 or 7. Nothing is installed into that Python.
"""
import fnmatch
import glob
import importlib.machinery
import importlib.util
import json
import os
import re
import shutil
import subprocess
import sys
import threading
import time

TOOLS = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(TOOLS)
APP = "COPC_Converter (copclib).pyw"
NAME = "COPC Converter"
WINDOWS = os.name == "nt"

# Left out of the bundle: what is only for compiling against the libraries, debug symbols, manuals and pip
SKIP_DIRS = ("Library/include", "Library/cmake", "Library/share/doc", "Library/share/man", "Library/share/info", "Library/share/bash-completion",
             "Library/lib/cmake", "Library/lib/pkgconfig", "Library/lib/nmake", "Library/lib/icu", "include", "libs", "Scripts",
             "etc/conda/test-files", "Lib/ensurepip", "Lib/idlelib", "Lib/site-packages/pip", "Lib/site-packages/pip-*", "Lib/site-packages/numpy/tests",
             "Lib/site-packages/numpy/*/tests", "conda-meta")
SKIP_FILES = ("*.pdb", "*.lib", "*.h", "*.hpp", "*.a")
KEEP_EXE = ("ogrinfo.exe", "ogr2ogr.exe", "gdaltransform.exe")     # of the programs in Library\\bin


class BuildError(Exception):
    pass


def say(text=""):
    print(text, flush=True)


def step(text):
    say("\n== " + text)


def load_app():
    loader = importlib.machinery.SourceFileLoader("copc_app", os.path.join(REPO, APP))
    app = importlib.util.module_from_spec(importlib.util.spec_from_loader("copc_app", loader))
    sys.modules["copc_app"] = app
    loader.exec_module(app)
    return app


def find_iscc():
    found = [shutil.which("iscc")]
    for base in (os.environ.get("ProgramFiles"), os.environ.get("ProgramFiles(x86)"),
                 os.path.join(os.environ.get("LOCALAPPDATA", ""), "Programs")):
        found += [os.path.join(base or "", "Inno Setup " + v, "ISCC.exe") for v in "76"]
    exe = next((f for f in found if f and os.path.isfile(f)), None)
    if not exe:
        raise BuildError("Inno Setup was not found. Install it from https://jrsoftware.org/isdl.php (free), then run this again.")
    return exe


def find_csc():
    exe = os.path.join(os.environ.get("WINDIR", ""), "Microsoft.NET", "Framework64", "v4.0.30319", "csc.exe")
    if not os.path.isfile(exe):
        raise BuildError("The C# compiler of Windows is missing: " + exe)
    return exe


def get_python(app, base):
    """The app's own download, into the build folder. Returns (python folder, licences folder)."""
    os.environ["COPC_ENGINE_DIR"] = base
    licences = os.path.join(base, "licenses-" + app.ENGINE_ID)
    root = app.own_root()
    if root and os.path.isfile(os.path.join(licences, "components.txt")):
        say("Using the one from the last build: " + root)
        return root, licences
    setup = app.Setup([], False)
    setup.keep = True
    done = threading.Event()

    def show():
        last = ""
        while not done.wait(1):
            s = setup.state()
            text = {"download": "Downloading {:.0f} of {:.0f} MB".format(s["got"] / 1e6, s["total"] / 1e6),
                    "install": "Unpacking {:.0f}%".format(100 * min(1, s.get("done", 0) / max(1, s.get("steps", 1)))),
                    "check": "Checking that it runs"}.get(s["phase"], "")
            if text and text != last:
                print("\r" + text.ljust(50), end="", flush=True)
                last = text

    setup.phase = "download"
    threading.Thread(target=show, daemon=True).start()
    try:
        root = setup._download()["root"]
    except Exception as exc:
        raise BuildError("{}\n{}".format(exc, setup.detail).strip()) from None
    finally:
        done.set()
        say()
    save_licences(app, base, root, licences)
    for name in ("pkgs", "tools"):
        shutil.rmtree(os.path.join(base, name), ignore_errors=True)
    return root, licences


def save_licences(app, base, root, folder):
    """The licence texts of every package, and a list of what they are."""
    shutil.rmtree(folder, ignore_errors=True)
    os.makedirs(folder)
    rows = []
    for pkg in sorted(glob.glob(os.path.join(glob.escape(base), "pkgs", "*", "info", "index.json"))):
        info = os.path.dirname(pkg)
        with open(pkg, "r", encoding="utf-8") as fh:
            index = json.load(fh)
        about = {}
        if os.path.isfile(os.path.join(info, "about.json")):
            with open(os.path.join(info, "about.json"), "r", encoding="utf-8") as fh:
                about = json.load(fh)
        home = about.get("home") or ""
        rows.append((index["name"], index["version"], index.get("license") or about.get("license") or "see its folder",
                     home[0] if isinstance(home, list) and home else home or ""))
        if os.path.isdir(os.path.join(info, "licenses")):
            shutil.copytree(os.path.join(info, "licenses"), os.path.join(folder, index["name"]))
    if len(rows) != len(app.package_rows(app.ENGINE_PACKAGES)):
        raise BuildError("The licence texts of the packages could not be collected ({} found).".format(len(rows)))
    wheel = os.path.basename(app.package_rows(app.ENGINE_WHEEL)[0][0])
    rows.append(("copclib", wheel.split("-")[1], "BSD-3-Clause", "https://github.com/RockRobotic/copc-lib"))
    for f in glob.glob(os.path.join(glob.escape(root), "*ib", "**", "copclib-*.dist-info", "licenses", "*"), recursive=True):
        os.makedirs(os.path.join(folder, "copclib"), exist_ok=True)
        shutil.copy(f, os.path.join(folder, "copclib"))
    with open(os.path.join(folder, "components.txt"), "w", encoding="utf-8", newline="\r\n") as fh:
        fh.write("Components in the python folder, unmodified. copclib is from PyPI; the others are packages of conda-forge.\n"
                 "https://anaconda.org/conda-forge/<name> leads to the recipe of each one, with the address of its source code.\n\n")
        for r in sorted(rows, key=lambda r: r[0].lower()):
            fh.write("{:<20} {:<14} {:<45} {}\n".format(*r))
        fh.write("\nIn the app itself: the typefaces Outfit and Geist Mono, SIL Open Font License 1.1 (see OFL.txt).\n"
                 "\nRedistributing a compiled offline installer requires complying with the licences of every component above\n"
                 "(including GPL/LGPL corresponding-source obligations and Microsoft Visual C++ runtime terms).\n")
    ofl = os.path.join(REPO, "OFL.txt")
    if os.path.isfile(ofl):
        shutil.copy2(ofl, os.path.join(folder, "OFL.txt"))


def copy_python(src, dst):
    """Copy what is needed to run. Returns the size in bytes."""
    total = 0
    for folder, dirs, files in os.walk(src):
        rel = os.path.relpath(folder, src).replace(os.sep, "/")
        rel = "" if rel == "." else rel + "/"
        dirs[:] = [d for d in dirs if not any(fnmatch.fnmatch((rel + d).lower(), p.lower()) for p in SKIP_DIRS)]
        out = os.path.join(dst, *rel.split("/"))
        os.makedirs(out, exist_ok=True)
        for f in files:
            if any(fnmatch.fnmatch(f.lower(), p) for p in SKIP_FILES) or (rel == "" and f == "copc-engine.txt"):
                continue
            if rel.lower() == "library/bin/" and f.lower().endswith((".exe", ".bat")) and f.lower() not in KEEP_EXE:
                continue
            shutil.copy2(os.path.join(folder, f), os.path.join(out, f), follow_symlinks=WINDOWS)
            total += os.path.getsize(os.path.join(out, f)) if os.path.exists(os.path.join(out, f)) else 0
    return total


def make_folder(app, python, licences, stage):
    shutil.rmtree(stage, ignore_errors=True)
    if os.path.exists(stage):
        raise BuildError("Could not empty {}. Close COPC Converter and run this again.".format(stage))
    os.makedirs(os.path.join(stage, "app"))
    size = copy_python(python, os.path.join(stage, "python"))
    shutil.copy2(os.path.join(REPO, APP), os.path.join(stage, "app", APP))
    shutil.copy2(os.path.join(REPO, NAME + ".ico"), os.path.join(stage, "app", NAME + ".ico"))
    shutil.copytree(licences, os.path.join(stage, "licenses"))
    for doc in ("LICENSE", "THIRD_PARTY_NOTICES.md"):
        doc_path = os.path.join(REPO, doc)
        if os.path.isfile(doc_path):
            shutil.copy2(doc_path, os.path.join(stage, doc))
    version = next((p[0].split("/python-")[1].split("-")[0] for p in app.package_rows(app.ENGINE_PACKAGES) if "/python-3" in p[0]), "3.13")
    with open(os.path.join(TOOLS, "README.txt"), "r", encoding="utf-8") as fh:
        text = fh.read().replace("__VERSION__", app.VERSION).replace("__PYTHON__", version)
    with open(os.path.join(stage, "README.txt"), "w", encoding="utf-8", newline="\r\n") as fh:
        fh.write(text)
    say("{:.0f} MB".format(size / 1e6))


def compile_exe(version, stage, work):
    with open(os.path.join(TOOLS, "launcher.cs"), "r", encoding="utf-8") as fh:
        code = fh.read().replace('"0.0.0.0"', '"{}"'.format(".".join((version + ".0.0.0").split(".")[:4])))
    src = os.path.join(work, "launcher.cs")
    with open(src, "w", encoding="utf-8-sig") as fh:
        fh.write(code)
    run([find_csc(), "/nologo", "/target:winexe", "/optimize+", "/platform:anycpu", "/win32icon:" + os.path.join(REPO, NAME + ".ico"),
         "/r:System.Windows.Forms.dll", "/out:" + os.path.join(stage, NAME + ".exe"), src], "Compiling the launcher")


def run(cmd, what, **kw):
    code = subprocess.run(cmd, **kw).returncode
    if code:
        raise BuildError("{} failed (code {}).".format(what, code))


def smoke(copy, version, what):
    """Test a copy as on a PC with nothing else: only Windows on PATH, no Python, GDAL or PROJ settings."""
    drop = ("PYTHON", "CONDA", "MAMBA", "GDAL", "PROJ", "TCL_", "TK_", "COPC_")
    env = {k: v for k, v in os.environ.items() if not k.upper().startswith(drop)}
    env.update(PYTHONNOUSERSITE="1", PYTHONIOENCODING="utf-8", PYTHONDONTWRITEBYTECODE="1", COPC_ENGINE="bundle")
    if WINDOWS:
        win = os.environ.get("WINDIR", r"C:\Windows")
        env["PATH"] = os.pathsep.join([os.path.join(win, "System32"), win])
        python = os.path.join(copy, "python", "python.exe")
    else:
        env["PATH"], python = "/usr/bin:/bin", os.path.join(copy, "python", "bin", "python")
    run([python, os.path.join(TOOLS, "smoke_test.py"), copy, version], what, env=env, cwd=os.path.dirname(copy))


def is_installed(app_id):
    import winreg
    for hive in (winreg.HKEY_CURRENT_USER, winreg.HKEY_LOCAL_MACHINE):
        try:
            winreg.CloseKey(winreg.OpenKey(hive, r"Software\Microsoft\Windows\CurrentVersion\Uninstall\{%s}_is1" % app_id))
            return True
        except OSError:
            pass
    return False


def try_install(setup_exe, version, work):
    folder = os.path.join(work, "installed copy")
    menu = os.path.join(os.environ["APPDATA"], "Microsoft", "Windows", "Start Menu", "Programs", NAME + ".lnk")
    shutil.rmtree(folder, ignore_errors=True)
    quiet = "/VERYSILENT /SUPPRESSMSGBOXES /NORESTART"
    run('"{}" {} /CURRENTUSER /TASKS="" /DIR="{}"'.format(setup_exe, quiet, folder), "The installation")
    remove = os.path.join(folder, "unins000.exe")
    try:
        for f in (NAME + ".exe", os.path.join("python", "pythonw.exe"), os.path.join("app", APP), "unins000.exe"):
            if not os.path.isfile(os.path.join(folder, f)):
                raise BuildError("The installed copy has no " + f)
        if not os.path.isfile(menu):
            raise BuildError("There is no Start menu entry: " + menu)
        say("PASS  installed, with a Start menu entry")
        smoke(folder, version, "The test of the installed copy")
    finally:
        if os.path.isfile(remove):
            run('"{}" {}'.format(remove, quiet), "Removing it")
            for _ in range(90):          # the uninstaller goes on in a copy of itself
                if not os.path.exists(remove):
                    break
                time.sleep(1)
    left = [os.path.join(d, f) for d, _, files in os.walk(folder) for f in files]
    if left or os.path.exists(menu):
        raise BuildError("Uninstalling left files behind, such as " + (left[0] if left else menu))
    say("PASS  uninstalled again, nothing left")


def main():
    quick = "--quick" in sys.argv
    if not WINDOWS or sys.maxsize < 2 ** 32:
        raise BuildError("The setup file can only be built on 64-bit Windows, with a 64-bit Python.")
    iscc, _ = find_iscc(), find_csc()
    app = load_app()
    say("COPC Converter {}".format(app.VERSION))
    work = os.path.join(os.environ["LOCALAPPDATA"], "COPCConverterBuild")
    out = os.path.join(REPO, "dist")
    os.makedirs(out, exist_ok=True)
    os.makedirs(work, exist_ok=True)
    free = shutil.disk_usage(work).free
    if free < 3e9:
        raise BuildError("The build needs 3 GB free on {} for a while; {:.1f} GB is free.".format(os.path.splitdrive(work)[0], free / 1e9))

    step("1 of 5  Python with copclib, laspy, PDAL and GDAL")
    python, licences = get_python(app, work)
    step("2 of 5  The folder to install")
    stage = os.path.join(work, "stage")
    make_folder(app, python, licences, stage)
    compile_exe(app.VERSION, stage, work)
    step("3 of 5  Testing it")
    smoke(stage, app.VERSION, "The test")
    step("4 of 5  Writing the setup file (this compresses everything; it takes a few minutes)")
    setup_exe = os.path.join(out, "{} {} Setup.exe".format(NAME, app.VERSION))
    if os.path.exists(setup_exe):
        os.remove(setup_exe)
    # built in the work folder, then moved, so that a failed test leaves no setup file to share by mistake
    run([iscc, "/Q", "/DAppVersion=" + app.VERSION, "/DSourceDir=" + stage, "/O" + work, os.path.join(TOOLS, "setup.iss")], "Inno Setup")
    built = os.path.join(work, os.path.basename(setup_exe))
    step("5 of 5  Installing it, testing the installed copy, removing it again")
    with open(os.path.join(TOOLS, "setup.iss"), "r", encoding="utf-8") as fh:
        app_id = re.search(r"AppId=\{\{([0-9A-F-]+)\}", fh.read()).group(1)
    if quick:
        say("Left out (--quick).")
    elif is_installed(app_id):
        say("Left out: COPC Converter is installed on this PC, and the test would remove it.")
    else:
        try_install(built, app.VERSION, work)
    shutil.move(built, setup_exe)
    shutil.rmtree(stage, ignore_errors=True)
    say("\nDone: {}\n{:.0f} MB. This one file is all you need to share.".format(setup_exe, os.path.getsize(setup_exe) / 1e6))
    if "--no-open" not in sys.argv:
        subprocess.Popen('explorer /select,"{}"'.format(setup_exe))


if __name__ == "__main__":
    try:
        main()
    except BuildError as exc:
        say("\nThe setup file was not made.\n" + str(exc))
        sys.exit(1)
