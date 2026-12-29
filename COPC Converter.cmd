@echo off
rem Starts COPC Converter with any Python on this PC. The converter then looks for one that has all it needs,
rem or offers to download it. When there is no Python at all, this file first gets the small one from
rem python.org (11 MB), only for starting the converter.
rem Point clouds, folders or an AOI dropped onto this file go into the queue.
setlocal EnableExtensions DisableDelayedExpansion
set "APP=%~dp0COPC_Converter (copclib).pyw"
set "BASE=%LOCALAPPDATA%\COPCConverter"
set "PY="

rem 1. The Python that COPC Converter downloaded before.
for /d %%D in ("%BASE%\envs\engine-*") do if exist "%%~D\copc-engine.txt" if exist "%%~D\pythonw.exe" set "PY=%%~D\pythonw.exe"
if defined PY set "PYTHONNOUSERSITE=1"
if defined PY goto run

rem 2. The Windows launcher, when it has a Python 3 to start.
where pyw >nul 2>nul || goto path
py -3 -c "import ctypes" >nul 2>nul || goto path
start "" pyw -3 "%APP%" %*
exit /b 0

rem 3. Python on PATH (not the Microsoft Store's placeholder), conda, python.org, QGIS.
:path
for /f "delims=" %%P in ('where pythonw 2^>nul ^| findstr /v /i "WindowsApps"') do if not defined PY set "PY=%%P"
if defined PY goto run
for %%D in ("%USERPROFILE%" "%LOCALAPPDATA%" "%ProgramData%" "C:") do (
  for %%N in (miniforge3 mambaforge miniconda3 anaconda3) do if exist "%%~D\%%N\pythonw.exe" set "PY=%%~D\%%N\pythonw.exe"
)
if defined PY goto run
for /d %%D in ("%LOCALAPPDATA%\Programs\Python\Python3*" "%ProgramFiles%\Python3*" "C:\Python3*") do if exist "%%~D\pythonw.exe" set "PY=%%~D\pythonw.exe"
if defined PY goto run
for /d %%R in ("%ProgramFiles%\QGIS*" "%ProgramFiles%\OSGeo4W*" "C:\QGIS*" "C:\OSGeo4W*" "D:\QGIS*" "D:\OSGeo4W*") do (
  for /d %%D in ("%%~R\apps\Python3*") do if exist "%%~D\pythonw.exe" set "PY=%%~D\pythonw.exe"
)
if defined PY goto run
if exist "%BASE%\start\pythonw.exe" set "PY=%BASE%\start\pythonw.exe"
if defined PY goto run

rem 4. None: get the embeddable package of python.org and check it against the SHA-256 published there.
set "URL=https://www.python.org/ftp/python/3.13.17/python-3.13.17-embed-amd64.zip"
set "SHA=9e35319bffedab8b36ad44d8f377cb4f1733bcec257a0b6d04d94f01486ddb38"
set "ZIP=%BASE%\start.zip"
echo.
echo   COPC Converter needs Python, and this PC has none.
echo   It can start with a small one from python.org: 11 MB, in its own folder, no admin rights needed.
echo.
choice /c YN /n /m "  Download it now? [Y/N] "
if errorlevel 2 exit /b 1
echo.
if not exist "%BASE%\start" md "%BASE%\start"
curl.exe -fL --retry 3 --progress-bar -o "%ZIP%" "%URL%"
if errorlevel 1 goto offline
certutil -hashfile "%ZIP%" SHA256 | findstr /i "%SHA%" >nul
if errorlevel 1 goto damaged
tar.exe -xf "%ZIP%" -C "%BASE%\start"
if errorlevel 1 goto damaged
del "%ZIP%"
set "PY=%BASE%\start\pythonw.exe"

:run
start "" "%PY%" "%APP%" %*
exit /b 0

:offline
echo.
echo   The download from python.org didn't work. Check the internet connection, or install Python yourself
echo   from https://www.python.org/downloads/ and run this file again.
echo.
pause
exit /b 1

:damaged
del "%ZIP%" 2>nul
echo.
echo   The download arrived damaged and was deleted. Run this file again.
echo.
pause
exit /b 1
