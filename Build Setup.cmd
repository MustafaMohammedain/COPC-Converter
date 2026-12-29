@echo off
rem Makes "dist\COPC Converter <version> Setup.exe", the one file to share. The work is in tools\build_setup.py.
setlocal EnableExtensions DisableDelayedExpansion
title COPC Converter - building the setup file
cd /d "%~dp0"
set "PY="
py -3 -c "import sys; sys.exit(sys.maxsize < 2**32)" >nul 2>nul && set "PY=py -3"
if defined PY goto build
for /f "delims=" %%P in ('where python 2^>nul ^| findstr /v /i "WindowsApps"') do if not defined PY set PY="%%P"
if defined PY goto build
if exist "%USERPROFILE%\miniforge3\python.exe" set PY="%USERPROFILE%\miniforge3\python.exe"
if defined PY goto build
echo   Building the setup file needs Python 3.8 or later. Get it from https://www.python.org/downloads/
echo.
pause
exit /b 1

:build
%PY% "tools\build_setup.py" %*
set "CODE=%ERRORLEVEL%"
echo.
pause
exit /b %CODE%
