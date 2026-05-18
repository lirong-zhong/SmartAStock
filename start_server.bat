@echo off
setlocal
title SmartAStock Server
cd /d "%~dp0"

set "PYTHON_EXE=C:\Program Files\Python\Python310\python.exe"
if not exist "%PYTHON_EXE%" (
    set "PYTHON_EXE=python"
    where python >nul 2>nul
    if errorlevel 1 (
        echo Python was not found.
        echo Please install Python 3.10+ and make sure python is available in PATH.
        pause
        exit /b 1
    )
)

echo Current directory: %CD%
echo Using Python command: %PYTHON_EXE%
echo.

if not exist ".deps" mkdir ".deps"
set "PYTHONPATH=%CD%\.deps;%PYTHONPATH%"

echo Checking API dependencies...
"%PYTHON_EXE%" -c "import sys; sys.path.insert(0, r'%CD%\.deps'); import flask, flask_cors, pandas, numpy, openpyxl" >nul 2>nul
if errorlevel 1 (
    echo Missing dependencies detected. Installing...
    "%PYTHON_EXE%" -m pip install --target "%CD%\.deps" -r requirements_api.txt > install.log 2>&1
    if errorlevel 1 (
        echo.
        echo Failed to install dependencies.
        echo.
        echo ===== pip output =====
        type install.log
        echo ===== end pip output =====
        pause
        exit /b 1
    )
) else (
    echo Dependencies already available. Skipping install.
)

echo.
echo Starting server...
echo Open this URL in your browser: http://localhost:8888
echo Close this window to stop the server.
echo.

"%PYTHON_EXE%" api_server.py --host 0.0.0.0 --port 8888
set "EXIT_CODE=%ERRORLEVEL%"

echo.
if not "%EXIT_CODE%"=="0" (
    echo Server exited with error code %EXIT_CODE%.
) else (
    echo Server stopped.
)
pause
exit /b %EXIT_CODE%
