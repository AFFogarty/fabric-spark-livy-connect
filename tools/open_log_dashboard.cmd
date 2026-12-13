@echo off
setlocal
if exist "%~dp0..\.venv\Scripts\python.exe" (
    "%~dp0..\.venv\Scripts\python.exe" "%~dp0..\tools\log_dashboard.py" %*
) else (
    python "%~dp0..\tools\log_dashboard.py" %*
)
if errorlevel 1 pause
