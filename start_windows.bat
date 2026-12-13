@echo off
title OmniDL Downloader
cd /d "%~dp0"
where python >nul 2>nul || (echo Python install karo: https://www.python.org/downloads/  ^(Add to PATH tick karna^) & pause & exit)
where ffmpeg >nul 2>nul || (echo ffmpeg install ho raha hai... & winget install -e --id Gyan.FFmpeg --accept-source-agreements --accept-package-agreements)
python -m pip install -q -r requirements.txt
start "" http://localhost:8000
python app.py
pause
