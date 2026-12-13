#!/bin/bash
cd "$(dirname "$0")"
command -v ffmpeg >/dev/null || { command -v brew >/dev/null && brew install ffmpeg || sudo apt-get install -y ffmpeg; }
python3 -m pip install -q -r requirements.txt
( sleep 2; (open http://localhost:8000 || xdg-open http://localhost:8000) >/dev/null 2>&1 ) &
python3 app.py
