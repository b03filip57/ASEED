#!/usr/bin/env bash
set -euo pipefail
if [ ! -d .venv ]; then
  python3 -m venv .venv
fi
source .venv/bin/activate
pip install -r requirements.txt
: "${WS_URL:=ws://localhost:8000/ws}"
python client_gui.py
