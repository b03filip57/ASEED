@echo off
setlocal ENABLEDELAYEDEXPANSION
if not exist .venv (
  python -m venv .venv
)
call .venv\Scripts\activate.bat
pip install -r requirements.txt
if "%WS_URL%"=="" set WS_URL=ws://localhost:8000/ws
python client_gui.py
