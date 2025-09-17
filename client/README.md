Client GUI for Chat

Requirements
- Windows/macOS/Linux with Python 3.9+ (Tkinter included on Windows; on Linux install `python3-tk` if missing).
- Network access to the server’s WebSocket gateway (`ws://<SERVER_PUBLIC_IP>:8000/ws`).

Setup
1) Create and activate a virtual environment, then install deps:

Windows PowerShell:
```
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

macOS/Linux:
```
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

2) Configure the server address (one of):
- Set env var `WS_URL=ws://<SERVER_PUBLIC_IP>:8000/ws`
- Or copy `config.example.json` to `config.json` and edit `WS_URL`.

3) Run:
```
python client_gui.py
```

Files
- `client_gui.py` — Tkinter chat UI, connects to the gateway.
- `requirements.txt` — Python deps for the client (websockets).
- `config.example.json` — Sample config; copy to `config.json`.
- `run.bat` / `run.ps1` / `run.sh` — Convenience launchers.
