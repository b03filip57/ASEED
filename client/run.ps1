param(
  [string]$Url = $env:WS_URL
)
if (-not (Test-Path .venv)) {
  python -m venv .venv
}
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
if (-not $Url) { $Url = "ws://localhost:8000/ws" }
$env:WS_URL = $Url
python client_gui.py
