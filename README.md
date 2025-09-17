# Chat Profanity Filter (Dockerized)

This repo contains a Spark Structured Streaming app that reads chat messages from a Kafka topic, masks banned words, flags offensive messages, logs to console, and writes cleaned results to another Kafka topic. It now includes a WebSocket gateway and a simple desktop GUI client so two PCs on different public IPs can chat via the server.

## Components
- `chat-filter/profanity_stream.py`: Spark app. Reads from `INPUT_TOPIC`, writes JSON to `OUTPUT_TOPIC`. Configurable via env vars.
- `docker-compose.yml`: Local stack with Zookeeper, Kafka, the profanity filter, and a WebSocket gateway. Includes a test producer.
- `Dockerfile`: Multi-stage build: base (Spark app) and gateway (FastAPI + aiokafka).
- `.dockerignore`: Keeps the image small.
- `etc/systemd/system/kafka.service`: Legacy systemd unit for EC2; not used in Docker.
- `gateway/app.py`: FastAPI WebSocket server relaying messages between WebSocket clients and Kafka.
- `gateway/requirements.txt`: Gateway dependencies.
- `client_gui.py`: Simple Tkinter GUI client to connect to the WebSocket gateway.

## Run locally with Docker

1. Build images and start the stack (server machine):

```powershell
# From repo root on Windows PowerShell
docker compose up --build
```

2. Observe logs. The test producer sends a sample message to `chat-messages`.

2. Connect GUI clients from two different PCs:

	- Find the server’s public IP (where Docker is running) and ensure inbound TCP port 8000 is allowed in the firewall/cloud security group.
	- On each client PC (Windows or macOS/Linux with Python 3.9+):

```powershell
# On each client PC
python -m venv .venv; .\.venv\Scripts\Activate.ps1
pip install websockets
$env:WS_URL = "ws://<SERVER_PUBLIC_IP>:8000/ws"
python client_gui.py
```

3. Optional: produce test messages without GUI (server side):

```powershell
# Shell into producer and publish
docker compose exec producer sh -lc "echo 'you idiot' | kafkacat -b kafka:9092 -t chat-messages -P"
```

4. Optional: consume the cleaned output (server side):

```powershell
# Use kafkacat inside the producer container to read cleaned topic
docker compose exec producer sh -lc "kafkacat -b kafka:9092 -t chat-messages-clean -C -o beginning -q"
```

## Configuration
Environment variables (override in compose or `docker run`):
- `KAFKA_BOOTSTRAP_SERVERS` (default `kafka:9092`)
- `INPUT_TOPIC` (default `chat-messages`)
- `OUTPUT_TOPIC` (default `chat-messages-clean`)
- `CHECKPOINT_DIR` (default `/chkpt`)
- `BANNED_WORDS` (comma-separated)
- `SPARK_JARS_PACKAGES` (Kafka connector artifact)

Gateway envs:
- `KAFKA_BOOTSTRAP_SERVERS` (default `kafka:9092`)
- `INPUT_TOPIC` (default `chat-messages`)
- `OUTPUT_TOPIC` (default `chat-messages-clean`)
- `GROUP_ID` (default `ws-gateway`)

GUI client:
- Set `WS_URL` env to `ws://<SERVER_PUBLIC_IP>:8000/ws`

## Notes
- The original system assumed EC2 paths and a systemd-managed Kafka. The Docker version uses Confluent images and internal DNS `kafka`.
- Spark state is persistent in the `chkpt` volume.
- For production, consider externalizing Kafka and using a smaller Spark base image or a multi-stage build.
 - Open TCP 8000 on the server so remote clients can reach the WebSocket gateway.
