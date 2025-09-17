import asyncio
import json
import os
import contextlib
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from typing import Dict, Set
from aiokafka import AIOKafkaProducer, AIOKafkaConsumer

# Config
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
INPUT_TOPIC = os.getenv("INPUT_TOPIC", "chat-messages")
OUTPUT_TOPIC = os.getenv("OUTPUT_TOPIC", "chat-messages-clean")
GROUP_ID = os.getenv("GROUP_ID", "ws-gateway")

app = FastAPI(title="Chat WebSocket Gateway")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Track connected clients
clients: Set[WebSocket] = set()

producer: AIOKafkaProducer | None = None
consumer_task: asyncio.Task | None = None

@app.on_event("startup")
async def startup():
    global producer, consumer_task
    producer = AIOKafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP)
    await producer.start()

    async def consume_loop():
        consumer = AIOKafkaConsumer(
            OUTPUT_TOPIC,
            bootstrap_servers=KAFKA_BOOTSTRAP,
            group_id=GROUP_ID,
            auto_offset_reset="latest",
            enable_auto_commit=True,
        )
        await consumer.start()
        try:
            async for msg in consumer:
                try:
                    data = json.loads(msg.value.decode("utf-8"))
                except Exception:
                    data = {"value": msg.value.decode("utf-8", errors="ignore")}
                # fan-out to all connected websockets
                dead = []
                for ws in clients:
                    try:
                        await ws.send_json(data)
                    except Exception:
                        dead.append(ws)
                for ws in dead:
                    try:
                        clients.remove(ws)
                    except KeyError:
                        pass
        finally:
            await consumer.stop()

    consumer_task = asyncio.create_task(consume_loop())

@app.on_event("shutdown")
async def shutdown():
    global producer, consumer_task
    if consumer_task:
        consumer_task.cancel()
        with contextlib.suppress(Exception):
            await consumer_task
    if producer:
        await producer.stop()

@app.websocket("/ws")
async def websocket_endpoint(ws: WebSocket):
    await ws.accept()
    clients.add(ws)
    try:
        while True:
            msg = await ws.receive_text()
            payload = msg.encode("utf-8")
            # publish raw input to INPUT_TOPIC
            assert producer is not None
            await producer.send_and_wait(INPUT_TOPIC, payload)
    except WebSocketDisconnect:
        pass
    finally:
        with contextlib.suppress(KeyError):
            clients.remove(ws)
