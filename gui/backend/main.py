import json
import asyncio
import threading
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.staticfiles import StaticFiles
from kafka import KafkaConsumer
import os

app = FastAPI()

# Enable CORS for frontend access
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

# Configuration
KAFKA_BROKER = os.getenv('KAFKA_BROKER', 'localhost:9092')
TOPIC_NAME = 'transactions'

# In-memory storage for stats
stats = {
    "total_transactions": 0,
    "total_fraud": 0,
    "recent_transactions": []
}

# WebSocket connections
active_connections = []

async def broadcast(message: dict):
    for connection in active_connections:
        try:
            await connection.send_json(message)
        except Exception:
            if connection in active_connections:
                active_connections.remove(connection)

import time

def kafka_consumer_thread():
    global stats
    consumer = None
    while consumer is None:
        try:
            print(f"Connecting to Kafka at {KAFKA_BROKER}...")
            consumer = KafkaConsumer(
                 TOPIC_NAME,
                 bootstrap_servers=KAFKA_BROKER,
                 auto_offset_reset='latest',
                 value_deserializer=lambda v: json.loads(v.decode('utf-8'))
             )
            print(f"Successfully connected to Kafka!")
        except Exception as e:
            print(f"Kafka connection failed: {e}. Retrying in 5 seconds...")
            time.sleep(5)
    
    try:
        print(f"Backend Kafka Consumer started on topic '{TOPIC_NAME}'...")
        for message in consumer:
            transaction = message.value
            stats["total_transactions"] += 1
            
            is_fraud = transaction.get('amount', 0) > 1000
            if is_fraud:
                stats["total_fraud"] += 1
            
            transaction['is_fraud'] = is_fraud
            
            # Keep only last 50 transactions
            stats["recent_transactions"].append(transaction)
            if len(stats["recent_transactions"]) > 50:
                stats["recent_transactions"].pop(0)
                
            # Broadcast to all connected clients
            asyncio.run_coroutine_threadsafe(broadcast(transaction), loop)
    except Exception as e:
        print(f"Error in Kafka consumer thread: {e}")

@app.on_event("startup")
async def startup_event():
    global loop
    loop = asyncio.get_event_loop()
    thread = threading.Thread(target=kafka_consumer_thread, daemon=True)
    thread.start()

@app.get("/stats")
async def get_stats():
    return stats

@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await websocket.accept()
    active_connections.append(websocket)
    try:
        # Send current stats and recent transactions on connect
        await websocket.send_json({"type": "init", "stats": stats})
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        if websocket in active_connections:
            active_connections.remove(websocket)

# Serve static files from the frontend directory
frontend_path = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "frontend"))
app.mount("/", StaticFiles(directory=frontend_path, html=True), name="frontend")

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
