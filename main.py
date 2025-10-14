from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
import pandas as pd, os
import asyncio
import json

from tello_stream import TelloStreamer, get_latest_state  # new
streamer = TelloStreamer()              # new

# WebSocket connection manager
class WSManager:
    def __init__(self):
        self.active: set[WebSocket] = set()

    async def connect(self, ws: WebSocket):
        await ws.accept()
        self.active.add(ws)

    def disconnect(self, ws: WebSocket):
        self.active.discard(ws)

    async def broadcast(self, payload: dict):
        dead = []
        text = json.dumps(payload)
        for ws in list(self.active):
            try:
                await ws.send_text(text)
            except Exception:
                dead.append(ws)
        for ws in dead:
            self.disconnect(ws)

ws_manager = WSManager()

app = FastAPI()

# DEV CORS (wide-open). For prod, restrict origins.
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

CSV_PATH = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "data", "regular_1_5_19.pcap.csv"))

# Load once; pick useful columns if present
_df = pd.read_csv(CSV_PATH)
COLUMNS = ["ts", "Rate", "Srate", "Drate", "Payload_Length", "Entropy", "Protocol Type", "UDP", "TCP"]
_available = [c for c in COLUMNS if c in _df.columns]
_df_live = _df[_available].reset_index(drop=True)

@app.get("/")
def home():
    return {"message": "TelloTwin backend running ✅"}

@app.get("/data")
def get_data(n: int = 10):
    return _df_live.head(n).to_dict(orient="records")

@app.get("/telemetry")
def telemetry(i: int = 0):
    if _df_live.empty:
        return {"error": "no data"}
    idx = int(i) % len(_df_live)
    row = _df_live.iloc[idx].to_dict()
    row["index"] = idx
    return row

@app.post("/tello/connect")
def tello_connect():
  try:
    streamer.connect()
    return {"ok": True}
  except Exception as e:
    return {"ok": False, "error": str(e)}

@app.post("/tello/disconnect")
def tello_disconnect():
  try:
    streamer.disconnect()
    return {"ok": True}
  except Exception as e:
    return {"ok": False, "error": str(e)}

@app.get("/tello/state")
def tello_state():
  return streamer.state

@app.websocket("/ws/tello")
async def tello_ws(ws: WebSocket):
    await ws_manager.connect(ws)
    try:
        # 20 Hz push, aligned to your streamer's update rate
        while True:
            payload = get_latest_state()
            await ws_manager.broadcast(payload)
            await asyncio.sleep(0.05)
    except WebSocketDisconnect:
        ws_manager.disconnect(ws)
    except Exception:
        ws_manager.disconnect(ws)
