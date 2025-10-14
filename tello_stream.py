import threading, time
from typing import Optional, Dict
from threading import RLock

try:
    from djitellopy import Tello
    DJITELLOPY_AVAILABLE = True
except Exception:
    DJITELLOPY_AVAILABLE = False

# Shared state for WebSocket broadcasting
_latest_state = {"roll": 0.0, "pitch": 0.0, "yaw": 0.0, "altitude": 0.0, "connected": False}
_lock = RLock()

def set_latest_state(d: dict):
    with _lock:
        _latest_state.update(d)

def get_latest_state():
    with _lock:
        return dict(_latest_state)

class TelloStreamer:
    def __init__(self):
        self.tello: Optional[Tello] = None
        self._thread = None
        self._stop = threading.Event()
        self.state: Dict[str, float] = {"roll": 0.0, "pitch": 0.0, "yaw": 0.0, "alt": 0.0, "connected": 0}

    def connect(self):
        if not DJITELLOPY_AVAILABLE:
            raise RuntimeError("djitellopy not installed. pip install djitellopy")
        self.tello = Tello()
        self.tello.connect()
        self.tello.streamoff()
        self.state["connected"] = 1
        self._stop.clear()
        self._thread = threading.Thread(target=self._poll_loop, daemon=True)
        self._thread.start()

    def disconnect(self):
        self._stop.set()
        if self.tello:
            try:
                self.tello.end()
            except Exception:
                pass
        self.state["connected"] = 0

    def _poll_loop(self):
        assert self.tello is not None
        while not self._stop.is_set():
            try:
                roll = float(self.tello.get_roll())   # deg
                pitch = float(self.tello.get_pitch())  # deg
                yaw = float(self.tello.get_yaw())    # deg
                altitude = float(self.tello.get_height()) / 100.0  # cm -> m
                
                # Update both local state and shared state
                self.state["roll"] = roll
                self.state["pitch"] = pitch
                self.state["yaw"] = yaw
                self.state["alt"] = altitude
                
                # Update shared state for WebSocket broadcasting
                set_latest_state({
                    "roll": roll,
                    "pitch": pitch,
                    "yaw": yaw,
                    "altitude": altitude,
                    "connected": True
                })
            except Exception:
                pass
            time.sleep(0.05)  # ~20 Hz
