"""Simulated devices: readings, outages with buffering, replay, duplicates, reordering, bad data."""
import json, random, time, uuid, urllib.request, urllib.error
from app import token
import os
URL = os.getenv("URL", "http://127.0.0.1:8000/events")
devices = {f"sensor-{i}": {"buf": [], "offline_until": 0} for i in range(1, 6)}

def post(device, batch):
    req = urllib.request.Request(URL, json.dumps(batch).encode(), {"Content-Type": "application/json",
        "X-Device-Id": device, "X-Device-Token": token(device)})
    return json.load(urllib.request.urlopen(req, timeout=5))

while True:
    for name, d in devices.items():
        now = time.time()
        kind = "fault" if random.random() < .01 else "reading"
        temp = round(random.uniform(82, 95) if random.random() < .03 else random.uniform(20, 60), 1)
        d["buf"].append({"event_id": str(uuid.uuid4()), "type": kind, "ts": now, "payload": {"temperature": temp}})
        if now < d["offline_until"]: continue
        if random.random() < .01:
            d["offline_until"] = now + random.randint(20, 60)
            print(name, "goes offline")
            continue
        batch = d["buf"][:200]
        send = random.sample(batch, len(batch))           # out of order
        if random.random() < .1: send = send + send[:1]   # duplicate
        if random.random() < .02: send = send + [{"oops": True}]
        try:
            print(name, post(name, send))
            del d["buf"][:len(batch)]                     # drop only after acknowledgement
        except (urllib.error.URLError, OSError) as e:
            print(name, "keeping", len(d["buf"]), "buffered:", e)
    time.sleep(1)
