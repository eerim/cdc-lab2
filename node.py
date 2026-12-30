"""One node. Start from this file or replace it: any language is fine, only the HTTP API counts."""
import json
import os
import threading
import time
import uuid
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

NODE_ID = os.environ["NODE_ID"]                 # e.g. "node-a"
PEERS = os.environ["PEERS"].split(",")          # e.g. ["node-b:8000", "node-c:8000"]
clock=0
messages=[]
received_ids=set()
lock=threading.Lock()
vc = {NODE_ID: 0}

def send_message(peer, message):
    url = f"http://{peer}/receive"
    data = json.dumps(message).encode()

    while True:
        try:
            req = urllib.request.Request(
                url, data=data,
                headers={"Content-Type": "application/json"}
            )
            with urllib.request.urlopen(req, timeout=1):
                return
        except OSError:
            time.sleep(0.5)


class Handler(BaseHTTPRequestHandler):
    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def body(self):
        return json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or "{}")

    def do_GET(self):
        if self.path == "/health":
            return self.reply(200, {"node": NODE_ID})
        if self.path == "/log":
            with lock:
                return self.reply(200, {"messages": messages})
        self.reply(404, {"error": "not implemented"})       # TODO: /log (Part 1), /kv/<key> (Part 4)


    def do_POST(self):
        global clock
        body=self.body()

        if self.path== "/say":
            with lock:
                clock+=1
                vc[NODE_ID] += 1
                message={
                    "id": str(uuid.uuid4()),
                    "text": body["text"],
                    "from": NODE_ID,
                    "lamport": clock,
                    "vc": vc.copy()
                }

                messages.append(message)
                received_ids.add(message["id"])

            for peer in PEERS:
                threading.Thread(
                    target=send_message,
                    args=(peer, message),
                    daemon=True
                ).start()
            return self.reply(200, {"status": "ok"})

        if self.path == "/receive":
            with lock:
                if body["id"] not in received_ids:
                    clock = max(clock, body["lamport"]) + 1

                    for node, value in body["vc"].items():
                        vc[node] = max(vc.get(node, 0), value)
                    vc[NODE_ID] += 1

                    messages.append(body)
                    received_ids.add(body["id"])
            return self.reply(200, {"status": "ok"})
        
        self.reply(404, {"error": "not implemented"})       # TODO: /say (Part 1)

    def do_PUT(self):
        self.reply(404, {"error": "not implemented"})       # TODO: /kv/<key> (Part 4)

    def log_message(self, *args):
        pass


ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
