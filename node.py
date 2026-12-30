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
seen = {}
pending = []
store = {}
write_counts = {}

def send_message(peer, message, path="/receive"):
    url = f"http://{peer}{path}"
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

def can_deliver(message):
    for node, count in message["seen"].items():
        if seen.get(node, 0) < count:
            return False
    return True

def process_pending():
    global clock

    while True:
        for message in pending:
            if can_deliver(message):
                clock = max(clock, message["lamport"]) + 1

                for node, value in message["vc"].items():
                    vc[node] = max(vc.get(node, 0), value)

                vc[NODE_ID] += 1

                messages.append(message)
                sender = message["from"]
                seen[sender] = seen.get(sender, 0) + 1
                pending.remove(message)
                break
        else:
            break

def older(v1, v2):
    less=False
    for node in set(v1) | set(v2):
        a=v1.get(node, 0)
        b= v2.get(node, 0)

        if a>b:
            return False
        if a<b:
            less=True
    return less

def save(key, version):
    versions = store.get(key, [])
    for v in versions:
        if older(version["vc"], v["vc"]) or version["vc"] == v["vc"]:
            return

    new=[]
    for v in versions:
        if not older(v["vc"], version["vc"]):
            new.append(v)
    new.append(version)
    store[key] = new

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

        if self.path.startswith("/kv/"):
            key = self.path[4:]
            with lock:
                return self.reply(200, {"versions": store.get(key, [])})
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
                    "vc": vc.copy(),
                    "seen": seen.copy()
                }

                messages.append(message)
                received_ids.add(message["id"])
                seen[NODE_ID]= seen.get(NODE_ID,0)+1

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
                    received_ids.add(body["id"])
                    pending.append(body)
                    process_pending()
            return self.reply(200, {"status": "ok"})
        
        if self.path == "/replicate":
            with lock:
                save(body["key"], body["version"])
            return self.reply(200, {"status": "ok"})
        
        self.reply(404, {"error": "not implemented"})

    def do_PUT(self):
        if self.path.startswith("/kv/"):
            key = self.path[4:]
            body = self.body()

            with lock:
                context = body["context"].copy()
                count = max(write_counts.get(key, 0), context.get(NODE_ID, 0)) + 1
                write_counts[key] = count
                context[NODE_ID] = count

                version = {
                    "value": body["value"],
                    "vc": context
                }
                save(key, version)

            data = {"key": key, "version": version}
            for peer in PEERS:
                threading.Thread(
                    target=send_message,
                    args=(peer, data, "/replicate"),
                    daemon=True
                ).start()

            return self.reply(200, {"status": "ok"})
        self.reply(404, {"error": "not implemented"})       # TODO: /kv/<key> (Part 4)

    def log_message(self, *args):
        pass


ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
