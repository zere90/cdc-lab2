"""Lab 2: one node with a chat (Parts 1-3), a replicated store (Part 4) and a bank account (Part 6).

How nodes talk to each other: every node has one queue and one sender thread per peer. The thread POSTs
the oldest messages to /internal and removes them only after the peer has answered. If there is no answer,
it sends the same messages again. Messages are numbered, so the receiver can ignore what it already has.
Result: each queue behaves like a FIFO channel that delivers every message exactly once.
"""
import json
import os
import threading
import time
import urllib.request
import uuid
from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from itertools import islice
from urllib.parse import unquote

NODE_ID = os.environ["NODE_ID"]                 # e.g. "node-a"
PEERS = os.environ["PEERS"].split(",")          # e.g. ["node-b:8000", "node-c:8000"]
PEER_IDS = [p.split(":")[0] for p in PEERS]     # e.g. ["node-b", "node-c"]
ALL = [NODE_ID, *PEER_IDS]

SEND_TIMEOUT = 1.0                              # a cut connection hangs, so give up after this time
RETRY_PAUSE = 0.2
BATCH = 100                                     # at most this many messages in one request

# One lock for all data below. It is never held during network calls, so clients never wait for a peer.
lock = threading.RLock()


# ------------------------------------------------------------------ sending to the other nodes

class Channel:
    """The outgoing FIFO channel to one peer."""

    def __init__(self, address):
        self.url = f"http://{address}/internal"
        self.queue = deque()                    # (number, message), not yet confirmed by the peer
        self.next_number = 1
        self.not_empty = threading.Condition(lock)
        threading.Thread(target=self.run, daemon=True).start()

    def send(self, message):
        """Only puts the message in the queue. The caller holds the lock."""
        self.queue.append((self.next_number, message))
        self.next_number += 1
        self.not_empty.notify()

    def run(self):
        while True:
            with lock:
                while not self.queue:
                    self.not_empty.wait()
                batch = list(islice(self.queue, BATCH))
            data = json.dumps({"from": NODE_ID, "messages": batch}).encode()
            try:
                request = urllib.request.Request(self.url, data, {"Content-Type": "application/json"})
                with urllib.request.urlopen(request, timeout=SEND_TIMEOUT) as response:
                    response.read()
            except Exception:                   # timeout, refused, broken: keep the queue and try again
                time.sleep(RETRY_PAUSE)
                continue
            with lock:
                for _ in batch:                 # confirmed: only now forget these messages
                    self.queue.popleft()


def broadcast(message):
    for channel in channels.values():
        channel.send(message)


last_number = {p: 0 for p in PEER_IDS}          # number of the last message handled from each peer


def receive(sender, messages):
    with lock:
        for number, message in messages:
            if number <= last_number[sender]:   # a retry of something we already have
                continue
            last_number[sender] = number
            HANDLERS[message["type"]](sender, message)


# ------------------------------------------------------------------ vector clock helpers

def before_or_equal(x, y):
    return all(count <= y.get(node, 0) for node, count in x.items())


def maximum(x, y):
    return {n: max(x.get(n, 0), y.get(n, 0)) for n in x.keys() | y.keys()}


# ------------------------------------------------------------------ Parts 1-3: chat

log = []                                        # messages in the order this node shows them
shown = {n: 0 for n in ALL}                     # how many messages from each node are in the log
waiting = []                                    # arrived, but something they depend on is missing
lamport = 0
vector = {n: 0 for n in ALL}


def show(message):
    log.append(message)
    shown[message["from"]] += 1


def say(text):
    global lamport
    with lock:
        lamport += 1                            # sending is one event
        vector[NODE_ID] += 1
        message = {"text": text, "from": NODE_ID, "lamport": lamport, "vc": dict(vector),
                   "seen": dict(shown)}         # counted before this message is added
        show(message)
        broadcast({"type": "chat", "message": message})
        return message


def on_chat(sender, body):
    waiting.append(body["message"])
    progress = True
    while progress:                             # one shown message can unblock others, so look again
        progress = False
        for message in list(waiting):
            if before_or_equal(message["seen"], shown):
                waiting.remove(message)
                receive_event(message)
                progress = True


def receive_event(message):
    """The message counts as received now, when it is shown, not when it arrived."""
    global lamport
    lamport = max(lamport, message["lamport"]) + 1
    vector.update(maximum(vector, message["vc"]))
    vector[NODE_ID] += 1
    show(message)


# ------------------------------------------------------------------ Part 4: replicated store

store = {}                                      # key -> list of versions {"value", "vc"}
my_counter = {}                                 # key -> highest own counter used for this key


def put(key, value, context):
    with lock:
        # Also look at my_counter: a client with an old context must not make us reuse a counter.
        count = max(my_counter.get(key, 0), context.get(NODE_ID, 0)) + 1
        my_counter[key] = count
        version = {"value": value, "vc": {**context, NODE_ID: count}}
        add_version(key, version)
        broadcast({"type": "kv", "key": key, "version": version})
        return version


def add_version(key, new):
    versions = store.setdefault(key, [])
    if any(before_or_equal(new["vc"], v["vc"]) for v in versions):
        return                                  # we already have this version or a later one
    # Remove what the new version replaces. Whatever is left is concurrent with it: a conflict.
    store[key] = [v for v in versions if not before_or_equal(v["vc"], new["vc"])] + [new]


def on_kv(sender, body):
    add_version(body["key"], body["version"])


# ------------------------------------------------------------------ Part 6: bank and Chandy-Lamport snapshot

balance = 1000
snapshots = {}                                  # id -> {"balance", "in_flight", "open"}


def transfer(target, amount):
    global balance
    with lock:
        balance -= amount
        channels[target].send({"type": "transfer", "amount": amount})
        return {"balance": balance}


def on_transfer(sender, body):
    global balance
    balance += body["amount"]
    for snapshot in snapshots.values():
        if sender in snapshot["open"]:          # sent before the sender's marker: it was in flight
            snapshot["in_flight"][sender].append(body["amount"])


def record(snapshot_id):
    """Record the own balance, then send a marker into every channel. Both happen under one lock, so no
    transfer can slip in between."""
    with lock:
        snapshots[snapshot_id] = {"balance": balance, "in_flight": {p: [] for p in PEER_IDS},
                                  "open": set(PEER_IDS)}       # channels whose marker is still missing
        broadcast({"type": "marker", "id": snapshot_id})


def on_marker(sender, body):
    if body["id"] not in snapshots:             # first marker of this snapshot: record now
        record(body["id"])
    snapshots[body["id"]]["open"].discard(sender)              # nothing more is in flight from this node


def snapshot_result(snapshot_id):
    with lock:
        s = snapshots.get(snapshot_id)
        return s and {"done": not s["open"], "balance": s["balance"],
                      "in_flight": {p: list(amounts) for p, amounts in s["in_flight"].items()}}


# ------------------------------------------------------------------ HTTP API

class BadRequest(Exception):
    """The client sent something we cannot use. It gets status 400 and nothing is stored."""


def is_count(x):
    return type(x) is int and x >= 0


def check(condition, message):
    if not condition:
        raise BadRequest(message)


HANDLERS = {"chat": on_chat, "kv": on_kv, "transfer": on_transfer, "marker": on_marker}


class Handler(BaseHTTPRequestHandler):
    timeout = 10                                # do not keep threads for connections that were cut

    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def body(self):
        try:
            body = json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or "{}")
        except ValueError:
            raise BadRequest("the body is not JSON")
        check(isinstance(body, dict), "the body must be a JSON object")
        return body

    def do_GET(self):
        if self.path == "/health":
            return self.reply(200, {"node": NODE_ID})
        if self.path == "/log":
            with lock:
                messages = [{k: m[k] for k in ("text", "from", "lamport", "vc")} for m in log]
            return self.reply(200, {"messages": messages})
        if self.path.startswith("/kv/"):
            with lock:
                versions = list(store.get(unquote(self.path[len("/kv/"):]), []))
            return self.reply(200, {"versions": versions})
        if self.path == "/balance":
            with lock:
                amount = balance
            return self.reply(200, {"balance": amount})
        if self.path.startswith("/snapshot/"):
            result = snapshot_result(self.path[len("/snapshot/"):])
            return self.reply(200, result) if result else self.reply(404, {"error": "unknown snapshot"})
        self.reply(404, {"error": "not found"})

    def do_POST(self):
        try:
            self.post(self.body())
        except BadRequest as e:
            self.reply(400, {"error": str(e)})

    def do_PUT(self):
        try:
            self.put(self.body())
        except BadRequest as e:
            self.reply(400, {"error": str(e)})

    def post(self, body):
        if self.path == "/internal":            # from another node, not from a client
            receive(body["from"], body["messages"])
            return self.reply(200, {})
        if self.path == "/say":
            check(isinstance(body.get("text"), str), "text must be a string")
            return self.reply(200, say(body["text"]))
        if self.path == "/transfer":
            check(body.get("to") in PEER_IDS, "to must be another node")
            check(is_count(body.get("amount")) and body["amount"] > 0, "amount must be a positive integer")
            return self.reply(200, transfer(body["to"], body["amount"]))
        if self.path == "/snapshot":
            snapshot_id = str(uuid.uuid4())
            record(snapshot_id)
            return self.reply(200, {"id": snapshot_id})
        self.reply(404, {"error": "not found"})

    def put(self, body):
        if not self.path.startswith("/kv/"):
            return self.reply(404, {"error": "not found"})
        context = body.get("context") or {}
        check("value" in body, "value is missing")
        check(isinstance(context, dict) and all(n in ALL and is_count(c) for n, c in context.items()),
              "context must be a vector clock")
        self.reply(200, put(unquote(self.path[len("/kv/"):]), body["value"], context))

    def log_message(self, *args):
        pass


class Server(ThreadingHTTPServer):
    request_queue_size = 128


channels = {peer_id: Channel(address) for peer_id, address in zip(PEER_IDS, PEERS)}
if __name__ == "__main__":
    Server(("0.0.0.0", 8000), Handler).serve_forever()
