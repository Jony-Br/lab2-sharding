# shard/app.py
from flask import Flask, request, jsonify
import threading
import os

app = Flask(__name__)
store = {}  # table -> { "partition|sort" : payload }
lock = threading.Lock()

@app.route("/internal/<table>/records", methods=["POST"])
def create(table):
    d = request.json
    pv = d["partition_value"]
    sv = d.get("sort_value","")
    key = f"{pv}|{sv}"
    shard_id = os.environ.get("SHARD_ID", "unknown")
    print(f"SHARD {shard_id} RECEIVED: {key} into {table}")
    with lock:
        store.setdefault(table, {})[key] = d["payload"]
    return ("",201)

@app.route("/internal/<table>/records", methods=["GET"])
def list_records(table):
    pv = request.args.get("partition_value")
    sv = request.args.get("sort_value")
    t = store.get(table, {})
    if pv:
        if sv:
            # Exact match on both partition and sort
            key = f"{pv}|{sv}"
            v = t.get(key)
            return jsonify([{"key": key, "value": v}] if v is not None else [])
        else:
            # Return all records with this partition value
            results = [{"key": k, "value": v} for k, v in t.items() if k.startswith(f"{pv}|")]
            return jsonify(results)
    else:
        return jsonify([{"key":k,"value":v} for k,v in t.items()])

@app.route("/internal/<table>/records/<key>", methods=["GET","DELETE","PUT"])
def rd(table, key):
    with lock:
        t = store.setdefault(table, {})
        if request.method == "GET":
            v = t.get(key)
            if v is None:
                return ("not found",404)
            return jsonify({"key":key,"value":v})

        if request.method == "DELETE":
            if key in t:
                del t[key]
                return ("",204)
            return ("not found",404)

        # PUT
        d = request.json or {}
        if "payload" not in d:
            return ("bad request: payload required", 400)
        t[key] = d["payload"]
        return ("",204)

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=6000)
