# coordinator/app.py
from flask import Flask, request, jsonify, abort , send_from_directory
import requests
import os
from ring import ConsistentHashRing
import threading

app = Flask(__name__)

ring = ConsistentHashRing(replicas=50)
shards = {}  # shard_id -> base_url
tables = {}  # table_name -> {partition_key, sort_key?}
local_store = {}  # table -> {"partition|sort": payload} (single-node mode)

lock = threading.Lock()

@app.route("/openapi.yaml", methods=["GET"])
def openapi_yaml():
    return send_from_directory(os.path.dirname(__file__), "openapi.yaml")

@app.route("/shards/register", methods=["POST"])
def register_shard():
    data = request.json
    shard_id = data.get("shard_id")
    base_url = data.get("base_url")
    if not shard_id or not base_url:
        return ("bad request", 400)
    with lock:
        shards[shard_id] = base_url
        ring.add_node(shard_id)
    return jsonify({"status":"ok"})

@app.route("/shards/deregister", methods=["POST"])
def deregister_shard():
    data = request.json
    shard_id = data.get("shard_id")
    if not shard_id:
        return ("bad request", 400)
    with lock:
        if shard_id in shards:
            del shards[shard_id]
            ring.remove_node(shard_id)
            return jsonify({"status":"ok"})
    return ("not found", 404)

@app.route("/tables", methods=["POST"])
def create_table():
    d = request.json
    name = d["table_name"]
    partition_key = d["partition_key"]
    sort_key = d.get("sort_key")
    tables[name] = {"partition_key": partition_key, "sort_key": sort_key}
    return ("", 201)

def choose_shard_for(table, partition_value):
    # We use partition value only for hashing
    node_id = ring.get_node(f"{table}:{partition_value}")
    base = shards.get(node_id)
    print(f"ROUTING: table={table} partition={partition_value} -> node={node_id} base={base}")
    return node_id, base

@app.route("/tables/<table>/records", methods=["POST"])
def create_record(table):
    if table not in tables:
        return ("table not found", 404)
    body = request.json
    partition_value = body["partition_value"]
    sort_value = body.get("sort_value", "")
    payload = body["payload"]
    node_id, base = choose_shard_for(table, partition_value)
    if not base:
        # single-node mode: store locally
        key = f"{partition_value}|{sort_value}"
        with lock:
            local_store.setdefault(table, {})[key] = payload
        return ("", 201)
    # forward request to shard
    resp = requests.post(f"{base}/internal/{table}/records", json={
        "partition_value": partition_value,
        "sort_value": sort_value,
        "payload": payload
    }, timeout=5)
    return (resp.content, resp.status_code, resp.headers.items())

@app.route("/tables/<table>/records/<key>", methods=["PUT"])
def update_record(table, key):
    # key = partition|sort
    if table not in tables:
        return ("table not found", 404)

    body = request.json or {}
    payload = body.get("payload")
    if payload is None:
        return ("bad request: payload required", 400)

    pv, sep, sv = key.partition("|")
    node_id, base = choose_shard_for(table, pv)

    if not base:
        # single-node mode
        with lock:
            local_store.setdefault(table, {})[f"{pv}|{sv}"] = payload
        return ("", 204)

    # forward to shard
    r = requests.put(
        f"{base}/internal/{table}/records/{pv}|{sv}",
        json={"payload": payload},
        timeout=5
    )
    return (r.content, r.status_code, r.headers.items())



@app.route("/tables/<table>/records", methods=["GET"])
def query_records(table):
    # Optional query by partition_value and sort_value
    q = request.args
    pv = q.get("partition_value")
    sv = q.get("sort_value")
    
    # Support format: partition_value=key1|key2
    if pv and "|" in pv:
        pv, sv = pv.split("|", 1)
    
    if pv:
        node_id, base = choose_shard_for(table, pv)
        if not base:
            # single-node: query local_store
            t = local_store.get(table, {})
            if sv:
                key = f"{pv}|{sv}"
                v = t.get(key)
                return (jsonify([{"key": key, "value": v}] if v is not None else []), 200)
            else:
                results = [{"key":k, "value":v} for k,v in t.items() if k.startswith(f"{pv}|")]
                return (jsonify(results), 200)
        resp = requests.get(f"{base}/internal/{table}/records", params={"partition_value": pv, "sort_value": sv}, timeout=5)
        return (resp.content, resp.status_code, resp.headers.items())
    else:
        # naive: query all shards and aggregate (cheap for lab with small #shards)
        results=[]
        for base in shards.values():
            r = requests.get(f"{base}/internal/{table}/records", timeout=5)
            if r.status_code==200:
                results += r.json()
        return jsonify(results)


@app.route("/tables/<table>/records", methods=["DELETE"])
def delete_records_by_query(table):
    # Allow DELETE using query params: ?partition_value=...&sort_value=...
    q = request.args
    pv = q.get("partition_value")
    sv = q.get("sort_value", "")
    if not pv:
        return ("bad request", 400)
    node_id, base = choose_shard_for(table, pv)
    if not base:
        # single-node mode
        t = local_store.get(table, {})
        k = f"{pv}|{sv or ''}"
        if k in t:
            del t[k]
            return ("", 204)
        return ("not found", 404)
    # forward delete to shard (key encoded in path)
    r = requests.delete(f"{base}/internal/{table}/records/{pv}|{sv}", timeout=5)
    return (r.content, r.status_code, r.headers.items())

@app.route("/tables/<table>/records/<key>", methods=["GET","DELETE"])
def read_delete(table, key):
    # key encoded as partition|sort
    partition_value, sep, sort_value = key.partition("|")
    node_id, base = choose_shard_for(table, partition_value)
    if not base:
        # single-node mode
        t = local_store.get(table, {})
        if request.method=="GET":
            v = t.get(f"{partition_value}|{sort_value}")
            if v is None:
                return ("not found", 404)
            return jsonify({"key": f"{partition_value}|{sort_value}", "value": v})
        else:
            k = f"{partition_value}|{sort_value}"
            if k in t:
                del t[k]
                return ("", 204)
            return ("not found", 404)
    if request.method=="GET":
        r = requests.get(f"{base}/internal/{table}/records/{partition_value}|{sort_value}")
        return (r.content, r.status_code, r.headers.items())
    else:
        r = requests.delete(f"{base}/internal/{table}/records/{partition_value}|{sort_value}")
        return (r.content, r.status_code, r.headers.items())

@app.route("/tables/<table>/exists", methods=["GET"])
def exists_record(table):
    # supports key via ?key=partition|sort or ?partition_value=..&sort_value=..
    q = request.args
    key = q.get("key")
    pv = q.get("partition_value")
    sv = q.get("sort_value")
    if key and "|" in key:
        pv, sv = key.split("|",1)
    if not pv:
        return ("bad request", 400)
    node_id, base = choose_shard_for(table, pv)
    if not base:
        t = local_store.get(table, {})
        exists = f"{pv}|{sv or ''}" in t
        return jsonify({"exists": exists})
    # forward to shard
    r = requests.get(f"{base}/internal/{table}/records", params={"partition_value": pv, "sort_value": sv}, timeout=5)
    if r.status_code==200:
        data = r.json()
        return jsonify({"exists": len(data) > 0})
    return (r.content, r.status_code, r.headers.items())

@app.route("/shards", methods=["GET"])
def list_shards():
    # Return registered shards and ring nodes for debugging
    with lock:
        info = {"shards": shards, "ring_nodes": len(ring._sorted_keys)}
    return jsonify(info)

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000)
