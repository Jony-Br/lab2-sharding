# при старті контейнера (псевдо)
import os, requests, time
time.sleep(2)
coordinator_url = os.environ.get("COORDINATOR_URL") or os.environ.get("COORDINATOR", "http://coordinator:5000")
shard_id = os.environ.get("SHARD_ID", "1")
requests.post(coordinator_url + "/shards/register", json={"shard_id": shard_id, "base_url": f"http://{shard_id}:6000"})
