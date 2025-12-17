# coordinator/ring.py
import hashlib
import bisect

class ConsistentHashRing:
    def __init__(self, replicas=100):
        self.replicas = replicas
        self.ring = dict()
        self._sorted_keys = []

    def _hash(self, key: str) -> int:
        return int(hashlib.md5(key.encode('utf-8')).hexdigest(), 16)

    def add_node(self, node_id: str):
        for i in range(self.replicas):
            k = self._hash(f"{node_id}:{i}")
            self.ring[k] = node_id
            self._sorted_keys.append(k)
        self._sorted_keys.sort()

    def remove_node(self, node_id: str):
        to_remove = []
        for i in range(self.replicas):
            k = self._hash(f"{node_id}:{i}")
            if k in self.ring:
                del self.ring[k]
                to_remove.append(k)
        for k in to_remove:
            self._sorted_keys.remove(k)

    def get_node(self, key: str):
        if not self.ring:
            return None
        h = self._hash(key)
        idx = bisect.bisect(self._sorted_keys, h)
        if idx == len(self._sorted_keys):
            idx = 0
        return self.ring[self._sorted_keys[idx]]
