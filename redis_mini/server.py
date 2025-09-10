"""
redis_mini/server.py — minimal Redis-like store (single file MVP)

Features in this MVP
- In-memory key-value store with O(1) lookups (dict)
- TTL expiration
- Persistence via AOF (append-only file) with crash recovery
- Concurrent clients over TCP using asyncio
- Basic commands: PING, SET, GET, DEL, EXISTS, EXPIRE, TTL, INCR, KEYS, SAVE, FLUSHALL, INFO, SHUTDOWN
- Simple text protocol (one command per line)

Roadmap (next passes)
- Snapshots (RDB) in background
- Eviction policies (LRU/LFU/TTL) under a configurable max memory
- Transactions (MULTI/EXEC) and optimistic locking (WATCH)
- Pub/Sub
- Replication (leader -> followers) + failover (Raft/Redis Sentinel-like)
- Sharding using consistent hashing across nodes

How to run
1) Python 3.9+
2) `python server.py --host 127.0.0.1 --port 6380 --data_dir ./data` (creates data dir if missing)
3) Connect via `nc 127.0.0.1 6380` or the tiny client “talk” function below (`python server.py --talk`)

Protocol
- Each line is a command: `COMMAND arg1 arg2 ...` (space-separated). Values with spaces must be quoted.
- Server replies with a single line per response.

Examples
  SET foo bar\n        -> OK
  GET foo\n            -> bar
  EXPIRE foo 10\n -> 1
  TTL foo\n      -> 9
  DEL foo\n      -> 1
  PING\n      -> PONG

Persistence
- AOF file at `<data_dir>/appendonly.aof`. On startup we replay it to restore state.
- Every mutating command is appended and fsynced according to `--aof_fsync` (always|everysec|no).

Testing quick check
- Start the server and run a few commands from another terminal:
  echo -e "SET k v\nGET k\nINCR c\nINCR c\nGET c" | nc 127.0.0.1 6380

Security: MVP has no auth and trusts localhost. Don’t expose to the internet.
"""

from __future__ import annotations
import asyncio
import argparse
import fnmatch
import json
import os
import shlex
import signal
import sys
import time
from dataclasses import dataclass
from typing import Dict, Optional, Any
import contextlib

# -----------------------------
# Core storage structures
# -----------------------------
@dataclass
class Entry:
    value: Any
    expire_at: Optional[float] = None  # epoch seconds; None = no TTL

    def is_expired(self) -> bool:
        return self.expire_at is not None and time.time() >= self.expire_at


class KVStore:
    def __init__(self):
        self._data: Dict[str, Entry] = {}
        self._lock = asyncio.Lock()
        self._creates = 0
        self._reads = 0
        self._writes = 0
        self._deletes = 0

    async def set(self, key: str, value: str, ttl: Optional[float] = None) -> str:
        async with self._lock:
            expire_at = (time.time() + ttl) if ttl else None
            self._data[key] = Entry(value=value, expire_at=expire_at)
            self._writes += 1
            if ttl:
                self._creates += 1
            return "OK"

    async def get(self, key: str) -> Optional[str]:
        async with self._lock:
            ent = self._data.get(key)
            if ent is None:
                return None
            if ent.is_expired():
                del self._data[key]
                self._deletes += 1
                return None
            self._reads += 1
            return ent.value

    async def delete(self, keys: list[str]) -> int:
        removed = 0
        async with self._lock:
            now = time.time()
            for k in keys:
                ent = self._data.get(k)
                if ent is not None and (ent.expire_at is None or ent.expire_at > now):
                    removed += 1
                    del self._data[k]
            self._deletes += removed
        return removed

    async def exists(self, key: str) -> int:
        async with self._lock:
            ent = self._data.get(key)
            if ent is None:
                return 0
            if ent.is_expired():
                del self._data[key]
                self._deletes += 1
                return 0
            return 1

    async def expire(self, key: str, seconds: int) -> int:
        async with self._lock:
            ent = self._data.get(key)
            if ent is None or ent.is_expired():
                if ent is not None:
                    del self._data[key]
                    self._deletes += 1
                return 0
            ent.expire_at = time.time() + max(0, seconds)
            self._writes += 1
            return 1

    async def ttl(self, key: str) -> int:
        async with self._lock:
            ent = self._data.get(key)
            if ent is None:
                return -2  # key not found
            if ent.is_expired():
                del self._data[key]
                self._deletes += 1
                return -2
            if ent.expire_at is None:
                return -1  # exists, but no ttl
            return max(0, int(ent.expire_at - time.time()))

    async def incr(self, key: str) -> int:
        async with self._lock:
            ent = self._data.get(key)
            if ent is None or ent.is_expired():
                self._data[key] = Entry(value="1")
                self._writes += 1
                return 1
            try:
                n = int(ent.value)
            except ValueError:
                raise ValueError("ERR value is not an integer")
            n += 1
            ent.value = str(n)
            self._writes += 1
            return n

    async def keys(self, pattern: str) -> list[str]:
        async with self._lock:
            now = time.time()
            expired = [k for k, e in self._data.items() if e.expire_at is not None and e.expire_at <= now]
            for k in expired:
                del self._data[k]
                self._deletes += 1
            return [k for k in self._data.keys() if fnmatch.fnmatch(k, pattern)]

    async def flushall(self) -> str:
        async with self._lock:
            self._data.clear()
            return "OK"

    async def stats(self) -> dict:
        async with self._lock:
            live = 0
            now = time.time()
            for e in self._data.values():
                if e.expire_at is None or e.expire_at > now:
                    live += 1
            return {"keys": live, "reads": self._reads, "writes": self._writes, "deletes": self._deletes}

# -----------------------------
# AOF persistence
# -----------------------------
class AOF:
    def __init__(self, path: str, fsync: str = "everysec"):
        self.path = path
        self.fsync_mode = fsync  # always|everysec|no
        self._fp = None
        self._last_fsync = 0.0
        self._lock = asyncio.Lock()

    async def open(self):
        os.makedirs(os.path.dirname(self.path), exist_ok=True)
        self._fp = open(self.path, "a+", buffering=1)

    async def append(self, line: str):
        async with self._lock:
            if self._fp is None:
                await self.open()
            self._fp.write(line.rstrip("\n") + "\n")
            if self.fsync_mode == "always":
                self._fp.flush(); os.fsync(self._fp.fileno())
            elif self.fsync_mode == "everysec":
                now = time.time()
                if now - self._last_fsync >= 1.0:
                    self._fp.flush(); os.fsync(self._fp.fileno()); self._last_fsync = now
            # fsync_mode == "no": rely on OS/close

    def replay(self, kv: KVStore):
        if not os.path.exists(self.path):
            return
        with open(self.path, "r") as f:
            for raw in f:
                line = raw.strip()
                if not line:
                    continue
                try:
                    args = shlex.split(line)
                    cmd = args[0].upper()
                    if cmd == "SET":
                        ttl = None
                        if len(args) >= 5 and args[3].upper() == "EX":
                            ttl = float(args[4])
                        asyncio.get_event_loop().run_until_complete(kv.set(args[1], args[2], ttl))
                    elif cmd == "DEL":
                        asyncio.get_event_loop().run_until_complete(kv.delete(args[1:]))
                    elif cmd == "EXPIRE":
                        asyncio.get_event_loop().run_until_complete(kv.expire(args[1], int(args[2])))
                    elif cmd == "INCR":
                        asyncio.get_event_loop().run_until_complete(kv.incr(args[1]))
                    elif cmd == "FLUSHALL":
                        asyncio.get_event_loop().run_until_complete(kv.flushall())
                except Exception:
                    continue

    async def close(self):
        if self._fp:
            self._fp.flush()
            if self.fsync_mode != "no":
                os.fsync(self._fp.fileno())
            self._fp.close()
            self._fp = None

# -----------------------------
# Server
# -----------------------------
class Server:
    def __init__(self, host: str, port: int, data_dir: str, aof_fsync: str):
        self.host = host
        self.port = port
        self.kv = KVStore()
        self.data_dir = data_dir
        self.aof = AOF(os.path.join(data_dir, "appendonly.aof"), fsync=aof_fsync)
        self._gc_task: Optional[asyncio.Task] = None
        self._server: Optional[asyncio.base_events.Server] = None
        self._stopping = asyncio.Event()

    async def start(self):
        self.aof.replay(self.kv)
        await self.aof.open()
        self._server = await asyncio.start_server(self.handle_client, self.host, self.port)
        self._gc_task = asyncio.create_task(self._ttl_reaper())
        print(f"redis-mini listening on {self.host}:{self.port}")

    async def stop(self):
        self._stopping.set()
        if self._gc_task:
            self._gc_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._gc_task
        if self._server:
            self._server.close()
            await self._server.wait_closed()
        await self.aof.close()

    async def _ttl_reaper(self):
        try:
            while not self._stopping.is_set():
                await asyncio.sleep(1.0)
                await self.kv.keys("*")  # purge expired
        except asyncio.CancelledError:
            return

    async def handle_client(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
        try:
            while True:
                raw = await reader.readline()
                if not raw:
                    break
                line = raw.decode('utf-8', errors='ignore').strip()
                if not line:
                    continue
                try:
                    resp = await self._dispatch(line)
                except Exception as e:
                    resp = f"ERR {e}"
                writer.write((str(resp) + "\n").encode("utf-8"))
                await writer.drain()
        finally:
            writer.close()
            await writer.wait_closed()

    async def _dispatch(self, line: str) -> str:
        args = shlex.split(line)
        cmd = args[0].upper()
        a = args[1:]

        # Read-only
        if cmd == "PING":
            return "PONG"
        if cmd == "GET":
            if len(a) != 1:
                return "ERR wrong number of arguments for GET"
            val = await self.kv.get(a[0])
            return "(nil)" if val is None else str(val)
        if cmd == "EXISTS":
            if len(a) != 1:
                return "ERR wrong number of arguments for EXISTS"
            return str(await self.kv.exists(a[0]))
        if cmd == "TTL":
            if len(a) != 1:
                return "ERR wrong number of arguments for TTL"
            return str(await self.kv.ttl(a[0]))
        if cmd == "KEYS":
            if len(a) != 1:
                return "ERR wrong number of arguments for KEYS"
            ks = await self.kv.keys(a[0])
            return " ".join(sorted(ks)) if ks else "(empty)"
        if cmd == "INFO":
            stats = await self.kv.stats()
            info = {"version": "0.1.0", "aof": True, **stats}
            return json.dumps(info, separators=(",", ":"))

        # Mutating — append to AOF before applying
        if cmd == "SET":
            if len(a) < 2:
                return "ERR wrong number of arguments for SET"
            key, value = a[0], a[1]
            ttl = None
            if len(a) >= 4 and a[2].upper() == "EX":
                ttl = float(a[3])
            await self.aof.append(line)
            return await self.kv.set(key, value, ttl)

        if cmd == "DEL":
            if len(a) < 1:
                return "ERR wrong number of arguments for DEL"
            await self.aof.append(line)
            return str(await self.kv.delete(a))

        if cmd == "EXPIRE":
            if len(a) != 2:
                return "ERR wrong number of arguments for EXPIRE"
            await self.aof.append(line)
            return str(await self.kv.expire(a[0], int(a[1])))

        if cmd == "INCR":
            if len(a) != 1:
                return "ERR wrong number of arguments for INCR"
            await self.aof.append(line)
            try:
                n = await self.kv.incr(a[0])
                return str(n)
            except ValueError as e:
                return f"ERR {e}"

        if cmd == "FLUSHALL":
            await self.aof.append(line)
            return await self.kv.flushall()

        if cmd == "SAVE":
            path = os.path.join(self.data_dir, "dump.json")
            await self._save_snapshot(path)
            return f"OK {path}"

        if cmd == "SHUTDOWN":
            await self.aof.close()
            os._exit(0)

        return "ERR unknown command"

    async def _save_snapshot(self, path: str):
        os.makedirs(os.path.dirname(path), exist_ok=True)
        snap = {}
        now = time.time()
        async with self.kv._lock:
            for k, e in self.kv._data.items():
                if e.expire_at is not None and e.expire_at <= now:
                    continue
                snap[k] = {"value": e.value, "expire_at": e.expire_at}
        with open(path, "w") as f:
            json.dump(snap, f)

# -----------------------------
# Tiny client for smoketests
# -----------------------------
async def talk(host: str, port: int):
    reader, writer = await asyncio.open_connection(host, port)
    print("Type commands. Ctrl+C to quit.")
    loop = asyncio.get_running_loop()

    async def stdin_reader():
        return await loop.run_in_executor(None, sys.stdin.readline)

    try:
        while True:
            line = await stdin_reader()
            if not line:
                break
            writer.write(line.encode("utf-8"))
            await writer.drain()
            resp = await reader.readline()
            if not resp:
                break
            print(resp.decode().rstrip())
    except KeyboardInterrupt:
        pass
    finally:
        writer.close(); await writer.wait_closed()

# -----------------------------
# Entrypoint
# -----------------------------
def main():
    parser = argparse.ArgumentParser(description="redis-mini server")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=6380)
    parser.add_argument("--data_dir", default="./data")
    parser.add_argument("--aof_fsync", choices=["always", "everysec", "no"], default="everysec")
    parser.add_argument("--talk", action="store_true", help="connect as a tiny client instead of serving")
    args = parser.parse_args()

    if args.talk:
        asyncio.run(talk(args.host, args.port))
        return

    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    server = Server(args.host, args.port, args.data_dir, args.aof_fsync)

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, lambda s=sig: asyncio.ensure_future(server.stop()))
        except NotImplementedError:
            pass

    async def runner():
        await server.start()
        await asyncio.Event().wait()

    try:
        loop.run_until_complete(runner())
    except (KeyboardInterrupt, SystemExit):
        pass
    finally:
        loop.run_until_complete(server.stop())
        loop.close()

if __name__ == "__main__":
    main()
