"""Sample successful client progress and reconcile one tokenized write stream."""
import collections
import concurrent.futures
import http.client
import json
import os
import threading
import time


class Continuity:
    def __init__(self, stack, request, proxies, shard, command, stable):
        self.request = request
        self.proxies = proxies
        self.shard = shard
        self.command = command
        self.stable = stable
        self.stop = threading.Event()
        self.drop_reply = os.getenv("TEST_DROP_WINDOW_REPLY") == "1"
        self.leader_stopped = threading.Event()
        pool = stack.enter_context(concurrent.futures.ThreadPoolExecutor(2))
        stack.callback(self.stop.set)
        stack.callback(self.leader_stopped.set)
        self.ready = [threading.Event(), threading.Event()]
        self.jobs = [pool.submit(self.stream, i) for i in range(2)]
        for i, signal in enumerate(self.ready):
            if not signal.wait(8):
                self.stop.set()
                self.jobs[i].result(timeout=10)
                raise RuntimeError("stream failed to start")

    def stream(self, i):
        write = i == 1
        times = []
        starts = []
        errors = collections.Counter()
        pending = False
        dropped = None
        attempts = 0
        uncertain = {}
        limit = time.monotonic() + 65
        while not self.stop.is_set() or pending:
            if time.monotonic() > limit:
                raise TimeoutError((write, errors, len(times)))
            pending = write
            cmd = self.command(23 if write else 0, not write)
            if write:
                cmd["retry_token"] = 100000 + len(times)
            addr = self.proxies[(attempts + i) % 2]
            attempts += 1
            started = time.monotonic()
            try:
                r = self.request(addr, "/execute", dict(shard_id=self.shard, command=cmd))
            except (OSError, http.client.HTTPException) as err:
                errors[type(err).__name__] += 1
            else:
                if r["status"]["ok"]:
                    out = r["response"]
                    if write:
                        assert out["samples_written"] == 3, out
                        assert out["cells_created"] == (0 if times else 6), out
                        assert out["cells_merged"] == (6 if times else 0), out
                    else:
                        assert out == self.stable, out
                    if write and self.drop_reply and len(times) == 2 and dropped is None:
                        # Simulate losing a committed reply. Hold its retry until the leader exits.
                        dropped = (cmd["retry_token"], out)
                        print("discarded successful reply", dropped[0], addr, flush=True)
                        self.ready[i].set()
                        if not self.leader_stopped.wait(15):
                            raise TimeoutError("leader did not stop")
                        continue
                    if dropped and len(times) == 2:
                        assert cmd["retry_token"] == dropped[0]
                        assert out == dict(dropped[1], replayed=True), (dropped, out)
                        print("confirmed discarded reply", dropped[0], addr, flush=True)
                    times.append(time.monotonic())
                    starts.append(started)
                    pending = False
                    if len(times) >= 3:
                        self.ready[i].set()
                else:
                    code = r["status"]["code"]
                    errors[code] += 1
                    if write and code == "write_outcome_unknown":
                        token = cmd["retry_token"]
                        uncertain.setdefault(token, []).append(attempts)
            time.sleep(.01)
        if write and self.drop_reply:
            assert dropped and len(times) >= 3
        assert all(100000 <= token < 100000 + len(times) for token in uncertain)
        return times, starts, errors, uncertain

    def finish(self, began, killed):
        time.sleep(.5)
        self.stop.set()
        summary = {}
        for name, job in zip(("read", "write"), self.jobs):
            times, starts, errors, uncertain = job.result(timeout=12)
            post = [t for t, start in zip(times, starts) if start >= killed]
            assert post and times[0] < began, (name, errors)
            summary[name] = dict(success=len(times), errors=errors,
                                 unknown_attempts_by_confirmed_token=uncertain,
                                 first_after_kill_ms=round(1000 * (post[0] - began), 2),
                                 max_gap_ms=round(1000 * max(b-a for a, b in zip(times, times[1:])), 2))
        print("continuous", json.dumps(summary), flush=True)
        return summary["write"]["success"]
