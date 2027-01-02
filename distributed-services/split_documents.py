# SPDX-License-Identifier: Apache-2.0
"""Move the upper part of the metaserver's document names to a second metaserver group while it is
in use. Every step is one replicated change that is skipped when already done, so a run that was
interrupted is finished by running it again.

The first group is the root: its document `0-partition-map` says which group holds which names, and
that name sorts below anything that can be moved. Only documents move; tables and shards do not.

    python3 split_documents.py m --source host:port,host:port,host:port --target host:port,...
"""
import argparse
import json
import time
import urllib.error
import urllib.request

MAP = "0-partition-map"


def request(address, path, body=None, token=None):
    """One request to a metaserver, or None when it does not answer."""
    headers = {"Content-Type": "application/json"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    message = urllib.request.Request(f"http://{address}{path}",
                                     None if body is None else json.dumps(body).encode(), headers)
    try:
        with urllib.request.urlopen(message, timeout=5) as response:
            return json.load(response)
    except (OSError, urllib.error.URLError, ValueError):
        return None


class Group:
    """One metaserver group, by the addresses of its copies. Everything goes to its leader."""

    def __init__(self, addresses, token=None):
        self.addresses, self.token = list(addresses), token

    def call(self, path, body=None, seconds=30):
        """The leader's answer, waiting through an election. A refusal is an answer."""
        deadline = time.monotonic() + seconds
        while True:
            for address in self.addresses:
                named = request(address, "/meta/raft/leader", token=self.token)
                leader = named.get("addr") if named and named["status"]["ok"] else None
                if leader not in self.addresses:
                    continue
                answer = request(leader, path, body, self.token)
                if answer and answer["status"]["code"] not in ("not_leader", "leader_unavailable", "raft_error"):
                    return answer
            if time.monotonic() > deadline:
                raise RuntimeError(f"no leader among {', '.join(self.addresses)}")
            time.sleep(0.3)

    def read(self):
        answer = self.call("/meta/documents")
        if not answer["status"]["ok"]:
            raise RuntimeError(answer["status"]["message"])
        return answer["partition"], answer["documents"]

    def set_partition(self, current, imported=None, **change):
        partition = dict(current, epoch=current["epoch"] + 1, **change)
        answer = self.call("/meta/document_partition",
                           {"partition": partition, "if_epoch": current["epoch"], "import": imported or {}})
        if not answer["status"]["ok"]:
            raise RuntimeError(f"{answer['status']['message']}; run the split again")
        return partition

    def put(self, name, body, if_version):
        return self.call("/meta/documents", {"name": name, "body": body, "if_version": if_version})["status"]


def split(source, target, at, stop_after=None):
    """Give every name from `at` up to `target`. `stop_after` names a step to stop after."""
    if at <= MAP:
        raise ValueError(f"the split key must sort after {MAP}")

    # 1. The target expects the range and refuses changes to it until it has the documents.
    theirs, _ = target.read()
    if theirs["epoch"] == 0:
        target.set_partition(theirs, start=at, sealed_from=at)
    if stop_after == "prepare":
        return

    # 2. The source stops changing the leaving names; it still serves reads.
    ours, _ = source.read()
    moved_already = ours["end"] == at
    if not moved_already and ours["sealed_from"] != at:
        source.set_partition(ours, sealed_from=at)
    if stop_after == "seal":
        return

    # 3. Copy. A write first, so that a newly elected leader has applied all that came before it.
    theirs, _ = target.read()
    if theirs["sealed_from"] == at and not moved_already:
        ours, _ = source.read()
        source.set_partition(ours)
        _, documents = source.read()
        target.set_partition(theirs, {name: d for name, d in documents.items() if name >= at})
    if stop_after == "copy":
        return

    # 4. The root says who holds what. From here the move only goes forwards.
    _, documents = source.read()
    held = documents.get(MAP)
    ranges = [{"from": "", "group": source.addresses}, {"from": at, "group": target.addresses}]
    if not held or json.loads(held["body"])["ranges"] != ranges:
        status = source.put(MAP, json.dumps({"ranges": ranges}), held["version"] if held else 0)
        if not status["ok"]:
            raise RuntimeError(f"{status['message']}; run the split again")

    # 5. The target takes changes. 6. The source drops what it gave away.
    theirs, _ = target.read()
    if theirs["sealed_from"]:
        target.set_partition(theirs, sealed_from="")
    ours, _ = source.read()
    if ours["end"] != at:
        source.set_partition(ours, end=at, sealed_from="")


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("at", help="names from this one up move to the target")
    parser.add_argument("--source", required=True, help="the first group's addresses, comma separated")
    parser.add_argument("--target", required=True, help="an empty group's addresses, comma separated")
    parser.add_argument("--token", help="the admin token, when the groups require one")
    options = parser.parse_args()
    split(Group(options.source.split(","), options.token), Group(options.target.split(","), options.token),
          options.at)


if __name__ == "__main__":
    main()
