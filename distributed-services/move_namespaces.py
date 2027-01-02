# SPDX-License-Identifier: Apache-2.0
"""Move whole namespaces, with the data nodes that serve them, from one metaserver group to an
empty second one while they are in use. Every step is skipped or harmless when already done, so a
run that was interrupted is finished by running it again.

Both groups are muted while the move is under way: table changes and failover wait, reads and
writes on the data nodes go on.

    python3 move_namespaces.py shop,ads --source host:port,... --target host:port,... \\
        [--servers host:port,...]

--servers names data nodes to move besides the ones holding the namespaces' shards. Proxies that
serve a moved namespace have to be pointed at the target group afterwards.
"""
import argparse

from split_documents import Group


def accepted(group, path, body):
    answer = group.call(path, body)
    if not answer["status"]["ok"]:
        raise RuntimeError(f"{path}: {answer['status']['code']}: {answer['status']['message']}")
    return answer


def namespaces_of(group):
    return {found["namespace"] for found in accepted(group, "/namespaces", None)["namespaces"]}


def move(source, target, namespaces, servers=(), stop_after=None):
    """Steps: mute, install, release, resume. `stop_after` ends after the named step."""
    namespaces = set(namespaces)
    held = namespaces_of(source)
    if held & namespaces:
        if not namespaces <= held:
            raise RuntimeError(f"the source does not hold {', '.join(sorted(namespaces - held))}")
        there = namespaces_of(target)
        if there - namespaces:
            raise RuntimeError(f"the target is not empty: it holds {', '.join(sorted(there - namespaces))}")
        # Installing replaces everything the target has. Data nodes with no namespace there are
        # ones of its own, not left by an earlier run of this move.
        if not there and accepted(target, "/servers", None)["servers"]:
            raise RuntimeError("the target is not empty: data nodes are registered with it")
        accepted(source, "/meta/mute", {})
        if stop_after == "mute":
            return
        sliced = accepted(source, "/meta/namespace_move/slice",
                          {"namespaces": sorted(namespaces), "servers": list(servers)})
        # Arrives muted, so the target fails nothing over before the source lets go.
        accepted(target, "/meta/snapshot", sliced["snapshot"])
        if stop_after == "install":
            return
        accepted(source, "/meta/namespace_move/release",
                 {"namespaces": sorted(namespaces), "servers": sliced["servers"],
                  "endpoints": target.addresses})
        if stop_after == "release":
            return
    elif not namespaces <= namespaces_of(target):
        raise RuntimeError("neither group holds all of the namespaces")
    accepted(target, "/meta/resume", {})
    accepted(source, "/meta/resume", {})


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("namespaces", help="comma separated")
    parser.add_argument("--source", required=True)
    parser.add_argument("--target", required=True)
    parser.add_argument("--servers", default="")
    parser.add_argument("--token", default=None, help="TS_META_ADMIN_TOKEN, when set")
    options = parser.parse_args()
    move(Group(options.source.split(","), options.token),
         Group(options.target.split(","), options.token),
         [name for name in options.namespaces.split(",") if name],
         [addr for addr in options.servers.split(",") if addr])
    print("moved")


if __name__ == "__main__":
    main()
