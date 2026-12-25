# SPDX-License-Identifier: Apache-2.0
"""`python3 -m tsstudio`: run the local platform and talk to it."""
import argparse
import importlib.util
import json
import os
import signal
import sys
import urllib.error
import urllib.request
from pathlib import Path

from .definition import Invalid, validate

TEMPLATES = Path(__file__).with_name("templates")


def default_home():
    return Path(os.environ.get("TSSTUDIO_HOME", Path.home() / ".tsstudio"))


def template(name):
    path = TEMPLATES / f"{name}.json"
    if path.parent != TEMPLATES or not path.is_file():
        raise Invalid(f"unknown template {name}; choose from {', '.join(sorted(p.stem for p in TEMPLATES.glob('*.json')))}")
    return json.loads(path.read_text(encoding="utf-8"))


def load_definition(source):
    """A .json definition, or a .py file exposing `app = Service(...)`."""
    path = Path(source)
    if path.suffix != ".py":
        return validate(json.loads(path.read_text(encoding="utf-8")))
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    spec = importlib.util.spec_from_file_location("tsstudio_user_service", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.app.definition()


class Client:
    def __init__(self, url, token):
        self.url = url.rstrip("/")
        self.token = token

    def request(self, path, body=None):
        data = None if body is None else json.dumps(body).encode()
        request = urllib.request.Request(self.url + path, data=data, method="GET" if data is None else "POST")
        request.add_header("Authorization", "Bearer " + self.token)
        if data is not None:
            request.add_header("Content-Type", "application/json")
        # Loopback traffic must not be routed through an environment proxy.
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        try:
            with opener.open(request, timeout=30) as response:
                return response.status, json.loads(response.read())
        except urllib.error.HTTPError as problem:
            return problem.code, json.loads(problem.read() or b"{}")

    def admin(self, action, body=None):
        status, result = self.request("/admin/" + action, body)
        if status != 200:
            raise Invalid(result.get("error", {}).get("message", f"HTTP {status}"))
        return result


def admin_client(args):
    token_file = Path(args.home) / "admin-token"
    if not token_file.is_file():
        raise Invalid(f"no admin token in {args.home}; start `python3 -m tsstudio dev` first")
    return Client(args.url, token_file.read_text(encoding="utf-8").strip())


def dev(args):
    from .engine import binary_path
    from .gateway import Platform, Server

    if not Path(binary_path()).is_file():
        raise Invalid(f"runtime not built at {binary_path()}; run `cargo build --locked -p temporal-service-local`")
    platform = Platform(args.home)
    try:
        for name in args.template or []:
            platform.metadata.deploy(template(name))
        if args.template and not platform.metadata.tenants():
            for tenant in ("acme", "orbit"):
                platform.metadata.put_tenant(tenant, 50)
        with Server(platform, args.port) as server:
            print(f"Studio    http://127.0.0.1:{server.server_port}/#token={platform.admin_token}")
            print(f"Data      {Path(args.home).resolve()}")
            print("The link contains the admin token. Ctrl+C stops the server.", flush=True)
            signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))
            try:
                server.serve_forever()
            except KeyboardInterrupt:
                pass
    finally:
        platform.close()


def main(argv=None):
    parser = argparse.ArgumentParser(prog="tsstudio", description=__doc__.splitlines()[0])
    parser.add_argument("--home", default=str(default_home()), help="data directory (default: ~/.tsstudio)")
    parser.add_argument("--url", default="http://127.0.0.1:8787")
    commands = parser.add_subparsers(dest="command", required=True)

    serve = commands.add_parser("dev", help="start the engine, gateway and Studio")
    serve.add_argument("--port", type=int, default=8787)
    serve.add_argument("--template", action="append", help="deploy a template at start (repeatable)")

    init = commands.add_parser("init", help="write a template definition to edit")
    init.add_argument("template")
    init.add_argument("--out")

    deploy = commands.add_parser("deploy", help="deploy a .json definition or a .py service")
    deploy.add_argument("source")
    deploy.add_argument("--allow-breaking", action="store_true", help="deploy changes that break callers")

    plan = commands.add_parser("plan", help="show what deploying a definition would change")
    plan.add_argument("source")

    token = commands.add_parser("management-token", help="issue a token for the management API")
    token.add_argument("name")
    token.add_argument("--role", choices=("viewer", "operator"), default="viewer")

    mcp = commands.add_parser("mcp", help="serve the developer tools to an MCP client over stdio")
    mcp.add_argument("--allow-write", action="store_true", help="also offer the tools that change things")
    mcp.add_argument("--tenant", action="store_true",
                     help="serve one tenant, using the API key in TSSTUDIO_KEY instead of the admin token")

    tenant = commands.add_parser("tenant", help="create a tenant or change its rate limit")
    tenant.add_argument("id")
    tenant.add_argument("--rps", type=int, help="requests per second; omitted keeps the current limit")

    key = commands.add_parser("key", help="issue an API key for a tenant")
    key.add_argument("tenant")

    call = commands.add_parser("call", help="call a route with a tenant API key")
    call.add_argument("path", help="SERVICE/ROUTE, for example inventory/reserve")
    call.add_argument("body", help="JSON object")
    call.add_argument("--key", default=os.environ.get("TSSTUDIO_KEY"), help="or set TSSTUDIO_KEY")

    commands.add_parser("logs", help="show recent requests")
    args = parser.parse_args(argv)

    try:
        if args.command == "dev":
            dev(args)
        elif args.command == "init":
            definition = template(args.template)
            out = Path(args.out or f"{definition['name']}.json")
            with out.open("x", encoding="utf-8") as handle:
                json.dump(definition, handle, indent=2)
                handle.write("\n")
            print(f"Wrote {out}")
        elif args.command == "deploy":
            definition = load_definition(args.source)
            body = {"definition": definition, "allow_breaking": args.allow_breaking}
            version = admin_client(args).admin("deploy", body)["version"]
            print(f"{definition['name']} version {version} is active")
        elif args.command == "plan":
            result = admin_client(args).admin("plan", {"definition": load_definition(args.source)})
            print(f"{result['service']} against version {result['base_version']}: {result['verdict']}")
            for change in result["changes"]:
                print(f"  {change['level']}: {change['text']}")
        elif args.command == "management-token":
            status, result = admin_client(args).request("/manage/v1/tokens", {"name": args.name, "role": args.role})
            if status != 201:
                raise Invalid(result.get("error", {}).get("message", f"HTTP {status}"))
            print(f"{args.role} token {args.name}, shown once: {result['secret']}")
        elif args.command == "mcp":
            from .mcp import serve as serve_mcp
            if args.tenant and not os.environ.get("TSSTUDIO_KEY"):
                raise Invalid("set TSSTUDIO_KEY to the tenant's API key")
            client = Client(args.url, os.environ["TSSTUDIO_KEY"]) if args.tenant else admin_client(args)
            serve_mcp(client, args.allow_write, tenant=args.tenant)
        elif args.command == "tenant":
            admin_client(args).admin("tenants", {"id": args.id, "rps": args.rps})
            limit = "rate limit unchanged" if args.rps is None else f"{args.rps} requests per second"
            print(f"Tenant {args.id}: {limit}")
        elif args.command == "key":
            print(admin_client(args).admin("keys", {"tenant": args.tenant})["secret"])
            print("Shown once. Store it now.", file=sys.stderr)
        elif args.command == "call":
            if not args.key:
                raise Invalid("pass --key or set TSSTUDIO_KEY")
            status, result = Client(args.url, args.key).request("/v1/" + args.path.lstrip("/"), json.loads(args.body))
            print(status, json.dumps(result))
            return 0 if status < 400 else 1
        elif args.command == "logs":
            for row in reversed(admin_client(args).admin("logs")["rows"]):
                print(f"{row['status']} {row['service']}{row['route']} tenant={row['tenant']} key={row['key']} "
                      f"request_id={row['request_id']} {row['latency_us'] / 1000:.2f}ms"
                      f"{' replay' if row['duplicate'] else ''}")
    except (Invalid, FileExistsError, FileNotFoundError, json.JSONDecodeError, urllib.error.URLError) as problem:
        print(f"error: {problem}", file=sys.stderr)
        return 1
    return 0
