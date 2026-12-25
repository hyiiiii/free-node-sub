#!/usr/bin/env python3
"""Fetch public free-node subscriptions, keep only nodes that pass a live
delay test through Mihomo, and write a Shadowrocket subscription file.

Sources are public lists that their maintainers publish for free use.
The aggregator project (wzdnzd/aggregator, Apache-2.0) is used as a
library for parsing subscriptions and converting formats; it is cloned
next to this repo by the workflow (vendor/aggregator) or pointed to by
AGGREGATOR_DIR for local runs.
"""
import base64
import json
import os
import statistics
import subprocess
import sys
import time
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
AGG = os.environ.get("AGGREGATOR_DIR") or os.path.join(ROOT, "vendor", "aggregator")
sys.path.insert(0, os.path.join(AGG, "subscribe"))

import yaml  # noqa: E402
import clash  # noqa: E402
import executable  # noqa: E402
import pipeline  # noqa: E402
import workflow  # noqa: E402
from config.models import NodeInput  # noqa: E402
from workflow import TaskConfig  # noqa: E402

SOURCES = [
    ("dabao-public", "https://raw.githubusercontent.com/DaBao-Lee/V2RayN-NodeShare/main/base64"),
    ("komeiji-public", "https://raw.githubusercontent.com/Komeiji6/Clash-config/nodes/proxies.yaml"),
    ("ermaozi-public", "https://raw.githubusercontent.com/ermaozi/get_subscribe/main/subscribe/clash.yml"),
    ("nomorewalls-public", "https://raw.githubusercontent.com/peasoft/NoMoreWalls/master/list.meta.yml"),
    ("pawdroid-public", "https://raw.githubusercontent.com/Pawdroid/Free-servers/main/sub"),
]

TEST_URL = "https://www.google.com/favicon.ico"
TIMEOUT_MS = 6000
CONCURRENCY = 32


def fetch_proxies(sub_bin):
    tasks = [
        TaskConfig(name=name, nodes=NodeInput(subscribe=url), bin_name=sub_bin,
                   special_protocols=True)
        for name, url in SOURCES
    ]
    import utils
    results = utils.multi_process_run(func=workflow.executewrapper, tasks=tasks)
    proxies = []
    for data in results or []:
        if data and len(data) > 1 and data[1]:
            proxies.extend(data[1])
    return proxies


def delay_test(proxies, clash_bin):
    workspace = os.path.join(AGG, "clash")
    proxies = clash.generate_config(workspace, list(proxies), "config.yaml")
    binpath = os.path.join(workspace, clash_bin)
    os.chmod(binpath, 0o755)
    proc = subprocess.Popen(
        [binpath, "-d", workspace, "-f", os.path.join(workspace, "config.yaml")],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )

    def test(p):
        name = urllib.parse.quote(str(p.get("name", "")), safe="")
        url = (f"http://127.0.0.1:9090/proxies/{name}/delay"
               f"?timeout={TIMEOUT_MS}&url=" + urllib.parse.quote(TEST_URL, safe=""))
        try:
            body = urllib.request.urlopen(url, timeout=TIMEOUT_MS / 1000 + 4).read().decode()
            return p, json.loads(body).get("delay")
        except Exception:
            return p, None

    try:
        time.sleep(4)
        with ThreadPoolExecutor(max_workers=CONCURRENCY) as ex:
            results = list(ex.map(test, proxies))
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except Exception:
            proc.kill()
    alive = [(p, d) for p, d in results if d]
    alive.sort(key=lambda x: x[1])
    return proxies, alive


def main():
    clash_bin, sub_bin = executable.which_bin()
    proxies = fetch_proxies(sub_bin)
    print(f"fetched proxies: {len(proxies)}")
    if not proxies:
        print("no proxies fetched; keeping previous subscription")
        return 0

    tested, alive = delay_test(proxies, clash_bin)
    print(f"tested: {len(tested)} alive: {len(alive)}")
    if not alive:
        print("no alive nodes; keeping previous subscription")
        return 0

    delays = [d for _, d in alive]
    print(f"delay ms min={delays[0]} median={statistics.median(delays)} max={delays[-1]}")
    def plain(obj):
        if isinstance(obj, dict):
            return {str(k): plain(v) for k, v in obj.items()}
        if isinstance(obj, list):
            return [plain(v) for v in obj]
        if isinstance(obj, str):
            return str(obj)
        return obj

    alive_proxies = [plain(p) for p, _ in alive]
    for p in alive_proxies:
        p.pop("sub", None)
        p.pop("liveness", None)

    # Shadowrocket subscription: base64 of share links (mixed target
    # keeps vless/vmess/ss; the v2ray target drops non-vmess nodes).
    links = pipeline.convert_proxies(
        proxies=list(alive_proxies), subconverter_bin=sub_bin,
        workspace=os.path.join(AGG, "subconverter"),
        source_file="alive.yaml", dest_file="alive-mixed.txt",
        artifact="convert_mixed_alive", target="mixed",
        emoji=True, list_only=True,
    )
    lines = [l for l in (links or "").splitlines() if "://" in l]
    print(f"share links: {len(lines)}")
    if not lines:
        print("conversion produced no links; keeping previous subscription")
        return 0

    sub_b64 = base64.b64encode("\n".join(lines).encode()).decode()
    with open(os.path.join(ROOT, "subscription.txt"), "w", encoding="utf8") as f:
        f.write(sub_b64 + "\n")

    full = {
        "mixed-port": 7890, "allow-lan": False, "mode": "Rule", "log-level": "info",
        "proxies": alive_proxies,
        "proxy-groups": [
            {"name": "🚀 节点选择", "type": "select",
             "proxies": ["♻️ 自动选择"] + [p["name"] for p in alive_proxies]},
            {"name": "♻️ 自动选择", "type": "url-test", "url": TEST_URL,
             "interval": 300, "tolerance": 100,
             "proxies": [p["name"] for p in alive_proxies]},
        ],
        "rules": ["MATCH,🚀 节点选择"],
    }
    with open(os.path.join(ROOT, "clash.yaml"), "w", encoding="utf8") as f:
        yaml.safe_dump(full, f, allow_unicode=True, sort_keys=False)

    meta = {
        "updated_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "tested": len(tested), "alive": len(alive),
        "delay_ms": {"min": delays[0], "median": statistics.median(delays), "max": delays[-1]},
        "nodes": [{"name": p["name"], "type": p.get("type"), "delay_ms": d} for p, d in alive],
    }
    with open(os.path.join(ROOT, "status.json"), "w", encoding="utf8") as f:
        json.dump(meta, f, ensure_ascii=False, indent=2)
    print("wrote subscription.txt, clash.yaml, status.json")
    return 0


if __name__ == "__main__":
    sys.exit(main())
