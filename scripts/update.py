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
    ("leilao-verified", "https://raw.githubusercontent.com/LeilaoMi/AutoMergePublicNodes-Optimized/main/output/verified.yaml"),
    ("leilao-global", "https://raw.githubusercontent.com/LeilaoMi/AutoMergePublicNodes-Optimized/main/output/global.yaml"),
    ("ripaojiedian-public", "https://raw.githubusercontent.com/ripaojiedian/freenode/main/clash"),
    ("tssf-public", "https://raw.githubusercontent.com/ts-sf/fly/main/clash"),
    ("eternity-public", "https://raw.githubusercontent.com/mahdibland/V2RayAggregator/master/Eternity.yml"),
    ("shaoyou-public", "https://raw.githubusercontent.com/shaoyouvip/free/main/all.yaml"),
    ("v2rayfree-public", "https://raw.githubusercontent.com/free-nodes/v2rayfree/main/sub"),
    ("zhuhai-public", "https://raw.githubusercontent.com/zhuhaiuk/free-nodes/main/clash_config.yaml"),
    ("free18-public", "https://raw.githubusercontent.com/free18/v2ray/main/c.yaml"),
    ("learnhard-public", "https://raw.githubusercontent.com/vxiaov/free_proxies/main/clash/clash.provider.yaml"),
]

TEST_URL = "https://www.google.com/favicon.ico"
TIMEOUT_MS = 6000
CONCURRENCY = 64
# Purity stage: exit-IP check through the fastest alive nodes.
# Runs only in GitHub Actions (or PURITY_CHECK=1) so local runs never
# connect through nodes.
PURITY_MAX_CANDIDATES = 250
PURITY_MAX_DELAY_MS = 6000


def plain(obj):
    if isinstance(obj, dict):
        return {str(k): plain(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [plain(v) for v in obj]
    if isinstance(obj, str):
        return str(obj)
    return obj


HOSTING_KEYWORDS = (
    "datacamp", "gthost", "tempest", "hosting", "cloud", "vps", "server",
    "datacenter", "data center", "hetzner", "ovh", "digitalocean", "linode",
    "vultr", "amazon", "azure", "oracle", "alibaba", "tencent", "m247",
    "path network", "cogent", "choopa", "quadranet", "psychz", "colocrossing",
    "buyvm", "frantech", "racknerd", "hostinger", "contabo", "netcup",
    "ntt data", "deep-blue", "greenhost", "gsl networks", "ipxo", "netactuate", "hivelocity", "oneprovider", "zont", "leaseweb", "worldstream", "servers.com", "aeza", "pq.hosting",
)
RESIDENTIAL_KEYWORDS = (
    "fiber", "fibre", "telecom", "broadband", "cable", "communications",
    "rcn", "comcast", "charter", "spectrum", "verizon", "at&t", "cox",
    "chunghwa", "hinet", "kddi", "ntt docomo", "softbank", "sk broadband",
    "kt corporation", "lg uplus", "deutsche telekom", "vodafone", "orange",
    "telefonica", "movistar", "claro", "telcel", "totalplay", "megacable",
    "rogers", "bell canada", "telus", "shaw", "optus", "telstra", "tpg",
    "singtel", "starhub", "myrepublic", "true internet", "ais fibre",
)


def score_purity(info):
    """Tier exit IPs. ip-api flags alone mislabel some hosting ranges as
    clean (e.g. Datacamp/GTHost), so ISP/org keywords override them:
    known hosting companies demote to C/D, known residential ISPs boost."""
    hosting = bool(info.get("hosting"))
    proxy = bool(info.get("proxy"))
    mobile = bool(info.get("mobile"))
    text = " ".join(str(info.get(k) or "") for k in ("isp", "org", "as")).lower()
    if any(k in text for k in HOSTING_KEYWORDS):
        hosting = True
    residential = any(k in text for k in RESIDENTIAL_KEYWORDS)
    if residential and not hosting and not proxy:
        return "A", 98
    if mobile and not hosting and not proxy:
        return "A", 95
    if residential and not hosting and proxy:
        return "B", 75
    if not hosting and not proxy:
        return "B", 70
    if not hosting and proxy:
        return "B", 55
    if hosting and not proxy:
        return "C", 35
    return "D", 10


EDU_KEYWORDS = (
    "university", "college", "education", "research network", "nren",
    "dfn", "switch", "janet", "geant", "internet2", "cernet", "amres",
    "uran", "kren", "renater", "surfnet", "belnet", "cesnet", "psnc",
    "seoul national", "mit ", "massachusetts institute",
)


def rare_type(info):
    """Starlink only by ASN (AS14593), education by ISP/org identity."""
    asn_text = str(info.get("asn") or "")
    if "14593" in asn_text:
        return "starlink"
    text = " ".join(str(info.get(k) or "") for k in ("isp", "org", "asn")).lower()
    if any(k in text for k in EDU_KEYWORDS):
        return "edu"
    return None


def server_asn_tags(candidates):
    """Offline ip2asn lookup of candidate server IPs (Actions only).
    Returns {proxy_name: 'starlink'|'edu'} for pre-filter priority."""
    import bisect
    import gzip
    import ipaddress
    import socket
    try:
        raw = urllib.request.urlopen(
            "https://iptoasn.com/data/ip2asn-v4.tsv.gz", timeout=60).read()
        rows = []
        for line in gzip.decompress(raw).decode(errors="replace").splitlines():
            parts = line.split("\t")
            if len(parts) < 5 or parts[2] == "0":
                continue
            rows.append((int(ipaddress.IPv4Address(parts[0])),
                         int(ipaddress.IPv4Address(parts[1])),
                         parts[2], parts[4].lower()))
        rows.sort()
        starts = [r[0] for r in rows]
    except Exception as e:
        print(f"ip2asn download failed, skipping pre-filter: {e}")
        return {}
    socket.setdefaulttimeout(3)
    def resolve(p):
        try:
            return p, socket.gethostbyname(str(p.get("server")))
        except Exception:
            return p, None
    tags = {}
    with ThreadPoolExecutor(max_workers=48) as ex:
        resolved = list(ex.map(resolve, [p for p, _ in candidates]))
    for p, ip in resolved:
        if not ip:
            continue
        try:
            n = int(ipaddress.IPv4Address(ip))
        except Exception:
            continue
        i = bisect.bisect_right(starts, n) - 1
        if i < 0 or n > rows[i][1]:
            continue
        asn, org = rows[i][2], rows[i][3]
        if asn == "14593":
            tags[p["name"]] = "starlink"
        elif any(k in org for k in EDU_KEYWORDS):
            tags[p["name"]] = "edu"
    print(f"ip2asn pre-filter tags: {len(tags)}")
    return tags


def purity_check(alive, clash_bin):
    """Connect through each candidate node and record its exit IP info.
    Returns {proxy_name: {tier, score, exit_ip, country, isp, ...}}."""
    import tempfile
    candidates = [(plain(p), d) for p, d in alive if d <= PURITY_MAX_DELAY_MS]
    # Residential exits are rarely the fastest; check name-hinted
    # native/residential nodes first, then by delay. One per server.
    hints = ("非代理", "原生", "住宅", "家宽", "residential", "native")
    asn_tags = server_asn_tags(candidates)
    def priority(x):
        tag = asn_tags.get(x[0]["name"])
        if tag == "starlink":
            return (0, x[1])
        if tag == "edu":
            return (1, x[1])
        if any(h in str(x[0].get("name", "")).lower() for h in hints):
            return (2, x[1])
        return (3, x[1])
    candidates.sort(key=priority)
    seen, unique = set(), []
    for p, d in candidates:
        key = (str(p.get("server")), str(p.get("port")))
        if key in seen:
            continue
        seen.add(key)
        unique.append((p, d))
    candidates = unique[:PURITY_MAX_CANDIDATES]
    if not candidates:
        return {}
    for p, _ in candidates:
        p.pop("sub", None)
        p.pop("liveness", None)
    config = {
        "mixed-port": 17890, "allow-lan": False, "mode": "rule",
        "log-level": "error", "external-controller": "127.0.0.1:19090",
        "proxies": [p for p, _ in candidates],
        "proxy-groups": [{"name": "PURITY", "type": "select",
                          "proxies": [p["name"] for p, _ in candidates]}],
        "rules": ["MATCH,PURITY"],
    }
    tmp = tempfile.mkdtemp(prefix="purity-")
    cfg_path = os.path.join(tmp, "config.yaml")
    with open(cfg_path, "w", encoding="utf8") as f:
        yaml.safe_dump(config, f, allow_unicode=True, sort_keys=False)
    binpath = os.path.join(AGG, "clash", clash_bin)
    os.chmod(binpath, 0o755)
    proc = subprocess.Popen([binpath, "-d", tmp, "-f", cfg_path],
                            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    opener = urllib.request.build_opener(
        urllib.request.ProxyHandler({"http": "http://127.0.0.1:17890",
                                     "https": "http://127.0.0.1:17890"}))
    fields = "status,countryCode,country,isp,org,as,hosting,proxy,mobile,query"
    results = {}
    try:
        time.sleep(3)
        last_call = 0.0
        for p, delay in candidates:
            try:
                req = urllib.request.Request(
                    "http://127.0.0.1:19090/proxies/PURITY",
                    data=json.dumps({"name": p["name"]}).encode(),
                    headers={"Content-Type": "application/json"}, method="PUT")
                urllib.request.urlopen(req, timeout=5).read()
                # ip-api free tier: 45 requests/minute
                wait = 1.4 - (time.time() - last_call)
                if wait > 0:
                    time.sleep(wait)
                last_call = time.time()
                body = opener.open(f"http://ip-api.com/json/?fields={fields}",
                                   timeout=10).read().decode()
                info = json.loads(body)
                if info.get("status") != "success":
                    continue
                tier, score = score_purity(info)
                results[p["name"]] = {
                    "tier": tier, "score": score, "delay_ms": delay,
                    "rare_type": rare_type({
                        "isp": info.get("isp"), "org": info.get("org"),
                        "asn": info.get("as")}),
                    "exit_ip": info.get("query"),
                    "country_code": info.get("countryCode"),
                    "country": info.get("country"),
                    "isp": info.get("isp"), "org": info.get("org"),
                    "asn": info.get("as"),
                    "hosting": bool(info.get("hosting")),
                    "proxy": bool(info.get("proxy")),
                    "mobile": bool(info.get("mobile")),
                }
            except Exception as e:
                print(f"purity check failed for {p['name']}: {e}")
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except Exception:
            proc.kill()
    return results


def manual_link(p):
    t = str(p.get("type", "")).lower()
    server, port = p.get("server"), p.get("port")
    if not server or not port:
        return None
    name = urllib.parse.quote(str(p.get("name", "")), safe="")
    user = urllib.parse.quote(str(p.get("username", "")), safe="")
    pwd = urllib.parse.quote(str(p.get("password", "")), safe="")
    auth = f"{user}:{pwd}@" if user or pwd else ""
    if t == "http":
        scheme = "https" if p.get("tls") else "http"
        return f"{scheme}://{auth}{server}:{port}#{name}"
    if t in ("socks5", "socks"):
        return f"socks://{auth}{server}:{port}#{name}"
    if t == "anytls":
        params = {}
        if p.get("sni"):
            params["sni"] = p["sni"]
        if p.get("skip-cert-verify"):
            params["insecure"] = "1"
        if p.get("alpn"):
            alpn = p["alpn"]
            params["alpn"] = ",".join(alpn) if isinstance(alpn, list) else str(alpn)
        q = ("?" + urllib.parse.urlencode(params)) if params else ""
        return f"anytls://{pwd}@{server}:{port}{q}#{name}"
    return None


def write_subscription(proxies, sub_bin, filename, artifact):
    links = pipeline.convert_proxies(
        proxies=list(proxies), subconverter_bin=sub_bin,
        workspace=os.path.join(AGG, "subconverter"),
        source_file=f"{artifact}.yaml", dest_file=f"{artifact}-mixed.txt",
        artifact=f"convert_{artifact}", target="mixed",
        emoji=True, list_only=True,
    )
    lines = [l for l in (links or "").splitlines() if "://" in l]
    # Subconverter drops http/anytls/socks nodes; build those links by hand
    # (Shadowrocket supports all three) so clean residential exits in
    # those protocols are not lost.
    for p in proxies:
        link = manual_link(p)
        if link:
            lines.append(link)
    if not lines:
        return 0
    sub_b64 = base64.b64encode("\n".join(lines).encode()).decode()
    with open(os.path.join(ROOT, filename), "w", encoding="utf8") as f:
        f.write(sub_b64 + "\n")
    return len(lines)


def self_commit():
    """In GitHub Actions, commit all outputs (incl. purity files the
    workflow's own commit step does not know about)."""
    if os.environ.get("GITHUB_ACTIONS") != "true":
        return
    files = ["subscription.txt", "clash.yaml", "status.json",
             "subscription-clean.txt", "subscription-clean-plus.txt", "subscription-rare.txt",
             "purity.json", "README.md"]
    files = [f for f in files if os.path.exists(os.path.join(ROOT, f))]
    def git(*args):
        return subprocess.run(["git", "-C", ROOT, *args],
                              capture_output=True, text=True)
    git("config", "user.name", "github-actions[bot]")
    git("config", "user.email", "41898282+github-actions[bot]@users.noreply.github.com")
    git("add", *files)
    if git("diff", "--cached", "--quiet").returncode == 0:
        print("self-commit: no changes")
        return
    stamp = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    git("commit", "-m", f"chore: refresh alive nodes {stamp}")
    push = git("push", "origin", "HEAD:main")
    print("self-commit push:", push.returncode, push.stderr.strip()[-300:])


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

    purity = {}
    if os.environ.get("GITHUB_ACTIONS") == "true" or os.environ.get("PURITY_CHECK") == "1":
        try:
            purity = purity_check(alive, clash_bin)
        except Exception as e:
            print(f"purity stage failed, continuing without it: {e}")
        tiers = {}
        for info in purity.values():
            tiers[info["tier"]] = tiers.get(info["tier"], 0) + 1
        print(f"purity checked: {len(purity)} tiers: {tiers}")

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

    # Clean subscription: A-tier exits (non-datacenter, unflagged),
    # falling back to B-tier if A is too small. One node per exit IP.
    clean_count = 0
    if purity:
        by_name = {p["name"]: p for p in alive_proxies}
        ranked = sorted(purity.items(),
                        key=lambda kv: (-kv[1]["score"], kv[1]["delay_ms"]))
        clean, seen_ips = [], set()
        for name, info in ranked:
            if info["tier"] != "A" or info["exit_ip"] in seen_ips:
                continue
            seen_ips.add(info["exit_ip"])
            node = dict(by_name[name])
            node["name"] = f"[A纯净|{info['country_code']}] {name}"
            clean.append(node)
        if len(clean) == 0:
            for name, info in ranked:
                if info["tier"] != "B" or info["exit_ip"] in seen_ips:
                    continue
                seen_ips.add(info["exit_ip"])
                node = dict(by_name[name])
                node["name"] = f"[B较净|{info['country_code']}] {name}"
                clean.append(node)
        if clean:
            clean_count = write_subscription(
                clean, sub_bin, "subscription-clean.txt", "clean")
            print(f"clean nodes: {len(clean)} share links: {clean_count}")
        plus, seen_plus = [], set()
        for name, info in ranked:
            if info["score"] < 70 or info["exit_ip"] in seen_plus:
                continue
            seen_plus.add(info["exit_ip"])
            node = dict(by_name[name])
            node["name"] = f"[{info['tier']}净|{info['country_code']}] {name}"
            plus.append(node)
        if plus:
            n = write_subscription(plus, sub_bin,
                                   "subscription-clean-plus.txt", "subscription-rare.txt", "cleanplus")
            print(f"clean-plus nodes: {len(plus)} share links: {n}")
        rare, seen_rare = [], set()
        for name, info in ranked:
            if not info.get("rare_type") or info["exit_ip"] in seen_rare:
                continue
            seen_rare.add(info["exit_ip"])
            node = dict(by_name[name])
            label = "星链" if info["rare_type"] == "starlink" else "教育"
            node["name"] = f"[{label}|{info['country_code']}] {name}"
            rare.append(node)
        if rare:
            n = write_subscription(rare, sub_bin,
                                   "subscription-rare.txt", "rare")
            print(f"rare nodes: {len(rare)} share links: {n}")
        with open(os.path.join(ROOT, "purity.json"), "w", encoding="utf8") as f:
            json.dump({
                "updated_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                "checked": len(purity),
                "tiers": {t: sum(1 for i in purity.values() if i["tier"] == t)
                          for t in "ABCD"},
                "clean_links": clean_count,
                "nodes": [{"name": n, **i} for n, i in ranked],
            }, f, ensure_ascii=False, indent=2)

    meta = {
        "updated_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "tested": len(tested), "alive": len(alive),
        "delay_ms": {"min": delays[0], "median": statistics.median(delays), "max": delays[-1]},
        "purity_checked": len(purity), "clean_links": clean_count,
        "nodes": [{"name": p["name"], "type": p.get("type"), "delay_ms": d,
                   "purity_tier": purity.get(p["name"], {}).get("tier")}
                  for p, d in alive],
    }
    with open(os.path.join(ROOT, "status.json"), "w", encoding="utf8") as f:
        json.dump(meta, f, ensure_ascii=False, indent=2)
    print("wrote subscription.txt, clash.yaml, status.json")
    self_commit()
    return 0


if __name__ == "__main__":
    sys.exit(main())
