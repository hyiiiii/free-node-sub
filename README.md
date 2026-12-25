# free-node-sub

Personal free-node subscription that refreshes itself every 6 hours via
GitHub Actions: fetch public free-node lists, live-test every node
through Mihomo, drop the dead ones, and commit the survivors.

- `subscription.txt` — Shadowrocket / v2rayNG subscription (base64 share links)
- `clash.yaml` — ready-to-import Clash/Mihomo config with auto url-test group
- `status.json` — last run time, tested/alive counts, per-node delay

Shadowrocket subscription URL :

    https://raw.githubusercontent.com/hyiiiii/free-node-sub/main/subscription.txt

Nodes come from public lists published for free use and are tested from
GitHub's runners, so delays are indicative only. Free nodes are short
lived and untrusted: use as a backup, never for banking or main accounts.

- `subscription-clean.txt` — purity-filtered subscription: only nodes
  whose exit IP is non-datacenter and not flagged as proxy/VPN
  (A-tier; B-tier fallback). Exit IPs are checked through the node
  itself via ip-api flags (hosting/proxy/mobile) on every run.
- `purity.json` — per-node exit IP, ISP, flags and purity tier.
