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
