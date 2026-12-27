# Exposing the ingress

Slack, Linear, GitHub and most webhook senders push events: their servers send an HTTPS
request to a URL you register. That URL must be reachable from the public
internet. `ofrd`'s ingress listener (`ingress_listen`) usually binds to
`127.0.0.1`, so on a laptop behind a router nothing outside can reach it.

ofr needs only to be told its public address, `ingress_url` in
[ofrd.toml](ofrd.md#webhook-ingress). How that address reaches the listener is a
deployment choice outside ofr:

- **On a server:** point a domain at the machine and put a reverse proxy with TLS
  (Caddy, nginx, a cloud load balancer) in front of `ingress_listen`.
- **On a laptop:** run a tunnel. It gives you a public HTTPS address and forwards
  each request to the listener.

`GET /v1/system` reports `ingressLocalOnly: true` while `ingress_url` still names
this machine; the control centre shows the same warning.

## Turn the ingress on

```toml
# ofrd.toml
ingress_listen = "127.0.0.1:8088"
ingress_url = "https://<public address>"   # from the tunnel or your domain
```

Restart `ofrd` after changing it. Senders then use
`<ingress_url>/hooks/<factory>/...`; see [Automations](automations.md#receiving-deliveries)
[Slack](slack.md) and [Linear](linear.md).

## Quick setup

`scripts/ofr-tunnel` starts a tunnel with whichever of `cloudflared`, `ngrok` or
`tailscale` is installed, waits for its public address and, with `--apply`, writes
`ingress_listen` and `ingress_url` into `ofrd.toml`:

```sh
scripts/ofr-tunnel start --apply          # or: start cloudflared|ngrok|tailscale
# ofrd-service restart, then register <ingress_url>/hooks/<factory>/... with the sender
scripts/ofr-tunnel status
scripts/ofr-tunnel stop
```

The tunnel runs in the background and logs to `~/.local/state/ofr/tunnel.log`.
`OFRD_CONFIG` names another config file.

## Tunnels

Each of these forwards a public HTTPS address to `http://127.0.0.1:8088`. Keep the
tunnel running while you want events to arrive.

| Tunnel | Command | Address |
| --- | --- | --- |
| [cloudflared](https://developers.cloudflare.com/cloudflare-one/connections/connect-networks/) quick tunnel | `cloudflared tunnel --url http://127.0.0.1:8088` | A random `https://*.trycloudflare.com`, new on every start |
| cloudflared named tunnel | `cloudflared tunnel run --url http://127.0.0.1:8088 <tunnel>` | A hostname on your own Cloudflare domain, stable |
| [ngrok](https://ngrok.com/docs/agent/cli/) | `ngrok http 8088`, or `ngrok http --url=<your domain> 8088` | A random address, or the free static domain from your ngrok dashboard |
| [Tailscale Funnel](https://tailscale.com/kb/1223/funnel) | `tailscale funnel 8088` | `https://<machine>.<tailnet>.ts.net`, stable |

Prefer an address that stays the same. With a quick tunnel, every restart changes
the address, so you must update `ingress_url`, restart `ofrd`, and change the URL
registered in Slack, Linear and GitHub each time.

## Security

- Anyone who learns the address can send requests to it. `ofrd` authenticates
  every delivery before reading it (signatures or tokens), answers 404 for
  unknown webhooks, and refuses bodies over 256 KB. See
  [SECURITY.md](../SECURITY.md).
- Expose only the ingress listener. Never tunnel the `/v1` API port
  (`api_listen`): it controls `ofrd`.
