# Relay

The relay is the third connectivity tier, for nodes that cannot accept inbound
connections (double NAT, Cloud Shell, hotel wifi). Nodes dial **out** over
WebSocket; the relay pairs them (`{"t":"paired"}`) and forwards opaque binary
frames. Multiplexing, TLS, and identity checks stay end-to-end between nodes.

## Running one

```sh
weave relay --port 8795        # or: weave-relay --port 8795
```

Then create tokens that point at it:

```sh
weave init --name mycluster --relay https://relay.example.com
# or for an existing cluster: set relay_url in ~/.weave/config.json, then
weave token                    # token now carries the relay URL
```

There is also a Cloudflare Worker implementation under `relay/` for a
zero-server option.

## Paths

- `GET /v1/ws?cluster=&node=&auth=&want=&role=` — node pairing (`role=node`)
  and head proxy registration (`role=proxy`).
- `/c/<cluster>/...` — plain-HTTPS proxy to the head (dashboard + enrollment
  from networks that can't reach the head). Needs the head online with
  `RunRelayProxy` active (automatic when `relay_url` is set).

## Trust model — read this

- **Peer traffic: opaque to the relay.** Frames are the nodes' own mTLS
  bytes; a relay operator sees sizes and timing, not content. Relay auth uses
  a one-way hash of the join secret, so a compromised relay can't enroll
  itself.
- **Head-proxy traffic: visible to the relay.** Dashboard/API bodies travel
  base64'd but **not** end-to-end encrypted through `/c/<cluster>/...` —
  including the admin bearer token. Treat the relay operator as someone you
  hand your admin session to.
- Practical rule: public relays are fine for joining workers; use a relay you
  run (`weave relay` is one command) for dashboard access or anything
  sensitive.
