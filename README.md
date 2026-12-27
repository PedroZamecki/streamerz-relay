# streamerz-relay

The Kick webhook relay for [Streamerz](https://github.com/PedroZamecki/streamerz), in Rust.

Kick sends follows, subscriptions, gifts and the rest as signed webhooks, which need a public HTTPS
address. This relay is that address. It checks each webhook, keeps it for a day and passes it to your
desktop over a WebSocket. The desktop checks Kick's signature again, so the relay can't make events up.

It speaks the same protocol as the Node relay in `streamerz-web/vps-relay` and reads the same data
folder, so Streamerz needs no change and a running relay can be swapped in place.

- One static binary of under 4 MB, with no runtime to install.
- 2.5 MB of RAM when idle, about 3.5 MB with 100 desktops connected and 9 MB with 1,000.
- Under 6% of one core at 100 webhooks a second, and over 4,000 a second on one thread with
  nothing lost.
- Restarts in a fraction of a second. Events kept before a restart are replayed from where each
  desktop stopped.

## Run it on a free server

What it needs is tiny. Any of these works, at no cost:

| Where | What you get free | Notes |
| --- | --- | --- |
| [Oracle Cloud Always Free](https://docs.oracle.com/en-us/iaas/Content/FreeTier/resourceref.htm) | Ampere A1 (Arm) and AMD micro VMs, 10 TB of traffic a month | Best fit. Oracle reclaims Always Free VMs that stay idle for 7 days (95th percentile CPU under 20%), and a relay is idle by nature. Upgrading the account to Pay As You Go is the usual way around it: Always Free resources stay free, and a budget alert at US$1 warns you of any charge. Check the console for the current A1 allowance: it has been [reported cut in half](https://linuxiac.com/?p=214114). |
| [Google Cloud free tier](https://docs.cloud.google.com/free) | One e2-micro in us-west1, us-central1 or us-east1 | 1 GB of outbound traffic a month. That's enough for webhooks to a few desktops, not for many. |
| Your own machine or a Raspberry Pi | Free if you already have it | Use Cloudflare Tunnel (below), so no port is opened at home. |

In front of the relay, use **Cloudflare** (free plan): the domain's DNS, TLS and DDoS protection.
[Cloudflare Tunnel](https://developers.cloudflare.com/cloudflare-one/faq/cloudflare-tunnels-faq/)
supports WebSockets and needs no open port at all. Use one of the two ways in step 3.

### 1. Create the server (Oracle)

1. Sign up at cloud.oracle.com (a card is asked for verification, nothing is charged), then
   upgrade to Pay As You Go (see the note above) and set a budget alert.
2. Compute, Instances, Create instance: image **Ubuntu 24.04**, shape **VM.Standard.A1.Flex**
   (1 OCPU and 6 GB is plenty) or **VM.Standard.E2.1.Micro**. Add your SSH public key.
3. Optional: under Advanced, Initialization script, paste [`deploy/cloud-init.yaml`](deploy/cloud-init.yaml)
   with your domain, and step 3 runs by itself on the first boot.
4. With Caddy (step 3a), open the ports in Networking, Virtual cloud network, Security list:
   ingress TCP 80 and 443 from `0.0.0.0/0`. The installer opens Oracle's own iptables rules too.

### 2. Point the name at it

In Cloudflare, DNS: an `A` record for `acc` (for `acc.streamerz.app`) with the server's public IP.
With Caddy, leave it **DNS only** (grey cloud) until the first certificate is issued, then you may turn
the proxy on. With a tunnel, skip this: the tunnel adds the record.

### 3. Install

SSH in, then either:

**a. Caddy, automatic HTTPS on ports 80 and 443**

```sh
curl -fsSL https://raw.githubusercontent.com/PedroZamecki/streamerz-relay/main/deploy/install.sh \
  | sudo RELAY_DOMAIN=acc.streamerz.app EXPOSE=caddy bash
```

**b. Cloudflare Tunnel, no open port**

In Cloudflare Zero Trust, Networks, Tunnels: create a tunnel, add the public hostname
`acc.streamerz.app` with service `http://127.0.0.1:8787`, and copy its token. Then:

```sh
curl -fsSL https://raw.githubusercontent.com/PedroZamecki/streamerz-relay/main/deploy/install.sh \
  | sudo RELAY_DOMAIN=acc.streamerz.app EXPOSE=tunnel CLOUDFLARE_TUNNEL_TOKEN=<token> bash
```

The installer downloads the right binary from the latest release, checks its SHA-256, installs a
locked-down systemd service, writes `/etc/streamerz-relay.env` with a random relay secret and, on
Debian and Ubuntu, turns on automatic security updates. Run it again to update; it keeps your settings.

### 4. Connect Kick and Streamerz

1. On kick.com, Settings, Developer, create an app for the relay and turn webhooks on with the URL
   `https://acc.streamerz.app/api/v1/kick/events`. Each Kick app has one webhook URL.
2. Put its client ID and secret in `/etc/streamerz-relay.env`, then
   `sudo systemctl restart streamerz-relay`.
3. Check it: `curl https://acc.streamerz.app/healthz`.
4. In Streamerz, Accounts, Kick: choose **Custom VPS relay**, enter `https://acc.streamerz.app` and
   the secret (`sudo grep RELAY_SHARED_SECRET /etc/streamerz-relay.env`), and press **Test relay**.

To serve Streamerz accounts instead of one owner, set `AUTH_MODE=streamerz`,
`STREAMERZ_VERIFY_URL=https://streamerz.streamerz-web.workers.dev/api/v1/desktop/account` and
`STREAMERZ_REQUIRED_FEATURE=kick_follows`: each desktop then proves its account and that it owns the
Kick channel it listens to.

Logs: `journalctl -u streamerz-relay -f`. Nothing secret is logged: no token, no webhook body.

## Routes

| Route | Who | What |
| --- | --- | --- |
| `POST /api/v1/kick/events` | Kick | Signed webhooks |
| `GET /api/v1/desktop/kick/events/<broadcaster id>?after=<id>&events=<list>` | Desktop, WebSocket | The listed events |
| `GET /api/v1/desktop/kick/follows/<broadcaster id>?after=<id>` | Desktop, WebSocket | Follows only |
| `GET /healthz` | Anyone | Mode, uptime, connections |
| `GET /api/v1/relay/status` | Desktop | Subscriptions, queued events, last webhook, signing key |
| `POST /api/v1/relay/test` | Desktop | Checks the Kick app, the signing key and the subscription API |

Each WebSocket message is one event, Kick's body byte for byte:

```json
{"id": "<message id>", "time": "<time>", "signature": "<base64>", "eventType": "channel.followed",
 "eventVersion": "1", "body": "<Kick's JSON>"}
```

### What is checked

- Webhooks: a supported type and version, a ULID message id, a time within five minutes, a
  well-formed signature, at most 64 KB, then Kick's RSA signature over `id.time.body` (Kick's key is
  cached for an hour, fetched again at most once a minute when a signature fails). The body must name
  exactly one channel, and a follow must name its follower. Repeats are dropped.
- Events are kept only for channels a desktop asked for: 24 hours, at most 5,000 per channel, chat
  dropped first. Ten minutes after the last desktop leaves, the subscriptions the relay made are
  removed (`IDLE_UNSUBSCRIBE_MS`, 0 to keep them).
- Desktops: the shared secret in constant time, or in streamerz mode the account and the Kick
  channel's owner, checked again every 15 minutes. Browsers are refused (any `Origin` header). At most
  8 desktops per channel. A desktop that falls 4,096 events behind or takes 10 seconds to take one is
  dropped, so a slow one never holds the rest up; it resumes from its last event.
- The server: 10-second header timeout, 10,000 HTTP connections at most (`MAX_CONNECTIONS`, not
  counting desktops already listening), and on `SIGTERM` idle connections close at once while requests
  in flight finish.

## Stress test

`relay-bench` runs the release binary against a fake Kick with its own signing key, then measures
acknowledgement and delivery times, lost and repeated events, memory and CPU. It has three phases: a
steady rate, a burst with one desktop that stops reading, and a restart in the middle of a stream.

```sh
cargo build --release --features bench
target/release/relay-bench --relay target/release/streamerz-relay --rate 100 --seconds 60 \
  --broadcasters 200 --desktops 2 --burst-seconds 10 --concurrency 128 --workers 1
```

Run it on the server too, to see that machine's numbers. Results of the static binary on a desktop
(12 threads, busy with other work), with the bench on the same machine:

200 broadcasters x 2 desktops, 1 worker threads. Idle RSS 2.4 MB, 5.2 MB with every desktop connected (connected in 434 ms).

| Phase | Sent | Rate/s | 204 | Failed | Ack p50 / p95 / p99 / max ms | Delivered | Repeats | Delivery p50 / p95 / p99 ms | RSS / peak MB | CPU % |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Steady | 6001 | 100 | 6001 | 0 | 0.56 / 1.45 / 3.15 / 16.3 | 12002 of 12002 | 0 | 0.57 / 1.51 / 3.06 | 6.5 / 6.5 | 3.2 |
| Burst, one desktop stuck | 42936 | 4289 | 42936 | 0 | 21.14 / 78.49 / 228.43 / 527.7 | 85872 of 85872 | 0 | 36.51 / 81.25 / 223.64 | 15.0 / 15.4 | 60.9 |

Restart: stopped and serving again in 139 ms; the resuming desktop got 50 of the 50 events sent before the stop (repeats: 0).

The burst ran at 42 times the 100 webhooks a second planned for, with no failure, loss or repeat. The p99 there comes from
the bench and the relay sharing the CPU.

## Develop

```sh
cargo test --features bench     # the Node relay's tests, ported, plus unit tests
cargo clippy --all-targets --features bench -- -D warnings
```

Releases are automatic: each push to `main` with a `feat`, `fix`, `perf` or breaking commit
publishes static x86_64 and aarch64 binaries with their checksums.

## License

MIT, see [LICENSE](LICENSE).
