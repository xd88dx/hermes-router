# hermes-router

[中文](README.md) | **English**

[![CI](https://github.com/xd88dx/hermes-router/actions/workflows/ci.yml/badge.svg)](https://github.com/xd88dx/hermes-router/actions/workflows/ci.yml)

Route one Telegram bot to many Hermes agents: WSS connectors, per-group central memory, menu controls, direct mode, and an offline queue, with Docker for the router.

The router exclusively holds one Telegram bot. A connector on each Hermes host dials out to the router over WSS and calls the local Hermes api_server to run conversations. Hosts are organized into groups, and each group shares a central memory stored on the router (the group brain): online members sync immediately, offline members sync when they reconnect. The owner talks to a single bot and uses menu buttons or commands to switch between hosts, broadcast, or open a chat room; when needed, the bot can be handed to one host's native Telegram, temporarily or permanently.

```
Telegram bot ── router (router.py, WSS 26511)
                  ├── connector ── Hermes api_server (host A)
                  ├── connector ── Hermes api_server (host B)
                  └── connector ── Hermes api_server (host C)
```

## Features

- **One bot, many hosts**: menu buttons for hosts, groups, central memory, models, sessions, reports, broadcast, and chat rooms; every command has a menu entry
- **Per-group central memory**: one central `MEMORY.md`/`USER.md` per group on the router, synced with version and hash checks, conflicts kept for the owner to resolve; sync can be toggled per group
- **Identity-based enrollment**: each host self-generates a permanent identity key; letter, group, and nickname are router-side mapping only. New hosts self-register and the owner approves and picks a group in Telegram; reordering only changes the router-side mapping
- **Direct mode**: `/direct` hands bot polling to a target host's native Telegram, temporarily (lease) or permanently, while the router and connectors stay online; `/router` returns, optionally syncing experience back to the group
- **Busy handling and real status**: messages to a busy host offer queue / steer / cancel-and-replace choices; `/ok` actively queries the connector for the real task state, health, and connectivity instead of trusting self-reported idleness
- **Offline queue and reports**: messages queue while a host is offline and deliver on reconnect; scheduled-task reports are forwarded by level, failures immediately and normal reports as a daily summary
- **Approval buttons**: Hermes tool approvals become Telegram buttons that stay answerable after switching hosts; per-host auto-approval can be enabled
- **Multimodal input**: text, images, voice (transcribed on the connector host, optional dependency), files, video, and stickers
- **Connector auto-update**: the router pushes new connector versions to every host, which verify, self-replace, and restart; every host runs an identical copy
- **Task-resume plugin**: the bundled plugin auto-resumes tasks interrupted by a host restart, with context

## Prerequisites

This project is the router and connector; it does not include Hermes itself. A complete deployment needs:

1. **A Telegram bot**: message [@BotFather](https://t.me/BotFather), send `/newbot`, and follow the prompts to get a bot token. This bot is dedicated to the router; do not let any other program poll it
2. **Your Telegram user ID** (for `owner_tg_id`): message [@userinfobot](https://t.me/userinfobot) to see your own ID
3. **Hermes installed and able to chat on every host** (with a working model endpoint), configured with api_server enabled and local Telegram disabled. In Hermes' `config.yaml`:

   ```yaml
   platforms:
     telegram:
       enabled: false
     api_server:
       enabled: true
       extra:
         host: "127.0.0.1"
         port: 8642
   ```

   Generate `API_SERVER_KEY` in Hermes' `.env` (mode 600, e.g. `openssl rand -hex 24`); the connector reads it via `HERMES_ENV`. Restart the Hermes gateway afterwards and verify: `http://127.0.0.1:8642/v1/models` returns 200 with the key and 401 without
4. **The router host reachable from every farm**: connectors dial out to the router's WSS port (default `26511`), so open that port on the router machine (cloud security group/firewall, or port forwarding/tunnel at home); set `ROUTER_HOST` to a domain or IP every host can resolve

## Quick start

### 1. Deploy the router (Docker Compose, recommended)

```bash
git clone https://github.com/xd88dx/hermes-router.git
cd hermes-router
cp router/config.example.json router/config.json   # set owner_tg_id (your Telegram user ID)
cp router/.env.example router/.env                 # set TG_BOT_TOKEN, chmod 600
docker compose up -d
docker logs hermes-router   # note the cert sha256 fingerprint printed at startup
```

The router listens on WSS port `26511`; data (SQLite, central memory, certificate, identity mapping) lives in a named volume. The certificate is self-signed and connectors pin its fingerprint, so no domain certificate is needed.

### 2. Install the connector on each Hermes host

The connector is a single file using only the standard library (voice transcription is an optional dependency):

```bash
cp connector/connector.py ~/hermes-router/connector/
cp connector/.env.example ~/hermes-router/connector/.env  # set ROUTER_HOST and the cert fingerprint, chmod 600
python3 ~/hermes-router/connector/connector.py
```

On first start the connector generates its identity key and applies to join; approve it and pick a group in Telegram. For always-on operation use a systemd unit: adjust the paths in `connector/hermes-connector.service.example` to your host, then install it:

```bash
sudo cp hermes-connector.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now hermes-connector
journalctl -u hermes-connector -f   # "connected as <id> group=<group>" means it joined
```

The full onboarding, keepalive watchdog, and acceptance checklist are in [docs/onboarding.md](docs/onboarding.md) (Chinese).

### 3. First conversation

Once the router and at least one connector are up, open your bot in Telegram and send `/start` or `/menu` to see the menu; `/list` should show the host you just approved as online. Select it and send a message to verify replies. New hosts repeat step 2; approval and group selection all happen in Telegram.

### Run the router locally

Requires Python 3.12 or newer:

```bash
pip install -r requirements.txt
cp router/config.example.json router/config.json
cp router/.env.example router/.env
cp connector/connector.py router/connector-latest.py  # served by the router as auto-update
python3 router/router.py
```

## Configuration

Router `router/config.json` (no secrets):

| Field | Description |
| --- | --- |
| `owner_tg_id` | The owner's Telegram user ID; only the owner can operate the bot |
| `port` | WSS listen port, default `26511` |
| `admin_port` | Localhost admin API port, default `26512`, loopback only |
| `chat_timeout_secs` | Per-task timeout in seconds, default `1800` |
| `farms` | Pre-registered hosts (usually empty; hosts self-register) |
| `report_summary_times` | Daily summary times for normal reports, e.g. `["21:00"]` |

Router `router/.env` (secrets, mode 600): `TG_BOT_TOKEN` is required; `ADMIN_TOKEN` optionally enables the localhost admin API; `FARM_KEY_<id>` optionally pre-registers a host key.

Connector `connector/.env`: `ROUTER_HOST`, `ROUTER_PORT`, `ROUTER_CERT_SHA256` (certificate fingerprint pinning), `HERMES_API_URL`, `HERMES_ENV`/`HERMES_HOME`, and `REPORT_PORT` (local report/status endpoint, default `18790`); see `connector/.env.example`. `FARM_KEY` is generated and written back on first start; it is the host's permanent identity, do not delete or replace it.

## Usage

Talk to the bot in Telegram; common operations all have menu buttons:

- Send a message: goes to the current host; replying to a message routes to the host that sent it
- Address one host temporarily: `@<group>-<letter> text` or `@<group> <letter> text`, without switching the current host
- Switch hosts: menu, or `/muse <letter or nickname>` (group name per your configuration)
- `/list` shows hosts by group with online state; `/ok` actively checks the current host's real status
- `/broadcast text` sends to all hosts; `/room <host1> <host2> <topic>` opens a chat room where hosts speak in turn
- `/memory` views and edits per-group central memory, synced to the group on save; `/model` views and sets models
- `/direct [group] [letter] [lease-minutes|permanent]` hands the bot to a host's native Telegram; send `/router` there to return
- When stuck: `/cancel` cancels the current task, `/discard` drops a stuck session line and starts fresh
- Scheduled-task reports go to the connector's local endpoint `POST http://127.0.0.1:18790/report`, or `connector/report.sh <task> <ok|warn|fail> <body>`

## Building

```bash
# Build the router Docker image
docker build -t hermes-router .

# Run the smoke tests (boots the router without Telegram, checks admin status)
pip install -r requirements.txt
python3 -m unittest discover -s tests -v
```

CI runs the smoke tests and builds and smoke-tests the Docker image on every push.

## Deployment

1. Run the router with Docker Compose (see Quick start); only the WSS port `26511` needs to be reachable, and the admin API stays on loopback, never publish it
2. Run the connector on each Hermes host as a systemd unit dialing out to the router; set `http_proxy`/`https_proxy` in the unit if outbound traffic needs a proxy
3. Back up the router data volume (or `router/data/`): SQLite, central memory, certificate and key, and identity mapping all live there; replacing the certificate means updating every connector's fingerprint pin
4. To upgrade the router, pull the new code and run `docker compose up -d --build`; connector upgrades are pushed by the router and hosts self-replace on reconnect

## Troubleshooting

- **The bot does not respond**: check `owner_tg_id` first (with a wrong ID the router silently ignores messages), then `TG_BOT_TOKEN`, and whether another program is polling the same bot (one token allows only one poller); then read the router log with `docker logs hermes-router`
- **The connector cannot reach the router**: check `ROUTER_HOST`/`ROUTER_PORT` reachability (firewall, security group, port forwarding) and that `ROUTER_CERT_SHA256` matches the fingerprint in the router startup log (deleting and recreating the data volume changes the certificate, so update the pin); hosts whose outbound traffic needs a proxy set `http_proxy`/`https_proxy` in the unit
- **No join request appears**: confirm the connector log shows it applied, the router is online, and you are the `owner_tg_id` user; previously approved hosts reconnect without a new request, recognized by their identity key
- **Host online but not replying**: check the local Hermes gateway is running, api_server is enabled as in Prerequisites, `API_SERVER_KEY` matches what the connector reads, and the model endpoint works; `/ok` actively checks the host's real status
- **Memory overwritten by the central version**: always back up the local `MEMORY.md`/`USER.md` before first joining, per [docs/onboarding.md](docs/onboarding.md); the router-side central memory is the source of truth for the group

## Security notes

- The bot token lives only on the router (temporarily on the target host during direct mode, deleted on return); only `owner_tg_id` can operate the bot
- Connector-to-router traffic is WSS with certificate fingerprint pinning; host identity is a hash of a self-generated key, and new hosts must be approved by the owner in Telegram
- Central memory on the router contains each group's shared long-term memory; back up the data volume as sensitive data
- Secrets live only in `.env` files (mode 600), never in git or docs; every example file in this repository is a placeholder

## Project layout

```
hermes-router/
├── router/
│   ├── router.py                 # the router
│   ├── config.example.json
│   └── .env.example
├── connector/
│   ├── connector.py              # farm connector (auto-updated by the router)
│   ├── report.sh                 # scheduled-task report helper
│   ├── hermes-connector.service.example
│   └── .env.example
├── plugins/task-resume/          # interrupted-task auto-resume plugin
├── docs/onboarding.md            # new-host onboarding guide
├── tests/test_smoke.py
├── Dockerfile
├── docker-compose.yml
├── requirements.txt
├── README.md                     # Chinese (default)
└── README.en.md                  # English
```

## License

This project is licensed under the [GNU General Public License v3.0](LICENSE).
