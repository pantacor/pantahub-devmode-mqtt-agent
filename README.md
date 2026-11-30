# pantahub-devmode-mqtt-agent

A connector between a device and Pantahub. It keeps one MQTT session open to
the Hub, publishes device-meta and answers the Hub's devmode commands, so the
Hub's devmode MCP tools, the web app and `pvr devmode hub:<device>` work on a
plain Linux device (systemd, sysvinit or BusyBox init, no Pantavisor).

The connector has no device code of its own. Everything it does on the device
it asks vibe-ops for (project: https://github.com/pantacor/vibe-ops-yocto, private for now), a small daemon that serves the devmode ops (files in a
throwaway overlay, services, commands, logs) on a unix socket,
`/run/vibe-ops.sock`. Its `SPEC.md` is the contract, which any device can
implement. vibe-ops must be running. What is the
Hub's stays here: registration and credentials, the MQTT link, the Hub's
objects and upload links, the result shapes, the log upload and device-meta.
[docs/ops.md](docs/ops.md) maps each Hub command to the ops it calls.

To the Hub the device looks like one managed by the pv-mqtt-sdk agent. The
connector does not install updates.

## Build

Needs Go 1.22 or newer. The dependencies are in `vendor/`, so no network is needed.

```sh
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -mod=vendor -trimpath \
  -ldflags '-s -w -X github.com/pantacor/pantahub-devmode-mqtt-agent/internal/config.Version=0.1.0' \
  -o pantahub-devmode-agent ./cmd/pantahub-devmode-agent
```

Use `GOARCH=arm64` for a 64-bit ARM device and `GOARCH=arm GOARM=7` for a 32-bit one.
`make build`, `make build-arm64` and `make build-arm` run the same commands. The result is a
static binary.

To refresh `vendor/` after a dependency change, run `make vendor` (that is `go mod tidy && go mod vendor`)
and commit the result. Keep `go 1.22` in `go.mod`: the Yocto scarthgap Go class ships 1.22.

Test with `go vet ./... && go test ./...`. The tests talk to a fake vibe-ops on a socket in a
temp dir (`internal/vibeops/vibeopstest`); they run no system tools.

## Install, register, run

Install and start vibe-ops first (see its README). Then put these on the image:

| File | What |
|------|------|
| `/usr/bin/pantahub-devmode-agent` | the binary |
| `/etc/pantahub-devmode-agent/config.json` | the config, see `examples/config.json` |
| `/lib/systemd/system/pantahub-devmode-agent.service` | `contrib/pantahub-devmode-agent.service` (on systemd); it starts after `vibe-ops.service` |

On sysvinit or BusyBox init, install an init script named `pantahub-devmode-agent`
in `/etc/init.d` that runs `pantahub-devmode-agent run --config <file>` instead of the unit,
started after vibe-ops' script.

Register the device once. There are three ways:

```sh
# 1. recommended: no flags. Prints a link; open it and log in to add the device to your account.
#    Two-factor login works there.
pantahub-devmode-agent register

# 2. with an auto-join token: the device goes to the token's owner
pantahub-devmode-agent register --token <auto-join-token>

# 3. as a user: the device goes to that account (asks for the password, or set PH_PASSWORD).
#    Only for accounts without two-factor login; with it, you get the link of way 1 instead.
pantahub-devmode-agent register --user <nick-or-email>
```

`--token` defaults to `$PH_FACTORY_AUTOTOK`. All forms take `--config <file>` (default
`/etc/pantahub-devmode-agent/config.json`).

Without a token, the device is registered with nobody as its owner, and the command prints:

```
registered device <id> (nick <nick>) on api.pantahub.com
credentials saved in /var/lib/pantahub-devmode-agent
to add it to your account, open this link and log in:
  https://hub.pantacor.com/claim?id=<id>&challenge=<challenge>
```

The link is shown once on the terminal. The challenge in it is not saved and not logged.
The command then waits, checking every few seconds, and prints `claimed: the device now belongs to <owner>`
once you have added the device. Stop waiting with Ctrl-C (it also gives up after 15 minutes), or
pass `--no-wait` to skip it: the device stays registered, you can still open the link, and the
running connector picks the device up once it is claimed. Until then it checks again every 15 seconds.

The link points at the Pantahub web app. It is derived from `hub.host` for `api.pantahub.com`
(`https://hub.pantacor.com`) and `api.stage.pantahub.com` (`https://hub.stage.pantahub.com`). For any
other Hub, set `hub.web` in the config; without it the command prints the device id and the challenge to
enter by hand.

Add `--nick <nick>` to name the device, for example `pantahub-devmode-agent register --nick qemu-yocto-vibe`.
The device can only rename itself once it has an owner, so the nick is set right after the claim is
detected (or at once with `--token`/`--user`); with `--no-wait`, or if you stop waiting, the command
prints the `rename` command to run later. A failed rename does not fail the registration.
Nicks use letters, digits and `- _ + %` and must be unique among your devices.

```sh
pantahub-devmode-agent rename qemu-yocto-vibe   # after the device is claimed; takes --config <file>
```

Registration saves the credentials in `<state_dir>/credentials.json` (mode 0600, folder mode 0700).
It refuses to replace them unless you pass `--force`.

Then start the connector:

```sh
systemctl enable --now pantahub-devmode-agent
journalctl -u pantahub-devmode-agent -f
```

On init scripts: `/etc/init.d/pantahub-devmode-agent start`.

`pantahub-devmode-agent run --config <file>` does the same in the foreground.

The connector also starts on a device that is not registered. It logs
`not registered with a Hub: waiting for credentials` and does not try MQTT. It looks for the
credentials every 10 seconds, so after `register` it connects to the Hub without a restart.

The connector also starts, and stays connected to the Hub, while vibe-ops is not running
or restarts. Each command then answers `BUSY` with `retryable: true`, the message says
vibe-ops is not running, and device-meta reports `pantavisor.devmode.allowed` as `0`
until vibe-ops answers again. Nothing has to be restarted.

## Config

`/etc/pantahub-devmode-agent/config.json`:

```json
{
  "hub": { "host": "api.pantahub.com", "port": 443 },
  "state_dir": "/var/lib/pantahub-devmode-agent",
  "vibe_ops": { "socket": "/run/vibe-ops.sock" },
  "logs": { "upload": true }
}
```

| Key | Meaning |
|-----|---------|
| `hub.host`, `hub.port` | the Hub, default `api.pantahub.com:443`; objects are only downloaded from this host |
| `hub.web` | optional base URL of the Pantahub web app, used for the claim link; derived from `hub.host` for the public Hubs |
| `state_dir` | credentials, command ids, the log cursor and objects being downloaded (`tmp/`); on persistent storage, outside the devmode folders |
| `vibe_ops.socket` | vibe-ops' socket, default `/run/vibe-ops.sock`. Old configs with the key `devmode_ops` are still read; `vibe_ops` wins when both are set |
| `logs.upload` | send the device's log to the Hub, shown in the Logs tab of the device page; default `true`; see [Log upload](#log-upload) |

Everything about the device is vibe-ops' config: the devmode folders, where the changes are
kept, the service manager, which services are shown, the syslog file and the SDK descriptor.
Keys of earlier versions of this program (`devmode`, `services`, `hooks`, `socket`) are ignored.

## Log upload

While the device is registered, the connector reads the device's log through vibe-ops
(`logs` without a service: the journal on systemd, the syslog file or `logread` on init
systems) and sends it to the Hub's `POST /logs/`, with the device's token, the way Pantavisor
sends its logs. The Hub shows it in the Logs tab, and `get_device_logs` of its MCP server reads it.

- How a line is named: `plat` is the line's `service` (`lighttpd.service` on systemd, the syslog
  tag such as `crond` on init systems), else `syslog`; `src` is `/journal` on systemd and
  `/syslog` on init systems. The connector's own lines are `plat` `pantavisor` and `src`
  `/pantavisor.log`. `rev` is `0`, `lvl` comes from the line's `level` and `tsec` and `tnano`
  from its time, to the microsecond.
- Batches: at most 200 lines and 256 KiB a request, lines cut at 8 KiB. A batch the Hub refuses
  (a 4xx other than 401, 403, 408 and 429) is sent again line by line, and the line the Hub still
  refuses is dropped and logged.
- Errors: a failed request (no answer, 5xx, 401, 403, 408, 429) is tried again after 2 s,
  doubling up to 5 minutes; an expired token is renewed first. The first failure is logged, then
  one line every 10 minutes while they go on. With nothing new the connector looks again after
  1 s, then up to every 10 s.
- Where it goes on after a restart: `<state_dir>/logs-cursor` holds the `cursor` of the last line
  of the last batch the Hub has, saved after every batch, so a crash does not send lines twice. Without it (the first start, or after a change of service manager)
  the last 500 lines are sent. A cursor vibe-ops cannot read on from is given up after three
  failed reads; while vibe-ops is not running the cursor is kept.
- At most 1000 lines are read at a time and held until the Hub has them.

To turn it off:

```json
{ "logs": { "upload": false } }
```

## Device-meta

The connector publishes the same keys, with the same field names, JSON types and units, as Pantavisor does, so the Hub and the web app show a plain image like a Pantavisor device. Values that are objects are published as JSON objects.

The system facts are read by the connector itself from `/proc`, `/sys`, `uname(2)`, `sysinfo(2)`,
`statfs(2)` and `getifaddrs`: they are read-only facts of the system, not devmode ops. Everything
else comes from vibe-ops' `describe`.

The facts are sampled every 10 seconds, `describe` is asked every 60 seconds (and again after
`DEV_BEGIN`, `DEV_END` and `RESET`, and at every sample while vibe-ops does not answer). A key is sent only when it changed enough, and only the changed keys go in one PATCH, each as a whole value. `time`, `sysinfo` and `storage` are sent at least every 60 seconds (the heartbeat), which keeps the Hub's last-seen fresh. `time` goes along with anything else that is sent.

Keys shaped like Pantavisor's:

| Key | Value | Sent when |
|-----|-------|-----------|
| `pantavisor.arch` | `<arch>/<bits>/<EL or EB>`, for example `x86_64/64/EL`. The arch is `arm`, `aarch64`, `x86_64`, `mips` or `unknown` | read at connect; on change |
| `pantavisor.dtmodel` | `/proc/device-tree/model`, or `""` | read at connect; on change |
| `pantavisor.cpumodel` | first `model name` of `/proc/cpuinfo`, or `""` | read at connect; on change |
| `pantavisor.uname` | `{"kernel.name","kernel.release","kernel.version","node.name","machine"}` from `uname(2)` | read at connect; on change |
| `time` | `{"timeval":{"tv_sec","tv_usec"},"timezone":{"tz_minuteswest","tz_dsttime"}}`; the time zone is 0 and 0 as on Linux | never a reason to send; rides along |
| `sysinfo` | `uptime` and `idle` (seconds with 2 decimals, from `/proc/uptime`; no `idle` without it), `loads.0`, `loads.1`, `loads.2`, `totalram`, `freeram`, `sharedram`, `bufferram`, `totalswap`, `freeswap`, `procs`, `totalhigh`, `freehigh`, `mem_unit` | see below; heartbeat |
| `storage` | `{"total","free","reserved","real_free"}` in bytes, from `statfs` of `state_dir`. `free` counts free blocks as Pantavisor does, `reserved` is always 0 (there is no garbage collector), `real_free` is `free` minus `reserved` | `free` and `real_free` move by 1% or more; `total` or `reserved` change; heartbeat |
| `interfaces` | `<name>.ipv4`, `<name>.ipv6` and `<name>.mac`, each a list of strings, sorted by interface name. A MAC is only listed for a 6-byte address that is not all zero. A link-local IPv6 address ends in `%<name>` | on any change |

`sysinfo` is sent when `procs` moves by 10%, `freeram`, `bufferram`, `freeswap` or `freehigh` by 25%, or any other field except `uptime`, `idle`, `loads.*` and `sharedram` changes at all. A value under 1 counts as moved from a whole unit. These are Pantavisor's rules.

Keys from `describe` and of the connector:

| Key | Value | Sent when |
|-----|-------|-----------|
| `pantavisor.sdk.mode` | `mqtt`: tells the Hub an MQTT agent runs this device | on change |
| `pantavisor.sdk.version` | the connector version | on change |
| `pantavisor.sdk.agent` | `pantahub-devmode-agent`, the name the Hub shows | on change |
| `pantavisor.devmode.allowed` | `1` or `0`, from `devmode.enabled` of `describe`; `0` while vibe-ops does not answer | on change |
| `pantavisor.devmode` | `devmode/system` while devmode is on, absent otherwise | on change |
| `pantavisor.revision` | `platform.version_id` of `describe` (`VERSION_ID` of os-release), else `platform.build_id` (`BUILD_ID`), else `0`: the image version, not a Hub revision number | on change |
| `pantavisor.sdk.os` | `{"id","version_id","pretty_name","libc","init"}` from `platform` of `describe`; `init` is `systemd` or `initd` | on change |
| `pantavisor.sdk.services` | `{"count": N, "list": [{"name","state"}]}`. `count` is `services_total` of `describe`; the list is sorted by name, at most 64, and has the services that are not stopped (`STARTED`, `ERROR`), or all of them when `services_allowlist` is true | on change |
| `pantavisor.sdk.devmode.folders` | `devmode.folders` of `describe` | on change |

The SDK and the instructions for coding tools are not in device-meta. The Hub asks for them with
the `DESCRIBE` command (see [docs/ops.md](docs/ops.md)), which answers from `describe` at that
moment. On the first publish after a connect the connector unsets `pantavisor.sdk.sdk`,
`pantavisor.sdk.instructions` and `pantavisor.sdk.instructions.truncated` that an earlier version
left on the Hub.

Pantavisor-only keys (`pantavisor.mode`, `pantavisor.cgroup.*`, `pantavisor.version`, `pantahub.*`) are not published.

## SDK descriptor

The SDK descriptor is vibe-ops' `sdk_file` (default `/etc/vibe-ops/sdk.json`), passed
through by `describe`. `DESCRIBE` answers with it as it is and sets `kind` to `image`; without
one it answers `null`. `DEVMODE_STATUS` still answers `{"kind":"image"}` without one.
The fields the Hub shows are `name`, `version`, `machine`,
`target`, `image` and `build_id`.

## Limits

- No updates or steps. The device has one revision, the image.
- `GET_TREE` cannot pack the root (`.`): vibe-ops takes folders inside the devmode folders only.
  The tar is written to a file in `<state_dir>/tmp` first, so there must be room for it there.
- `APPLY_CHANGES` cannot be waited for by `apply_id` after the call ended (`APPLY_NOT_FOUND`).
  A batch that fails is not undone; `RESET` takes the changes back.
- `APPLY_CHANGES` runs in several `apply` calls when it has a `rm`: each `rm` waits for the ops
  before it, and a path that is not there is a warning.
- A systemd unit that is `activating` or `deactivating` is `UNKNOWN`, not `STARTING` or `STOPPING`.
- On init systems a log line's `msg` is the syslog line as vibe-ops gives it.
- The connector posts a factory trail (revision 0) to the Hub once, so the device shows up there.
- No web SSH, no identity rotation, no user-meta sync, no reboot or other device commands.
- The Hub shows `pantavisor.revision` as the image version, not as a Hub revision number.

## License

Apache-2.0. Copyright (c) 2026 Pantacor Ltd.
