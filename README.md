# Modbus SenML Gateway

A small service that polls measurements from Modbus devices, averages them
over a fixed time window, and publishes the results as
[SenML](https://www.rfc-editor.org/rfc/rfc8428) JSON over MQTT.

It is built to run unattended on a resource-constrained router (Alpine
Linux in an LXC container) as a single static binary.

## Features

- **Modbus/TCP and Modbus/RTU**, including several devices sharing one
  RS-485 bus.
- **Config-driven.** Devices, registers and points are defined in one
  TOML file. No code changes are needed to add or remove a device.
- **Averaging.** Each point is averaged over a tumbling window (default 60 s)
  aligned to the wall clock. Supports scaling, absolute value, 16/32-bit
  integers and 32-bit floats, and both word orders.
- **SenML output.** One SenML pack per device per window, published to a
  per-device MQTT topic.
- **Reliable MQTT.** QoS 1 by default, persistent session, automatic
  reconnect, TLS against a private CA, and a retained online/offline status
  message (LWT).
- **Fault isolation.** One dead device or bus never stops telemetry from the
  others. A device that times out or returns a Modbus exception is skipped
  for that poll; only a broken socket or serial port triggers a reconnect,
  with exponential backoff. A panicking connection task is restarted.
- **Observability.** Logs go directly to syslog (`/dev/log`, facility
  `daemon`). A small plain-text status file summarises MQTT and connection
  health.

Read-only: the gateway never writes to Modbus devices.

## How it works

```
Config (TOML)
     │
     ▼
Poller task (one per connection) ──┐
Poller task (one per connection) ──┼──► Aggregator ──► SenML encoder ──► MQTT publisher ──► Broker
Poller task (one per connection) ──┘    (time window)
```

- A **connection** is one TCP socket or one serial port. Each connection
  has its own poller task, which reads all of its devices one after another
  every `poll_interval_secs`.
- A **device** is one Modbus unit id on a connection.
- A **block** is one Modbus read request: `count` consecutive holding or
  input registers starting at `start`.
- A **point** is one value decoded from a block (`u16`, `i16`, `u32`, `i32`
  or `f32`).

At the end of every window the aggregator computes the mean of each point
and sends one batch per device to the publisher. A point with no successful
reading in a window is left out of that window's message (and a warning is
logged). The gateway never fills gaps with zeros or repeated values.

## Configuration

The gateway takes the path to its config file as the only command-line
argument. Without one it reads `/etc/modbus-gateway/config.toml`.

```sh
modbus-senml-gateway /etc/modbus-gateway/config.toml
```

See [config.example.toml](config.example.toml) for a complete, commented
example that documents every parameter, its default, and its allowed range.

The config is checked when the gateway starts. It exits with an error
message on stderr if, for example:

- a TCP connection has serial settings or an RTU connection is missing
  `baud_rate`,
- two devices on one connection share a `unit_id`,
- two connections use the same serial port,
- a block reads more than 125 registers,
- a point extends past the end of its block, or two points overlap,
- the CA certificate file is missing or contains no PEM certificate.

The MQTT password is not stored in the config file. It is read from the
environment variable named by `mqtt.password_env`.

## Output

### Telemetry

For each device, once per window, a SenML pack is published to
`topic_template` with `{device}` replaced by the device id (for example
`telemetry/meter1`):

```json
[
  { "bn": "urn:dev:gw-router1:meter1:", "bt": 1758447120,
    "n": "online", "vb": true },
  { "n": "voltage_l1", "u": "V", "v": 231.4 },
  { "n": "current_l1", "u": "A", "v": 4.82 },
  { "n": "active_power", "u": "W", "v": 1112.6 },
  { "n": "energy_total", "u": "kWh", "v": 18452.311 }
]
```

- `bn` = `gateway.base_name_prefix` + device id + `:`
- `bt` = start of the averaging window (Unix seconds)
- `online` = `true` if the device was read without errors at least once in
  the window. `false` on timeouts, Modbus exceptions, protocol errors or a
  down connection. A device that can't be read still gets a pack every
  window, holding only the `online: false` record. So on the receiving
  side, `online: false` means a device or bus problem, and no pack at all
  means a router, network or MQTT problem. (Exception: in the first, partial
  window after startup, a device that wasn't read yet sends nothing.)
- `n` / `u` / `v` = point name, unit and mean value. Every point has its own
  `u`; there is no `bu`.
- Points with `data_type = "string"` (e.g. a firmware version) come after
  the number points as `{ "n": "firmware", "vs": "V1.2.3" }`: no unit, and
  not averaged. The last value read in the window is sent.

With `mqtt.compression = "gzip"` or `"deflate"` (zlib, RFC 1950) the JSON
above is compressed before publishing; the default `"none"` sends it as
plain JSON. Status messages are never compressed.

Payload size for one pack with 10 float points (three-phase meter: voltages,
currents, power, frequency, energy) plus the `online` record:

| `compression` | Payload size | vs. `none` |
|---------------|-------------:|-----------:|
| `none`        |    465 bytes |       100% |
| `gzip`        |    235 bytes |        51% |
| `deflate`     |    223 bytes |        48% |

`deflate` is 12 bytes smaller than `gzip` because its header and trailer are
shorter; the compressed data is the same. The saving depends on point names
and units: longer, repetitive names compress better.

### Online/offline status

The topic `telemetry/<gateway.id>/status` holds a retained `online` or
`offline` message. `offline` is also registered as the MQTT Last Will, so it
appears if the gateway loses its connection unexpectedly.

### Status file

The gateway writes a short summary to `gateway.status_file_path` (default
`/dev/container_config/status`):

```
gateway: gw-router1
updated: 2026-09-23T14:32:10Z
mqtt: connected (10.0.0.5:8883)
connection meter-tcp1: up, 1/1 devices ok
connection rs485-bus1: up, 1/2 devices ok (tempsensor2: timeout since 14:28:15Z)
```

The file is rewritten shortly after any state change and at least every
`status_heartbeat_secs`, so an old `updated:` timestamp means the gateway
has stopped working. Writes are atomic (write to a temporary file, then
rename) and the file never exceeds 2048 bytes. It is created with mode
0600, so only the service user (and root) can read it.

### Logs

Log messages are sent directly to syslog through `/dev/log` with facility
`daemon` and `gateway.id` as the tag. The level is set by
`gateway.log_level`. If syslog is not available yet at startup, messages go
to stderr until it is.

| `log_level` | Shows |
|-------------|-------|
| `info`      | Normal operation: connects, disconnects, problems. |
| `debug`     | Additionally every Modbus readout (see below). |
| `trace`     | Additionally the internal logs of the libraries (tokio-modbus, rumqttc, rustls, tokio): every Modbus request, MQTT packet handling, TLS and network I/O. Very noisy. |

Below `trace`, library logs are capped at `info`, so `debug` shows only the
gateway's own messages. With `debug`, each block read and each decoded point
is logged:

```text
block read connection=meter-tcp1 device=meter1 function=Holding start=0 count=2 registers=0x4367 0x6666
point decoded connection=meter-tcp1 device=meter1 point=voltage_l1 registers=0x4367 0x6666 raw=231.39999389648438 value=231.39999389648438
```

`registers` are the raw register values in hex, in the order received,
`raw` is the value decoded per `data_type` and `word_order`, and `value` is
the final value after `scale` and `absolute`.

## How to build

```sh
cargo build --release
```

For the router, [deploy/router/](deploy/router/README.md) cross-compiles
the gateway for armv7 in Docker and builds the complete Alpine rootfs
(`dist/alpine-rootfs.tgz`) that is installed on the router.
Static builds for other targets are described in
[deploy/README.md](deploy/README.md#build).

## Deployment

[deploy/README.md](deploy/README.md) covers installing the binary and the
OpenRC service, passing the MQTT password, and passing a serial port into
the LXC container for RTU connections.

On SIGTERM (`rc-service modbus-gateway stop`) the gateway stops polling,
discards the unfinished averaging window, gives queued MQTT messages about
2 s to be sent, and exits.

## Security updates

Dependabot opens PRs for crate and GitHub Actions updates. GitHub Actions
run `cargo audit` daily and scan the router rootfs with Trivy: the
rootfs of the latest release daily (a failure means a fix is available, so
build and publish a new release) and a fresh build weekly (a failure
means a rebuild alone doesn't help, e.g. the Alpine version needs a bump);
accepted advisories are listed with reasons in
[.cargo/audit.toml](.cargo/audit.toml) and
[.trivyignore.yaml](.trivyignore.yaml).

Pushing an annotated tag `vX.Y.Z` (matching `Cargo.toml`) publishes a
GitHub release. The tag message is the release: its first line becomes the
title, the rest (after a blank line) the release notes, in Markdown.
Create it with `git tag -a --cleanup=whitespace -F notes.md vX.Y.Z`;
without `--cleanup=whitespace`, git drops lines starting with `#`, so
Markdown headings would go missing. The release comes
with the rootfs and a CycloneDX SBOM (`sbom.cdx.json`) listing every
Alpine package and crate with its version. To check whether a release is
affected by a CVE, search its SBOM or scan it:

```sh
trivy sbom sbom.cdx.json
```

The gateway binary is built with `cargo auditable`, so a binary copied
from a router can be checked directly, even without knowing its release:

```sh
cargo audit bin modbus-senml-gateway
```

## Limitations

- No buffering to disk. Messages are held in memory while the broker is
  unreachable (up to 100 queued messages). A restart during a broker outage
  loses them.
- No live config reload. Restart the service after changing the config.
- No Modbus writes, coils or discrete inputs. Only holding and input
  registers are read.
- No client-certificate (mTLS) authentication for MQTT.
- One MQTT broker per gateway.

## Development

```sh
cargo test
```

The tests include integration tests against a mock Modbus/TCP server, a
virtual serial port pair for RTU, and an embedded MQTT broker.

To test against real Modbus/TCP and RTU devices, [dev/](dev/README.md) has
a docker compose setup that runs the gateway together with a TLS
Mosquitto broker and a subscriber that prints the SenML messages.

Design details:

- [design.md](design.md): specification (config schema, error handling,
  aggregation, output formats)
- [modbus-senml-mqtt-gateway-architecture.md](modbus-senml-mqtt-gateway-architecture.md):
  architecture notes and rationale
