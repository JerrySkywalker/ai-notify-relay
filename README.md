<p align="center">
  <img src="https://raw.githubusercontent.com/JerrySkywalker/AINotify/main/docs/assets/brand/ai-notify-wordmark.svg" width="460" alt="AI Notify" />
</p>

<p align="center"><strong>A self-hosted SQLite relay for AI Notify events.</strong></p>

<p align="center">English | <a href="README.zh-CN.md">简体中文</a></p>
<p align="center">
  <a href="https://github.com/JerrySkywalker/AINotify/releases"><img src="https://img.shields.io/github/v/release/JerrySkywalker/AINotify" alt="Release" /></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-MIT-4b5f86.svg" alt="MIT" /></a>
  <a href="https://github.com/JerrySkywalker/AINotify/blob/main/components/manifest.json"><img src="https://img.shields.io/badge/components-4-2f8f83.svg" alt="Four repositories" /></a>
</p>
<p align="center"><a href="#installation-and-downloads">Installation</a> · <a href="#from-capture-to-delivery">Architecture</a> · <a href="#product-family">Components</a> · <a href="#documentation">Documentation</a> · <a href="#contributing">Contributing</a> · <a href="#privacy-and-permissions">Security</a></p>

![Collector and desktop workbench · HTTPS Relay · Android inbox · Wear OS client](https://raw.githubusercontent.com/JerrySkywalker/AINotify/main/docs/assets/brand/ai-notify-banner.svg)

> The workstation keeps the trace. Your phone and watch can receive the notification.

## Why AI Notify?

Relay persists events and enforces separate writer, reader and management scopes. Devices can fetch missed notifications by cursor when they reconnect.

## From capture to delivery

```mermaid
flowchart LR
  A["Agent runtime"] --> B["Collector and desktop workbench"]
  B --> C["HTTPS Relay"]
  C --> D["Android inbox"]
  C -.-> E["Wear OS client"]
  D --> E
```

## Product family

| Repository | Responsibility |
| --- | --- |
| [AINotify](https://github.com/JerrySkywalker/AINotify) | Integration documentation and releases |
| [ai-notify-agent](https://github.com/JerrySkywalker/ai-notify-agent) | Cross-platform Collector and desktop workbench |
| [ai-notify-android](https://github.com/JerrySkywalker/ai-notify-android) | Android inbox and Wear OS client |
| [ai-notify-relay](https://github.com/JerrySkywalker/ai-notify-relay) | Self-hosted Relay and event protocol |

## How the layers relate

The Collector normalizes lifecycle events and records them locally. Relay delivers confirmed events. Android can forward events to its paired Wear OS client.

## Privacy and permissions

- Enable capture by client and source.
- Keep writer, reader and management credentials separate.
- Generate enrollment invitations on demand. Full replies follow the configured delivery policy.

## Project and repository topology

Each component has its own source tree and build. The AINotify repository is the public project entry and distribution point.

## Platform coverage

- The Tauri desktop workbench targets Windows, macOS and Linux.
- v0.4.1 acceptance covers the Windows workbench and the headless Collector on Windows and Linux x86-64. Native macOS and Linux workbench acceptance is pending.
- The Relay stores events in SQLite.
- The Android project produces separate phone and Wear OS applications.

## Installation and downloads

Run the Linux Relay on a cloud server or VPS with persistent storage for SQLite. Configure scoped credentials and put the service behind an HTTPS reverse proxy. Point the desktop, Android and Wear OS clients at that HTTPS endpoint.

The v0.4.1 source is available on `main`. Signed v0.4.1 downloads are pending. The release page currently contains earlier previews.

[Download release assets and SHA-256 checksums](https://github.com/JerrySkywalker/AINotify/releases)

## Documentation

- [Relay configuration and administration](docs/relay-setup.md)
- [Relay protocol](docs/protocol.md)
- [Operations guide](https://github.com/JerrySkywalker/AINotify/blob/main/docs/deployment-v0.4.0.md)
- [Family overview](https://github.com/JerrySkywalker/AINotify)

## Contributing

Open issues in the component responsible for the behavior. Keep English and Simplified Chinese documentation aligned.

## License

AI Notify is available under the [MIT License](LICENSE).
