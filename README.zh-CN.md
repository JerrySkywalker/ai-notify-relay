<p align="center">
  <img src="https://raw.githubusercontent.com/JerrySkywalker/AINotify/main/docs/assets/brand/ai-notify-wordmark.svg" width="460" alt="AI Notify" />
</p>

<p align="center"><strong>AI Notify 的自托管 SQLite 事件中继。</strong></p>

<p align="center"><a href="README.md">English</a> | 简体中文</p>
<p align="center">
  <a href="https://github.com/JerrySkywalker/AINotify/releases"><img src="https://img.shields.io/github/v/release/JerrySkywalker/AINotify" alt="Release" /></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-MIT-4b5f86.svg" alt="MIT" /></a>
  <a href="https://github.com/JerrySkywalker/AINotify/blob/main/components/manifest.json"><img src="https://img.shields.io/badge/components-4-2f8f83.svg" alt="四个仓库" /></a>
</p>
<p align="center"><a href="#安装与下载">安装</a> · <a href="#从采集到投递">架构</a> · <a href="#产品家族">组件</a> · <a href="#文档">文档</a> · <a href="#参与贡献">参与贡献</a> · <a href="#隐私与权限">安全</a></p>

![采集器与桌面工作台 · HTTPS Relay · Android 收件箱 · Wear OS 客户端](https://raw.githubusercontent.com/JerrySkywalker/AINotify/main/docs/assets/brand/ai-notify-banner.zh-CN.svg)

> 会话轨迹留在工作站，手机和手表可以接收通知。

## 为什么需要 AI Notify？

Relay 持久化事件，并分别校验写入、读取和管理权限。设备重新连接后可按游标补收遗漏通知。

## 从采集到投递

```mermaid
flowchart LR
  A["Agent 运行时"] --> B["采集器与桌面工作台"]
  B --> C["HTTPS Relay"]
  C --> D["Android 收件箱"]
  C -.-> E["Wear OS 客户端"]
  D --> E
```

## 产品家族

| 仓库 | 职责 |
| --- | --- |
| [AINotify](https://github.com/JerrySkywalker/AINotify) | 集成文档与发行入口 |
| [ai-notify-agent](https://github.com/JerrySkywalker/ai-notify-agent) | 跨平台采集器与桌面工作台 |
| [ai-notify-android](https://github.com/JerrySkywalker/ai-notify-android) | Android 收件箱与 Wear OS 客户端 |
| [ai-notify-relay](https://github.com/JerrySkywalker/ai-notify-relay) | 自托管 Relay 与事件协议 |

## 各层如何协作

Collector 将生命周期事件归一化并写入本机轨迹。Relay 投递已确认的事件。Android 可以将事件转发给配对的 Wear OS 客户端。

## 隐私与权限

- 按客户端和来源启用采集。
- 分别配置写入、读取和管理凭据。
- 入网邀请按需生成。完整回复按配置策略投递。

## 项目与仓库拓扑

各组件有独立的源码树和构建流程。AINotify 聚合仓提供公开项目入口和发行分发。

## 平台覆盖

- Tauri 桌面工作台面向 Windows、macOS 和 Linux。
- v0.4.1 已验收 Windows 工作台，以及 Windows 和 Linux x86-64 的无界面 Collector。macOS 和 Linux 工作台仍待原生验收。
- Relay 使用 SQLite 保存事件。
- Android 项目分别生成手机应用和 Wear OS 应用。

## 安装与下载

在云服务器或 VPS 上运行 Linux Relay，把 SQLite 数据库放在持久化存储上。配置分权凭据，用 HTTPS 反向代理对外提供服务，再将桌面、Android 和 Wear OS 客户端指向该地址。

v0.4.1 源码已在 `main` 提供，正式签名下载仍在准备。发布页目前提供早期预览版。

[下载安装包并核对 SHA-256](https://github.com/JerrySkywalker/AINotify/releases)

## 文档

- [Relay 配置与管理](docs/relay-setup.md)
- [Relay 协议](docs/protocol.md)
- [运维指引](https://github.com/JerrySkywalker/AINotify/blob/main/docs/deployment-v0.4.0.md)
- [产品总览](https://github.com/JerrySkywalker/AINotify)

## 参与贡献

请在负责对应功能的仓库报告问题。同步维护英文与简体中文文档。

## 许可证

AI Notify 采用 [MIT 许可证](LICENSE)。
