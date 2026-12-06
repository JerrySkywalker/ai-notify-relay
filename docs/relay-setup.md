# AINotify Relay

Run the commands in this guide from the repository root.

A single-user Rust relay for AINotify, backed by SQLite.

## Run the service

Build with `cargo build --locked --release`. Start the binary with these environment variables:

| Variable | Value |
| --- | --- |
| `AINOTIFY_LISTEN` | Default `127.0.0.1:8787` |
| `AINOTIFY_DB` | Backupable SQLite path, default `ainotify.sqlite3` |
| `AINOTIFY_READER_TOKEN` | A random reader token, 24 or more characters |
| `AINOTIFY_WRITERS` | JSON object mapping device IDs to distinct random writer tokens |
| `AINOTIFY_ENROLL_TOKEN` | Optional independent administrator token of at least 24 characters for device invitations and revocation |

Run behind an HTTPS reverse proxy for devices outside this machine. Keep the database on local persistent storage. The database contains the final replies whenever a collector has text forwarding enabled. A token change takes effect after restarting the relay with the updated configuration.

See [protocol v1](protocol.md). Run `./scripts/local-ci.ps1` to check the Rust project on Windows.

## Phone inbox actions

Set the optional AINOTIFY_INBOX_TOKEN to a distinct random token. Enter it on each phone that can update pinned, archived or trashed state. Existing reader credentials remain read-only. The database adds inbox tables at startup and keeps stored events. See [protocol v1](protocol.md).

## Device invitations

Set `AINOTIFY_ENROLL_TOKEN` to enable invitation creation and revocation. Use the administrator bearer with `POST /v1/enrollment/invitations`, passing `{"role":"reader"}` or `{"role":"inbox"}`. The returned code is single-use and expires in five minutes. The phone confirms the address and calls `POST /v1/enrollment/redeem` with the code and its name. The response includes a device ID and a credential valid for 90 days. The credential permits reads and registering this device for pushes. The inbox role additionally permits inbox actions.

Administrators can list devices with `GET /v1/enrollment/devices` and revoke an individual credential with `POST /v1/enrollment/devices/{id}/revoke`. Revocation also removes that device's push registration and pending deliveries. Protect invitation and device traffic with HTTPS outside local testing.

## Retention and disk usage

SQLite reuses pages after pruning. To reclaim space on disk, back up the Relay database and run maintenance while the service is stopped. For example:

```text
ai-notify-relay prune --db ainotify.sqlite3 --older-than-days 90 --keep-last 1000 --delivery-older-than-days 14 --compact
```

The age and count options are independent limits. This example deletes events older than 90 days and caps the remaining events at the newest 1,000. Add `--dry-run` to see the events, event bytes and delivery records selected before applying. The delivery option applies to terminal push records older than 14 days. Compaction rewrites the database, so allow sufficient free disk space.

## Persistent Relay management

Run `ai-notify-relay settings` in a terminal for the local menu. Use `settings --db <path> <action>` to select a database, or set `AINOTIFY_DB`. The existing database keeps its current behavior until a retention policy is saved.

~~~text
ai-notify-relay settings show
ai-notify-relay settings preview --policy retention.json
ai-notify-relay settings set --policy retention.json --revision 0 --confirm-cleanup
ai-notify-relay settings audit
ai-notify-relay settings admin-issue workstation
ai-notify-relay settings admin-list
ai-notify-relay settings admin-revoke <uuid>
~~~

The policy JSON accepts `body_mode` (`full`, `summary`, `metadata`), `max_body_bytes`, `keep_days`, `max_events`, `max_event_bytes` and `delivery_days`. Omit an optional limit or set it to null to disable that limit. The body policy applies to new events. The payload budget measures serialized event data. Check SQLite and WAL usage separately in the status. The service prunes on schedule, and writes that would exceed a configured payload budget evict the oldest eligible data in the same transaction. An individual event that cannot fit returns HTTP 413.

Use a locally issued management grant in the Windows or phone Relay management screen over HTTPS. The current revision is required on save. Configuration updates are audited without storing the bearer. Rotate management grants independently from writers, readers and device invitations. Management grants are valid for 90 days and revocation is immediate for subsequent requests.

See the [management endpoints](protocol.md#relay-management) for the policy payload and response codes.
