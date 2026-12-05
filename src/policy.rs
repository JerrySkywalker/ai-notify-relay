use std::time::{SystemTime, UNIX_EPOCH};

use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::store::Event;

const DAY_MS: i64 = 86_400_000;
pub const INTERVAL_MS: i64 = 60_000;

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum BodyMode {
    #[default]
    Full,
    Summary,
    Metadata,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct Policy {
    pub body_mode: BodyMode,
    pub max_body_bytes: Option<usize>,
    pub keep_days: Option<i64>,
    pub max_events: Option<i64>,
    pub max_event_bytes: Option<i64>,
    pub delivery_days: Option<i64>,
}

impl Policy {
    pub fn validate(&self) -> bool {
        self.max_body_bytes
            .is_none_or(|n| (1..=128 * 1024).contains(&n))
            && self.keep_days.is_none_or(|n| (1..=36_500).contains(&n))
            && self.delivery_days.is_none_or(|n| (1..=36_500).contains(&n))
            && self
                .max_events
                .is_none_or(|n| (1..=100_000_000).contains(&n))
            && self
                .max_event_bytes
                .is_none_or(|n| (4096..=1 << 40).contains(&n))
    }

    pub fn apply_body(&self, event: &mut Event) {
        if self.body_mode == BodyMode::Metadata {
            event.message = None;
            event.message_truncated = false;
            return;
        }
        let Some(body) = event.message.as_mut() else {
            return;
        };
        let mut end = body.len().min(self.max_body_bytes.unwrap_or(128 * 1024));
        if self.body_mode == BodyMode::Summary {
            end = end.min(
                body.char_indices()
                    .nth(240)
                    .map_or(body.len(), |(index, _)| index),
            );
        }
        while !body.is_char_boundary(end) {
            end -= 1;
        }
        if end < body.len() {
            event.message_truncated = true;
            body.truncate(end);
        }
    }

    pub fn clean_active(&self) -> bool {
        self.keep_days.is_some()
            || self.max_events.is_some()
            || self.max_event_bytes.is_some()
            || self.delivery_days.is_some()
    }
}

#[derive(Debug, Serialize)]
pub struct Settings {
    pub revision: i64,
    pub policy: Policy,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Update {
    pub expected_revision: i64,
    pub policy: Policy,
    #[serde(default)]
    pub confirm_cleanup: bool,
}

#[derive(Debug, Default, Serialize)]
pub struct Impact {
    pub events: i64,
    pub event_bytes: i64,
    pub deliveries: i64,
    pub oldest_retained_at_ms: Option<i64>,
}

#[derive(Debug, Serialize)]
pub struct Status {
    #[serde(flatten)]
    pub settings: Settings,
    pub event_bytes: i64,
    pub database_bytes: Option<u64>,
    pub wal_bytes: Option<u64>,
    pub pending_deliveries: i64,
    pub oldest_pending_at_ms: Option<i64>,
    pub failed_deliveries: i64,
    pub next_cleanup_at_ms: Option<i64>,
    pub last_cleanup: Option<serde_json::Value>,
}

#[derive(Debug)]
pub enum SaveError {
    Unauthorized,
    Invalid,
    Stale,
    Confirmation,
    Database(rusqlite::Error),
}

impl From<rusqlite::Error> for SaveError {
    fn from(err: rusqlite::Error) -> Self {
        Self::Database(err)
    }
}

#[derive(Serialize)]
pub struct Grant {
    pub id: String,
    pub token: String,
    pub expires_at_ms: i64,
}

pub fn now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

pub fn cutoff(days: i64) -> i64 {
    now() - days * DAY_MS
}

pub fn migrate(db: &Connection) -> rusqlite::Result<()> {
    let tx = Transaction::new_unchecked(db, TransactionBehavior::Immediate)?;
    tx.execute_batch("
        CREATE TABLE IF NOT EXISTS retention_settings (
            id INTEGER PRIMARY KEY CHECK(id=1), revision INTEGER NOT NULL, policy_json TEXT NOT NULL,
            last_cleanup_json TEXT, next_cleanup_at_ms INTEGER NOT NULL DEFAULT 0
        );
        INSERT OR IGNORE INTO retention_settings(id, revision, policy_json) VALUES (1, 0, '{}');
        CREATE TABLE IF NOT EXISTS retention_audit (
            revision INTEGER PRIMARY KEY, changed_at_ms INTEGER NOT NULL,
            actor TEXT NOT NULL, policy_json TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS relay_admins (
            id TEXT PRIMARY KEY, name TEXT NOT NULL, token_hash BLOB UNIQUE NOT NULL, expires_at_ms INTEGER NOT NULL
        );
        CREATE TABLE IF NOT EXISTS event_fingerprints (seq INTEGER PRIMARY KEY, digest BLOB NOT NULL);
        CREATE TABLE IF NOT EXISTS payload_size (id INTEGER PRIMARY KEY CHECK(id=1), bytes INTEGER NOT NULL);
        CREATE TRIGGER IF NOT EXISTS payload_insert AFTER INSERT ON events BEGIN
            UPDATE payload_size SET bytes=bytes+length(CAST(new.event_json AS BLOB)) WHERE id=1;
        END;
        CREATE TRIGGER IF NOT EXISTS payload_delete AFTER DELETE ON events BEGIN
            UPDATE payload_size SET bytes=bytes-length(CAST(old.event_json AS BLOB)) WHERE id=1;
            DELETE FROM event_fingerprints WHERE seq=old.seq;
        END;
    ")?;
    tx.execute(
        "INSERT INTO payload_size(id, bytes)
         SELECT 1, (SELECT COALESCE(sum(length(CAST(event_json AS BLOB))), 0) FROM events)
         WHERE NOT EXISTS(SELECT 1 FROM payload_size WHERE id=1)",
        [],
    )?;
    tx.commit()
}

pub fn load(db: &Connection) -> rusqlite::Result<Settings> {
    let (revision, text): (i64, String) = db.query_row(
        "SELECT revision, policy_json FROM retention_settings WHERE id=1",
        [],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    let policy = serde_json::from_str(&text).map_err(|err| {
        rusqlite::Error::FromSqlConversionFailure(1, rusqlite::types::Type::Text, Box::new(err))
    })?;
    Ok(Settings { revision, policy })
}

pub fn bytes(db: &Connection) -> rusqlite::Result<i64> {
    db.query_row("SELECT bytes FROM payload_size WHERE id=1", [], |r| {
        r.get(0)
    })
}

pub fn status(db: &Connection) -> rusqlite::Result<Status> {
    let settings = load(db)?;
    let (next, cleanup): (i64, Option<String>) = db.query_row(
        "SELECT next_cleanup_at_ms,last_cleanup_json FROM retention_settings WHERE id=1",
        [],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    let (pending, oldest, failed) = db.query_row(
        "SELECT count(*) FILTER(WHERE status='pending'),
         min(COALESCE(enqueued_at_ms, attempted_at_ms)) FILTER(WHERE status='pending'),
         count(*) FILTER(WHERE status='failed') FROM push_deliveries",
        [],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    )?;
    let db_file = db.path().filter(|name| !name.is_empty());
    let measure = |path: &str| std::fs::metadata(path).ok().map(|file| file.len());
    Ok(Status {
        event_bytes: bytes(db)?,
        database_bytes: db_file.and_then(measure),
        wal_bytes: db_file.and_then(|name| measure(&format!("{name}-wal"))),
        pending_deliveries: pending,
        oldest_pending_at_ms: oldest,
        failed_deliveries: failed,
        next_cleanup_at_ms: settings.policy.clean_active().then_some(next),
        last_cleanup: cleanup.and_then(|text| serde_json::from_str(&text).ok()),
        settings,
    })
}

pub fn authorize(db: &Connection, hash: &[u8; 32]) -> rusqlite::Result<Option<String>> {
    db.query_row(
        "SELECT id FROM relay_admins WHERE token_hash=?1 AND expires_at_ms>?2",
        params![hash, now()],
        |row| row.get(0),
    )
    .optional()
}

pub fn issue_admin(db: &Connection, name: &str) -> rusqlite::Result<Grant> {
    let id = Uuid::new_v4().to_string();
    let token = format!("{}{}", Uuid::new_v4().simple(), Uuid::new_v4().simple());
    let hash: [u8; 32] = Sha256::digest(token.as_bytes()).into();
    let expires_at_ms = now() + 90 * DAY_MS;
    db.execute(
        "INSERT INTO relay_admins VALUES (?1, ?2, ?3, ?4)",
        params![id, name, hash, expires_at_ms],
    )?;
    Ok(Grant {
        id,
        token,
        expires_at_ms,
    })
}

pub fn revoke_admin(db: &Connection, id: Uuid) -> rusqlite::Result<bool> {
    Ok(db.execute("DELETE FROM relay_admins WHERE id=?1", [id.to_string()])? != 0)
}

pub fn admins(db: &Connection) -> rusqlite::Result<Vec<serde_json::Value>> {
    db.prepare("SELECT id, name, expires_at_ms FROM relay_admins ORDER BY expires_at_ms")?
        .query_map([], |row| {
            Ok(serde_json::json!({
                "id":row.get::<_, String>(0)?, "name":row.get::<_, String>(1)?,
                "expires_at_ms":row.get::<_, i64>(2)?
            }))
        })?
        .collect()
}

pub fn audit(db: &Connection) -> rusqlite::Result<Vec<serde_json::Value>> {
    db.prepare("SELECT revision, changed_at_ms, actor, policy_json FROM retention_audit ORDER BY revision DESC LIMIT 100")?
        .query_map([], |row| {
            let raw: String = row.get(3)?;
            let policy: serde_json::Value = serde_json::from_str(&raw).map_err(|err| {
                rusqlite::Error::FromSqlConversionFailure(3, rusqlite::types::Type::Text, Box::new(err))
            })?;
            Ok(serde_json::json!({"revision":row.get::<_, i64>(0)?, "changed_at_ms":row.get::<_, i64>(1)?,
                "actor":row.get::<_, String>(2)?, "policy":policy}))
        })?
        .collect()
}

pub fn preview(db: &Connection, policy: &Policy) -> rusqlite::Result<Impact> {
    selection(
        db,
        policy.keep_days.map(cutoff),
        policy.max_events,
        policy.max_event_bytes,
        policy.delivery_days.map(cutoff),
        false,
    )
}

pub fn save(
    db: &Connection,
    request: Update,
    admin_hash: Option<&[u8; 32]>,
) -> Result<Settings, SaveError> {
    if !request.policy.validate() || request.expected_revision < 0 {
        return Err(SaveError::Invalid);
    }
    let tx = Transaction::new_unchecked(db, TransactionBehavior::Immediate)?;
    let actor = match admin_hash {
        Some(hash) => authorize(&tx, hash)?.ok_or(SaveError::Unauthorized)?,
        None => String::from("local-cli"),
    };
    let current = load(&tx)?;
    if current.revision != request.expected_revision {
        return Err(SaveError::Stale);
    }
    if request.policy == current.policy {
        return Ok(current);
    }
    let impact = preview(&tx, &request.policy)?;
    if !request.confirm_cleanup && (impact.events > 0 || impact.deliveries > 0) {
        return Err(SaveError::Confirmation);
    }
    let revision = current.revision + 1;
    let json = as_json(&request.policy)?;
    tx.execute("UPDATE retention_settings SET revision=?1, policy_json=?2, next_cleanup_at_ms=?3 WHERE id=1",
               params![revision,json,now()])?;
    tx.execute(
        "INSERT INTO retention_audit VALUES (?1,?2,?3,?4)",
        params![revision, now(), actor, json],
    )?;
    tx.commit()?;
    Ok(Settings {
        revision,
        policy: request.policy,
    })
}

fn as_json<T: Serialize>(value: &T) -> rusqlite::Result<String> {
    serde_json::to_string(value)
        .map_err(|err| rusqlite::Error::ToSqlConversionFailure(Box::new(err)))
}

pub fn run_due(db: &Connection) -> rusqlite::Result<()> {
    let tx = Transaction::new_unchecked(db, TransactionBehavior::Immediate)?;
    let next: i64 = tx.query_row(
        "SELECT next_cleanup_at_ms FROM retention_settings WHERE id=1",
        [],
        |row| row.get(0),
    )?;
    let time = now();
    let policy = load(&tx)?.policy;
    if time < next || !policy.clean_active() {
        return Ok(());
    }
    let result = selection(
        &tx,
        policy.keep_days.map(cutoff),
        policy.max_events,
        policy.max_event_bytes,
        policy.delivery_days.map(cutoff),
        true,
    )?;
    tx.execute(
        "UPDATE retention_settings SET next_cleanup_at_ms=?1,last_cleanup_json=?2 WHERE id=1",
        params![
            time + INTERVAL_MS,
            as_json(&serde_json::json!({"at_ms":time,"impact":result}))?
        ],
    )?;
    tx.commit()
}

// Age and count are independent limits. The byte window is evaluated over the newest eligible rows.
pub fn selection(
    db: &Connection,
    older_than: Option<i64>,
    keep_last: Option<i64>,
    payload_budget: Option<i64>,
    delivery_cutoff: Option<i64>,
    apply: bool,
) -> rusqlite::Result<Impact> {
    db.execute_batch("CREATE TEMP TABLE IF NOT EXISTS retention_selection(id TEXT PRIMARY KEY, seq INTEGER NOT NULL);
                      DELETE FROM retention_selection;")?;
    if let Some(cutoff) = older_than {
        db.execute(
            "INSERT INTO retention_selection SELECT id,seq FROM events WHERE received_at_ms < ?1",
            [cutoff],
        )?;
    }
    if let Some(payload_budget) = payload_budget {
        db.execute(
            "INSERT INTO retention_selection
         WITH eligible AS (
             SELECT id, seq, row_number() OVER w AS rank,
                 sum(length(CAST(event_json AS BLOB))) OVER w AS bytes
             FROM events WHERE ?1 IS NULL OR received_at_ms >= ?1
             WINDOW w AS (ORDER BY seq DESC ROWS UNBOUNDED PRECEDING)
         )
         SELECT id,seq FROM eligible WHERE (?2 IS NOT NULL AND rank > ?2)
                                          OR bytes > ?3",
            params![older_than, keep_last, payload_budget],
        )?;
    } else if let Some(keep_last) = keep_last {
        db.execute(
            "INSERT INTO retention_selection SELECT id,seq FROM events
             WHERE ?1 IS NULL OR received_at_ms >= ?1 ORDER BY seq DESC LIMIT -1 OFFSET ?2",
            params![older_than, keep_last],
        )?;
    }
    let (events, event_bytes) = db.query_row(
        "SELECT count(*),COALESCE(sum(length(CAST(e.event_json AS BLOB))),0)
         FROM retention_selection s JOIN events e USING(seq)",
        [],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    let deliveries = db.query_row(
        "SELECT count(*) FROM push_deliveries WHERE event_id IN (SELECT id FROM retention_selection)
         OR (?1 IS NOT NULL AND attempted_at_ms < ?1 AND status != 'pending')",
        [delivery_cutoff], |r| r.get(0),
    )?;
    let oldest_retained_at_ms = db.query_row(
        "SELECT min(received_at_ms) FROM events WHERE seq NOT IN (SELECT seq FROM retention_selection)",
        [], |r| r.get(0),
    )?;
    if apply {
        db.execute(
            "DELETE FROM push_deliveries WHERE event_id IN (SELECT id FROM retention_selection)
             OR (?1 IS NOT NULL AND attempted_at_ms < ?1 AND status != 'pending')",
            [delivery_cutoff],
        )?;
        db.execute_batch(
            "
            DELETE FROM inbox_ops WHERE event_id IN (SELECT id FROM retention_selection);
            DELETE FROM inbox_state WHERE event_id IN (SELECT id FROM retention_selection);
            DELETE FROM event_summaries WHERE seq IN (SELECT seq FROM retention_selection);
            DELETE FROM events WHERE seq IN (SELECT seq FROM retention_selection);
        ",
        )?;
    }
    db.execute_batch("DROP TABLE retention_selection")?;
    Ok(Impact {
        events,
        event_bytes,
        deliveries,
        oldest_retained_at_ms,
    })
}
