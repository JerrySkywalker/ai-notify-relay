use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::time::{SystemTime, UNIX_EPOCH};
use uuid::Uuid;

const INVITATION_LIFETIME: i64 = 5 * 60 * 1000;
const DEVICE_LIFETIME: i64 = 90 * 24 * 60 * 60 * 1000;

#[derive(Clone, Copy, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Role {
    #[default]
    Reader,
    Inbox,
}

impl Role {
    fn as_str(self) -> &'static str {
        match self {
            Self::Reader => "reader",
            Self::Inbox => "inbox",
        }
    }
}

#[derive(Serialize)]
pub struct Invite {
    pub code: String,
    pub expires_at_ms: i64,
}

#[derive(Serialize)]
pub struct Enrolled {
    pub device_id: String,
    pub token: String,
    pub role: String,
    pub expires_at_ms: i64,
}

#[derive(Serialize)]
pub struct Device {
    pub id: String,
    pub name: String,
    pub role: String,
    pub expires_at_ms: i64,
}

pub fn migrate(db: &Connection) -> rusqlite::Result<()> {
    db.execute_batch(
        "CREATE TABLE IF NOT EXISTS device_invites (
            hash BLOB PRIMARY KEY, role TEXT NOT NULL, expires INTEGER NOT NULL
        );
        CREATE TABLE IF NOT EXISTS enrolled_devices (
            id TEXT PRIMARY KEY, name TEXT NOT NULL, role TEXT NOT NULL,
            token_hash BLOB NOT NULL UNIQUE, expires INTEGER NOT NULL
        );",
    )
}

fn now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

fn random_token() -> String {
    format!("{}{}", Uuid::new_v4().simple(), Uuid::new_v4().simple())
}

fn hash(token: &str) -> [u8; 32] {
    Sha256::digest(token.as_bytes()).into()
}

pub fn create(db: &Connection, role: Role) -> rusqlite::Result<Option<Invite>> {
    let tx = Transaction::new_unchecked(db, TransactionBehavior::Immediate)?;
    let time = now();
    tx.execute("DELETE FROM device_invites WHERE expires <= ?1", [time])?;
    let code = random_token();
    let expires_at_ms = time + INVITATION_LIFETIME;
    let created = tx.execute(
        "INSERT INTO device_invites(hash, role, expires) SELECT ?1, ?2, ?3
         WHERE (SELECT count(*) FROM device_invites) < 64",
        params![hash(&code), role.as_str(), expires_at_ms],
    )? == 1;
    tx.commit()?;
    Ok(created.then_some(Invite {
        code,
        expires_at_ms,
    }))
}

pub fn redeem(db: &Connection, code: &str, name: &str) -> rusqlite::Result<Option<Enrolled>> {
    let tx = Transaction::new_unchecked(db, TransactionBehavior::Immediate)?;
    let time = now();
    let role: Option<String> = tx
        .query_row(
            "DELETE FROM device_invites WHERE hash = ?1 AND expires > ?2 RETURNING role",
            params![hash(code), time],
            |row| row.get(0),
        )
        .optional()?;
    let Some(role) = role else { return Ok(None) };
    let device_id = Uuid::new_v4().to_string();
    let token = random_token();
    let expires_at_ms = time + DEVICE_LIFETIME;
    tx.execute(
        "INSERT INTO enrolled_devices(id, name, role, token_hash, expires) VALUES (?1, ?2, ?3, ?4, ?5)",
        params![device_id, name, role, hash(&token), expires_at_ms],
    )?;
    tx.commit()?;
    Ok(Some(Enrolled {
        device_id,
        token,
        role,
        expires_at_ms,
    }))
}

pub fn reader(db: &Connection, hash: &[u8; 32]) -> rusqlite::Result<Option<(String, bool)>> {
    db.query_row(
        "SELECT id, role = 'inbox' FROM enrolled_devices WHERE token_hash = ?1 AND expires > ?2",
        params![hash, now()],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )
    .optional()
}

pub fn renew(db: &Connection, hash: &[u8; 32]) -> rusqlite::Result<Option<i64>> {
    let now = now();
    db.query_row(
        "UPDATE enrolled_devices
         SET expires=CASE WHEN expires <= ?3 THEN ?4 ELSE expires END
         WHERE token_hash=?1 AND expires>?2 RETURNING expires",
        params![hash, now, now + 14 * 86_400_000, now + DEVICE_LIFETIME],
        |row| row.get(0),
    )
    .optional()
}

pub fn devices(db: &Connection) -> rusqlite::Result<Vec<Device>> {
    db.prepare("SELECT id, name, role, expires FROM enrolled_devices ORDER BY expires DESC")?
        .query_map([], |row| {
            Ok(Device {
                id: row.get(0)?,
                name: row.get(1)?,
                role: row.get(2)?,
                expires_at_ms: row.get(3)?,
            })
        })?
        .collect()
}

pub fn revoke(db: &Connection, id: Uuid) -> rusqlite::Result<bool> {
    let tx = Transaction::new_unchecked(db, TransactionBehavior::Immediate)?;
    let id = id.to_string();
    let changed = tx.execute("DELETE FROM enrolled_devices WHERE id = ?1", [&id])?;
    if changed != 0 {
        tx.execute(
            "DELETE FROM push_deliveries WHERE status = 'pending' AND token IN
             (SELECT token FROM push_devices WHERE device_id = ?1)",
            [&id],
        )?;
        tx.execute("DELETE FROM push_devices WHERE device_id = ?1", [&id])?;
    }
    tx.commit()?;
    Ok(changed != 0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::Store;

    #[test]
    fn invitations_are_single_use_and_credentials_are_scoped_and_revocable() {
        let db = Store::open(std::path::Path::new(":memory:")).unwrap();
        let invite = create(&db.db, Role::Inbox).unwrap().unwrap();
        let device = redeem(&db.db, &invite.code, "phone").unwrap().unwrap();
        assert_eq!(device.role, "inbox");
        assert!(
            redeem(&db.db, &invite.code, "second phone")
                .unwrap()
                .is_none()
        );
        assert_eq!(
            reader(&db.db, &hash(&device.token)).unwrap(),
            Some((device.device_id.clone(), true))
        );
        assert!(
            db.register_device(&device.device_id, "test-push", "fcm", "test.app")
                .unwrap()
        );
        assert!(
            !db.register_device("other", "test-push", "fcm", "test.app")
                .unwrap()
        );
        assert!(revoke(&db.db, Uuid::parse_str(&device.device_id).unwrap()).unwrap());
        assert!(reader(&db.db, &hash(&device.token)).unwrap().is_none());
        assert!(db.push_devices().unwrap().is_empty());
    }

    #[test]
    fn expired_invitations_and_credentials_are_rejected() {
        let db = Store::open(std::path::Path::new(":memory:")).unwrap();
        let expired = create(&db.db, Role::Reader).unwrap().unwrap();
        db.db
            .execute("UPDATE device_invites SET expires = 0", [])
            .unwrap();
        assert!(redeem(&db.db, &expired.code, "phone").unwrap().is_none());
        let invite = create(&db.db, Role::Reader).unwrap().unwrap();
        let device = redeem(&db.db, &invite.code, "phone").unwrap().unwrap();
        assert_eq!(
            reader(&db.db, &hash(&device.token)).unwrap(),
            Some((device.device_id, false))
        );
        db.db
            .execute("UPDATE enrolled_devices SET expires = 0", [])
            .unwrap();
        assert!(reader(&db.db, &hash(&device.token)).unwrap().is_none());
    }
}
