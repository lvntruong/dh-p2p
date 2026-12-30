use std::{
    fs,
    io::{self, Write},
    path::Path,
    sync::{Mutex, MutexGuard},
};

use aes_gcm::{
    aead::{Aead, OsRng, Payload},
    AeadCore, Aes256Gcm, KeyInit,
};
use rusqlite::{params, Connection, OptionalExtension};
use serde::Serialize;

pub type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

const SCHEMA: &str = "
    PRAGMA foreign_keys = ON;
    PRAGMA journal_mode = WAL;
    CREATE TABLE IF NOT EXISTS settings (
        key TEXT PRIMARY KEY,
        value TEXT NOT NULL
    );
    CREATE TABLE IF NOT EXISTS devices (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        name TEXT NOT NULL,
        serial TEXT NOT NULL UNIQUE,
        username TEXT NOT NULL,
        password BLOB NOT NULL,
        relay INTEGER NOT NULL
    );
    CREATE TABLE IF NOT EXISTS channels (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        device_id INTEGER NOT NULL REFERENCES devices(id) ON DELETE CASCADE,
        number INTEGER NOT NULL,
        name TEXT NOT NULL,
        codec TEXT NOT NULL DEFAULT '',
        UNIQUE (device_id, number)
    );
";

/// Never serialized: the password must not leave the server.
#[derive(Clone, PartialEq, Debug)]
pub struct Device {
    pub id: i64,
    pub name: String,
    pub serial: String,
    pub username: String,
    pub password: String,
    pub relay: bool,
}

#[derive(Clone, Serialize, PartialEq, Debug)]
pub struct Channel {
    pub id: i64,
    #[serde(skip)]
    pub device_id: i64,
    pub number: u16,
    pub name: String,
    pub codec: String,
}

pub struct Db {
    connection: Mutex<Connection>,
    cipher: Aes256Gcm,
}

/// Read the encryption key, creating it on the first run. It is kept apart from
/// the database, so a copy of the database alone does not reveal any password.
pub fn load_key(path: &Path) -> io::Result<[u8; 32]> {
    use std::os::unix::fs::OpenOptionsExt;

    match fs::read(path) {
        Ok(key) => key
            .try_into()
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "Invalid key file")),
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            let key: [u8; 32] = Aes256Gcm::generate_key(OsRng).into();
            fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(path)?
                .write_all(&key)?;
            Ok(key)
        }
        Err(e) => Err(e),
    }
}

impl Db {
    pub fn open(connection: Connection, key: &[u8; 32]) -> Result<Db> {
        connection.execute_batch(SCHEMA)?;

        Ok(Db {
            connection: Mutex::new(connection),
            cipher: Aes256Gcm::new(key.into()),
        })
    }

    fn lock(&self) -> MutexGuard<'_, Connection> {
        self.connection.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// The serial is authenticated along, so passwords cannot be swapped around.
    fn encrypt(&self, password: &str, serial: &str) -> Result<Vec<u8>> {
        let nonce = Aes256Gcm::generate_nonce(&mut OsRng);
        let payload = Payload {
            msg: password.as_bytes(),
            aad: serial.as_bytes(),
        };
        let encrypted = self
            .cipher
            .encrypt(&nonce, payload)
            .map_err(|_| "Cannot encrypt the password")?;
        Ok([nonce.as_slice(), &encrypted].concat())
    }

    fn decrypt(&self, data: &[u8], serial: &str) -> Result<String> {
        if data.len() < 12 {
            return Err("Invalid stored password".into());
        }
        let (nonce, msg) = data.split_at(12);
        let payload = Payload {
            msg,
            aad: serial.as_bytes(),
        };
        let password = self
            .cipher
            .decrypt(nonce.into(), payload)
            .map_err(|_| "Cannot decrypt the password, the key file does not match")?;
        Ok(String::from_utf8(password)?)
    }

    pub fn setting(&self, key: &str) -> Result<Option<String>> {
        Ok(self
            .lock()
            .query_row("SELECT value FROM settings WHERE key = ?", [key], |r| {
                r.get(0)
            })
            .optional()?)
    }

    /// Returns false if the setting already exists.
    pub fn init_setting(&self, key: &str, value: &str) -> Result<bool> {
        let sql = "INSERT OR IGNORE INTO settings (key, value) VALUES (?, ?)";
        Ok(self.lock().execute(sql, [key, value])? > 0)
    }

    pub fn devices(&self) -> Result<Vec<Device>> {
        let rows = {
            let connection = self.lock();
            let mut statement = connection.prepare(
                "SELECT id, name, serial, username, password, relay FROM devices ORDER BY id",
            )?;
            let rows = statement.query_map([], |r| {
                let password: Vec<u8> = r.get(4)?;
                Ok((
                    Device {
                        id: r.get(0)?,
                        name: r.get(1)?,
                        serial: r.get(2)?,
                        username: r.get(3)?,
                        password: String::new(),
                        relay: r.get(5)?,
                    },
                    password,
                ))
            })?;
            rows.collect::<rusqlite::Result<Vec<_>>>()?
        };

        rows.into_iter()
            .map(|(mut device, password)| {
                device.password = self.decrypt(&password, &device.serial)?;
                Ok(device)
            })
            .collect()
    }

    pub fn device(&self, id: i64) -> Result<Option<Device>> {
        Ok(self.devices()?.into_iter().find(|d| d.id == id))
    }

    /// Insert the device, or update it if it has an id. Returns the id.
    pub fn save_device(&self, device: &Device) -> Result<i64> {
        let password = self.encrypt(&device.password, &device.serial)?;
        let connection = self.lock();
        let values = params![
            device.name,
            device.serial,
            device.username,
            password,
            device.relay
        ];

        if device.id == 0 {
            connection.execute(
                "INSERT INTO devices (name, serial, username, password, relay)
                 VALUES (?, ?, ?, ?, ?)",
                values,
            )?;
            return Ok(connection.last_insert_rowid());
        }

        connection.execute(
            "UPDATE devices SET name = ?1, serial = ?2, username = ?3, password = ?4, relay = ?5
             WHERE id = ?6",
            params![
                device.name,
                device.serial,
                device.username,
                password,
                device.relay,
                device.id
            ],
        )?;
        Ok(device.id)
    }

    pub fn delete_device(&self, id: i64) -> Result<()> {
        self.lock()
            .execute("DELETE FROM devices WHERE id = ?", [id])?;
        Ok(())
    }

    pub fn channels(&self) -> Result<Vec<Channel>> {
        let connection = self.lock();
        let mut statement = connection.prepare(
            "SELECT id, device_id, number, name, codec FROM channels ORDER BY device_id, number",
        )?;
        let rows = statement.query_map([], |r| {
            Ok(Channel {
                id: r.get(0)?,
                device_id: r.get(1)?,
                number: r.get(2)?,
                name: r.get(3)?,
                codec: r.get(4)?,
            })
        })?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    /// Add a channel. One that is already there keeps its name.
    pub fn add_channel(&self, device_id: i64, number: u16, name: &str, codec: &str) -> Result<()> {
        self.lock().execute(
            "INSERT INTO channels (device_id, number, name, codec) VALUES (?, ?, ?, ?)
             ON CONFLICT (device_id, number) DO UPDATE SET codec = excluded.codec
             WHERE excluded.codec != ''",
            params![device_id, number, name, codec],
        )?;
        Ok(())
    }

    pub fn rename_channel(&self, id: i64, name: &str) -> Result<()> {
        self.lock()
            .execute("UPDATE channels SET name = ? WHERE id = ?", params![name, id])?;
        Ok(())
    }

    pub fn delete_channel(&self, id: i64) -> Result<()> {
        self.lock()
            .execute("DELETE FROM channels WHERE id = ?", [id])?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn db(key: u8) -> Db {
        Db::open(Connection::open_in_memory().unwrap(), &[key; 32]).unwrap()
    }

    fn device() -> Device {
        Device {
            id: 0,
            name: "Home".into(),
            serial: "SERIAL123".into(),
            username: "admin".into(),
            password: "p@ss word".into(),
            relay: true,
        }
    }

    #[test]
    fn devices_are_saved_and_updated() {
        let db = db(1);
        let mut device = device();
        device.id = db.save_device(&device).unwrap();
        assert_eq!(db.devices().unwrap(), [device.clone()]);

        device.password = "changed".into();
        device.relay = false;
        db.save_device(&device).unwrap();
        assert_eq!(db.device(device.id).unwrap(), Some(device));
    }

    #[test]
    fn passwords_are_encrypted_at_rest() {
        let mut db = db(1);
        db.save_device(&device()).unwrap();
        let stored: Vec<u8> = db
            .lock()
            .query_row("SELECT password FROM devices", [], |r| r.get(0))
            .unwrap();
        assert!(!stored.windows(4).any(|w| w == b"p@ss"));

        db.cipher = Aes256Gcm::new(&[2; 32].into());
        assert!(db.devices().is_err());
    }

    #[test]
    fn rescanning_keeps_channel_names() {
        let db = db(1);
        let id = db.save_device(&device()).unwrap();
        db.add_channel(id, 1, "Channel 1", "H264").unwrap();
        let channel = db.channels().unwrap().remove(0);
        db.rename_channel(channel.id, "Gate").unwrap();
        db.add_channel(id, 1, "Channel 1", "H265").unwrap();

        let channels = db.channels().unwrap();
        assert_eq!(channels.len(), 1);
        assert_eq!(channels[0].name, "Gate");
        assert_eq!(channels[0].codec, "H265");
    }

    #[test]
    fn deleting_a_device_deletes_its_channels() {
        let db = db(1);
        let id = db.save_device(&device()).unwrap();
        db.add_channel(id, 1, "Channel 1", "").unwrap();
        db.delete_device(id).unwrap();
        assert!(db.channels().unwrap().is_empty());
    }

    #[test]
    fn key_is_created_once() {
        let path = std::env::temp_dir().join(format!("dh-key-{}", rand::random::<u64>()));
        let key = load_key(&path).unwrap();
        assert_eq!(load_key(&path).unwrap(), key);
        fs::remove_file(path).unwrap();
    }
}
