//! Missed events on disk, one pair of files per broadcaster in DATA_DIR, the same files the Node relay
//! keeps, so a data folder moves between them:
//!   <id>.jsonl  the signed envelopes, one per line, appended as they arrive
//!   <id>.json   the Kick subscriptions this relay holds for the channel
//! Memory keeps only each message's id, time and type; the envelopes are read back for a replay.
use crate::events::{self, CHAT, Mask};
use indexmap::{IndexMap, IndexSet};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;
use std::fs::{self, OpenOptions};
use std::io::{self, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Sub {
    pub id: String,
    pub owned: bool,
}

pub struct Entry {
    pub time: i64,
    pub kind: u8,
}

pub struct Room {
    pub id: u64,
    pub index: IndexMap<String, Entry>,
    chat: IndexSet<String>,
    lines: usize,
    pub subs: BTreeMap<String, Sub>,
    pub last_event_at: i64,
}

impl Room {
    fn new(id: u64) -> Room {
        Room {
            id,
            index: IndexMap::new(),
            chat: IndexSet::new(),
            lines: 0,
            subs: BTreeMap::new(),
            last_event_at: 0,
        }
    }
}

pub struct Store {
    dir: PathBuf,
    cap: usize,
    ttl: i64,
    slack: usize,
    pub rooms: std::collections::HashMap<u64, Room>,
}

/// One kept line: its id, time and type, or None when it is damaged.
fn parse(line: &str) -> Option<(String, i64, u8)> {
    let item: Value = serde_json::from_str(line).ok()?;
    let id = item["id"].as_str()?.to_owned();
    let time = parse_time(item["time"].as_str()?)?;
    let kind = events::index(item["eventType"].as_str().unwrap_or(""))?;
    Some((id, time, kind))
}

/// Milliseconds since 1970 for an RFC 3339 time.
pub fn parse_time(text: &str) -> Option<i64> {
    let at =
        time::OffsetDateTime::parse(text, &time::format_description::well_known::Rfc3339).ok()?;
    Some((at.unix_timestamp_nanos() / 1_000_000) as i64)
}

fn replace(path: &Path, data: &[u8]) -> io::Result<()> {
    let tmp = path.with_extension("tmp");
    let mut file = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(&tmp)?;
    file.write_all(data)?;
    fs::rename(tmp, path)
}

impl Store {
    pub fn open(dir: &Path, cap: usize, ttl: i64) -> io::Result<Store> {
        fs::create_dir_all(dir)?;
        fs::set_permissions(dir, std::os::unix::fs::PermissionsExt::from_mode(0o700))?;
        let mut store = Store {
            dir: dir.to_owned(),
            cap,
            ttl,
            slack: (cap >> 3).max(16),
            rooms: Default::default(),
        };
        let mut ids = std::collections::BTreeSet::new();
        for entry in fs::read_dir(dir)? {
            let name = entry?.file_name();
            let name = name.to_string_lossy();
            let stem = name
                .strip_suffix(".jsonl")
                .or_else(|| name.strip_suffix(".json"));
            if let Some(id) = stem
                .filter(|s| !s.starts_with('0'))
                .and_then(|s| s.parse::<u64>().ok())
            {
                ids.insert(id);
            }
        }
        for id in ids {
            let mut room = Room::new(id);
            if let Ok(text) = fs::read_to_string(store.meta(id)) {
                // A damaged record: the next desktop subscribes again.
                #[derive(Deserialize)]
                struct Meta {
                    subscriptions: BTreeMap<String, Sub>,
                }
                if let Ok(meta) = serde_json::from_str::<Meta>(&text) {
                    room.subs = meta.subscriptions;
                }
            }
            for line in store.lines(id)? {
                if let Some((mid, time, kind)) = parse(&line) {
                    remember(&mut room, mid, time, kind);
                }
            }
            store.trim(&mut room);
            // Rewrite on start: this also drops a line cut short by a crash, so appends stay whole.
            if store.log(id).exists() {
                store.compact(&mut room)?;
            }
            store.rooms.insert(id, room);
        }
        Ok(store)
    }

    fn log(&self, id: u64) -> PathBuf {
        self.dir.join(format!("{id}.jsonl"))
    }

    fn meta(&self, id: u64) -> PathBuf {
        self.dir.join(format!("{id}.json"))
    }

    fn lines(&self, id: u64) -> io::Result<Vec<String>> {
        match fs::read_to_string(self.log(id)) {
            Ok(text) => Ok(text
                .split('\n')
                .filter(|l| !l.is_empty())
                .map(str::to_owned)
                .collect()),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(vec![]),
            Err(e) => Err(e),
        }
    }

    fn compact(&self, room: &mut Room) -> io::Result<()> {
        let mut kept = String::new();
        let mut count = 0;
        for line in self.lines(room.id)? {
            if parse(&line).is_some_and(|(id, ..)| room.index.contains_key(&id)) {
                kept.push_str(&line);
                kept.push('\n');
                count += 1;
            }
        }
        replace(&self.log(room.id), kept.as_bytes())?;
        room.lines = count;
        Ok(())
    }

    /// Chat is far more frequent than the rest, so it makes room first.
    fn trim(&self, room: &mut Room) {
        while room.index.len() > self.cap {
            let id = match room.chat.first() {
                Some(id) => id.clone(),
                None => room
                    .index
                    .first()
                    .map(|(id, _)| id.clone())
                    .expect("not empty"),
            };
            room.index.shift_remove(&id);
            room.chat.shift_remove(&id);
        }
    }

    pub fn room(&mut self, id: u64) -> &mut Room {
        self.rooms.entry(id).or_insert_with(|| Room::new(id))
    }

    pub fn append(
        &mut self,
        id: u64,
        mid: &str,
        time: i64,
        kind: u8,
        data: &str,
    ) -> io::Result<()> {
        let path = self.log(id);
        let mut file = OpenOptions::new()
            .append(true)
            .create(true)
            .mode(0o600)
            .open(path)?;
        file.write_all(format!("{data}\n").as_bytes())?;
        let slack = self.slack;
        let mut room = self.rooms.remove(&id).unwrap_or_else(|| Room::new(id));
        room.lines += 1;
        remember(&mut room, mid.to_owned(), time, kind);
        self.trim(&mut room);
        let result = if room.lines > room.index.len() + slack {
            self.compact(&mut room)
        } else {
            Ok(())
        };
        self.rooms.insert(id, room);
        result
    }

    /// Kept envelopes after `cursor` (all of them when it is unknown), oldest first.
    pub fn replay(
        &self,
        id: u64,
        cursor: Option<&str>,
        mask: Mask,
        now: i64,
    ) -> io::Result<Vec<String>> {
        let Some(room) = self.rooms.get(&id) else {
            return Ok(vec![]);
        };
        let mut skipping = cursor.is_some_and(|c| room.index.contains_key(c));
        let mut out = vec![];
        for line in self.lines(id)? {
            let Some((mid, ..)) = parse(&line) else {
                continue;
            };
            let Some(entry) = room.index.get(&mid) else {
                continue;
            };
            if skipping {
                skipping = Some(mid.as_str()) != cursor;
            } else if entry.time > now - self.ttl && mask.has(entry.kind) {
                out.push(line);
            }
        }
        Ok(out)
    }

    pub fn save_subscriptions(&self, id: u64) -> io::Result<()> {
        let subs = self.rooms.get(&id).map(|r| &r.subs);
        match subs.filter(|s| !s.is_empty()) {
            Some(subs) => {
                let data = serde_json::to_vec(&serde_json::json!({ "subscriptions": subs }))?;
                replace(&self.meta(id), &data)
            }
            None => remove(&self.meta(id)),
        }
    }

    /// Drops expired events, and the broadcaster once nothing is left to keep.
    pub fn sweep(&mut self, id: u64, busy: bool, now: i64) -> io::Result<()> {
        let Some(mut room) = self.rooms.remove(&id) else {
            return Ok(());
        };
        let before = room.index.len();
        let ttl = self.ttl;
        room.index.retain(|_, e| e.time > now - ttl);
        let index = &room.index;
        room.chat.retain(|id| index.contains_key(id));
        let result = if room.index.len() != before {
            self.compact(&mut room)
        } else {
            Ok(())
        };
        if !busy && room.index.is_empty() && room.subs.is_empty() {
            remove(&self.log(id))?;
            remove(&self.meta(id))?;
        } else {
            self.rooms.insert(id, room);
        }
        result
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }
}

fn remember(room: &mut Room, id: String, time: i64, kind: u8) {
    if kind == CHAT {
        room.chat.insert(id.clone());
    }
    room.index.insert(id, Entry { time, kind });
    room.last_event_at = room.last_event_at.max(time);
}

fn remove(path: &Path) -> io::Result<()> {
    match fs::remove_file(path) {
        Err(e) if e.kind() != io::ErrorKind::NotFound => Err(e),
        _ => Ok(()),
    }
}
