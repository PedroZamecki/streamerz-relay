//! Missed events on disk, one pair of files per broadcaster in DATA_DIR, the same files the Node relay
//! keeps, so a data folder moves between them:
//!   <id>.jsonl  the signed envelopes, one per line, appended as they arrive
//!   <id>.json   the Kick subscriptions this relay holds for the channel
//! Memory keeps only each message's id, time, type and place in the file; a replay reads the
//! envelopes back from there.
use crate::events::{self, CHAT, Mask};
use serde::{Deserialize, Serialize};
use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufRead, BufReader, Read, Seek, SeekFrom, Write};
use std::os::unix::fs::{FileExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Sub {
    pub id: String,
    pub owned: bool,
}

/// A message id: a ULID, in ASCII.
type Id = [u8; 26];

struct Entry {
    id: Id,
    kind: u8,
    /// The line's length and place in the file, without its end of line.
    len: u32,
    at: u64,
    time: i64,
}

impl Entry {
    /// Where the next line starts.
    fn end(&self) -> u64 {
        self.at + u64::from(self.len) + 1
    }
}

pub struct Room {
    id: u64,
    /// Oldest first, in the file's order.
    events: VecDeque<Entry>,
    ids: HashSet<Id>,
    chats: usize,
    /// Lines in the file, and where the next one goes.
    lines: usize,
    size: u64,
    pub subs: BTreeMap<String, Sub>,
    pub last_event_at: i64,
}

impl Room {
    fn new(id: u64) -> Room {
        Room {
            id,
            events: VecDeque::new(),
            ids: HashSet::new(),
            chats: 0,
            lines: 0,
            size: 0,
            subs: BTreeMap::new(),
            last_event_at: 0,
        }
    }

    /// How many events are kept.
    pub fn queued(&self) -> usize {
        self.events.len()
    }

    pub fn has(&self, id: &str) -> bool {
        self.ids.contains(id.as_bytes())
    }

    /// Notes the line that was just added at the end of the file.
    fn remember(&mut self, id: Id, time: i64, kind: u8, len: usize) {
        let entry = Entry {
            id,
            kind,
            len: len as u32,
            at: self.size,
            time,
        };
        self.lines += 1;
        self.size = entry.end();
        self.ids.insert(id);
        self.chats += usize::from(kind == CHAT);
        self.events.push_back(entry);
        self.last_event_at = self.last_event_at.max(time);
    }

    /// Chat is far more frequent than the rest, so it makes room first.
    fn trim(&mut self, cap: usize) {
        while self.events.len() > cap {
            let at = match self.chats {
                0 => None,
                _ => self.events.iter().position(|e| e.kind == CHAT),
            };
            let gone = self.events.remove(at.unwrap_or(0)).expect("not empty");
            self.ids.remove(&gone.id);
            self.chats -= usize::from(gone.kind == CHAT);
        }
    }
}

/// Kept envelopes to send again, read from the file one at a time.
#[derive(Default)]
pub struct Replay {
    file: Option<File>,
    lines: std::vec::IntoIter<(u64, u32)>,
}

impl Iterator for Replay {
    type Item = io::Result<String>;

    fn next(&mut self) -> Option<Self::Item> {
        let file = self.file.as_ref()?;
        for (at, len) in self.lines.by_ref() {
            let mut line = vec![0; len as usize];
            if let Err(e) = file.read_exact_at(&mut line, at) {
                return Some(Err(e));
            }
            // Anything else means the file was changed from outside.
            if line.starts_with(b"{")
                && line.ends_with(b"}")
                && let Ok(line) = String::from_utf8(line)
            {
                return Some(Ok(line));
            }
        }
        None
    }
}

pub struct Store {
    dir: PathBuf,
    cap: usize,
    ttl: i64,
    slack: usize,
    pub rooms: HashMap<u64, Room>,
}

/// One kept line: its id, time and type, or None when it is damaged.
fn parse(line: &[u8]) -> Option<(Id, i64, u8)> {
    #[derive(Deserialize)]
    struct Line<'a> {
        #[serde(borrow)]
        id: Cow<'a, str>,
        #[serde(borrow)]
        time: Cow<'a, str>,
        #[serde(borrow, rename = "eventType")]
        event_type: Cow<'a, str>,
    }
    let line: Line = serde_json::from_slice(line).ok()?;
    let id = line.id.as_bytes().try_into().ok()?;
    Some((
        id,
        parse_time(&line.time)?,
        events::index(&line.event_type)?,
    ))
}

/// Milliseconds since 1970 for an RFC 3339 time.
pub fn parse_time(text: &str) -> Option<i64> {
    let at =
        time::OffsetDateTime::parse(text, &time::format_description::well_known::Rfc3339).ok()?;
    Some((at.unix_timestamp_nanos() / 1_000_000) as i64)
}

/// An empty file beside `path`, to rename over it once it is whole.
fn create(path: &Path) -> io::Result<(File, PathBuf)> {
    let tmp = path.with_extension("tmp");
    let file = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(&tmp)?;
    Ok((file, tmp))
}

fn replace(path: &Path, data: &[u8]) -> io::Result<()> {
    let (mut file, tmp) = create(path)?;
    file.write_all(data)?;
    fs::rename(tmp, path)
}

impl Store {
    pub fn open(dir: &Path, cap: usize, ttl: i64) -> io::Result<Store> {
        fs::create_dir_all(dir)?;
        fs::set_permissions(dir, PermissionsExt::from_mode(0o700))?;
        let mut store = Store {
            dir: dir.to_owned(),
            cap,
            ttl,
            slack: (cap >> 3).max(16),
            rooms: HashMap::new(),
        };
        let mut ids = BTreeSet::new();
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
            store.load(&mut room)?;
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

    /// Reads the kept lines, and writes the file again when it holds anything else: a line cut short
    /// by a crash, or one with no room left.
    fn load(&self, room: &mut Room) -> io::Result<()> {
        let path = self.log(room.id);
        let mut file = match File::open(&path) {
            Ok(file) => BufReader::new(file),
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(e),
        };
        let mut line = Vec::new();
        loop {
            line.clear();
            let read = file.read_until(b'\n', &mut line)?;
            if read == 0 {
                break;
            }
            let ended = line.pop_if(|b| *b == b'\n').is_some();
            match parse(&line).filter(|(id, ..)| !room.ids.contains(id)) {
                Some((id, time, kind)) => {
                    room.remember(id, time, kind, line.len());
                    if !ended {
                        let mut file = OpenOptions::new().append(true).open(&path)?;
                        file.write_all(b"\n")?;
                        break;
                    }
                }
                None => {
                    room.lines += 1;
                    // Cut short by a crash: the next event is written over it, not after it.
                    if !ended {
                        break;
                    }
                    room.size += read as u64;
                }
            }
        }
        room.trim(self.cap);
        if room.lines > room.events.len() {
            self.compact(room);
        }
        Ok(())
    }

    /// Writes the file again with only the events still kept. When it can't, as on a full disk, the
    /// file as it is still serves, and a later call tries again.
    fn compact(&self, room: &mut Room) {
        if let Err(e) = self.rewrite(room) {
            eprintln!("could not compact the kept events: {:?}", e.kind());
        }
    }

    fn rewrite(&self, room: &mut Room) -> io::Result<()> {
        let path = self.log(room.id);
        let old = &File::open(&path)?;
        let (mut new, tmp) = create(&path)?;
        let (mut from, mut to) = (0, 0);
        // Neighbours are copied together, inside the kernel.
        let mut copy = |from: u64, to: u64| -> io::Result<()> {
            let mut old = old;
            old.seek(SeekFrom::Start(from))?;
            let copied = io::copy(&mut old.take(to - from), &mut new)?;
            // Cut from outside: what is left of it can't be told apart.
            if copied < to - from {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
            Ok(())
        };
        for entry in &room.events {
            if entry.at != to {
                copy(from, to)?;
                from = entry.at;
            }
            to = entry.end();
        }
        copy(from, to)?;
        fs::rename(tmp, path)?;
        room.lines = room.events.len();
        room.size = 0;
        for entry in &mut room.events {
            entry.at = room.size;
            room.size = entry.end();
        }
        Ok(())
    }

    pub fn room(&mut self, id: u64) -> &mut Room {
        self.rooms.entry(id).or_insert_with(|| Room::new(id))
    }

    /// Keeps an envelope whose id is a ULID and isn't kept yet.
    pub fn append(
        &mut self,
        id: u64,
        mid: &str,
        time: i64,
        kind: u8,
        data: &str,
    ) -> io::Result<()> {
        let mid = mid
            .as_bytes()
            .try_into()
            .map_err(|_| io::ErrorKind::InvalidInput)?;
        let file = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .open(self.log(id))?;
        let mut room = self.rooms.remove(&id).unwrap_or_else(|| Room::new(id));
        // At its place, not at the end: a line the full disk cut short is written over.
        let result = file.write_all_at(format!("{data}\n").as_bytes(), room.size);
        if result.is_ok() {
            room.remember(mid, time, kind, data.len());
            room.trim(self.cap);
            if room.lines > room.events.len() + self.slack {
                self.compact(&mut room);
            }
        }
        self.rooms.insert(id, room);
        result
    }

    /// Kept envelopes after `cursor` (all of them when it is unknown), oldest first. The file is
    /// opened here, so what is kept or dropped later doesn't change what comes out.
    pub fn replay(
        &self,
        id: u64,
        cursor: Option<&str>,
        mask: Mask,
        now: i64,
    ) -> io::Result<Replay> {
        let Some(room) = self.rooms.get(&id) else {
            return Ok(Replay::default());
        };
        let seen = cursor.and_then(|c| room.events.iter().position(|e| e.id == c.as_bytes()));
        let lines: Vec<(u64, u32)> = room
            .events
            .iter()
            .skip(seen.map_or(0, |at| at + 1))
            .filter(|e| e.time > now - self.ttl && mask.has(e.kind))
            .map(|e| (e.at, e.len))
            .collect();
        if lines.is_empty() {
            return Ok(Replay::default());
        }
        Ok(Replay {
            file: Some(File::open(self.log(id))?),
            lines: lines.into_iter(),
        })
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
        let before = room.events.len();
        let ttl = self.ttl;
        room.events.retain(|e| {
            let kept = e.time > now - ttl;
            if !kept {
                room.ids.remove(&e.id);
                room.chats -= usize::from(e.kind == CHAT);
            }
            kept
        });
        if room.events.len() != before {
            self.compact(&mut room);
        }
        if !busy && room.events.is_empty() && room.subs.is_empty() {
            remove(&self.log(id))?;
            remove(&self.meta(id))?;
        } else {
            self.rooms.insert(id, room);
        }
        Ok(())
    }
}

fn remove(path: &Path) -> io::Result<()> {
    match fs::remove_file(path) {
        Err(e) if e.kind() != io::ErrorKind::NotFound => Err(e),
        _ => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::events::FOLLOW;

    fn line(n: usize, kind: u8, note: &str) -> String {
        let kind = events::SUPPORTED[kind as usize];
        format!(
            r#"{{"id":"{}","time":"2026-01-01T00:00:00Z","eventType":"{kind}","body":"{note}"}}"#,
            id(n)
        )
    }

    fn id(n: usize) -> String {
        format!("01JFGT0Y9Z{n:016}")
    }

    fn add(store: &mut Store, n: usize, kind: u8) -> io::Result<()> {
        store.append(42, &id(n), 1000, kind, &line(n, kind, "é"))
    }

    fn all(store: &Store, cursor: Option<usize>) -> Vec<String> {
        let cursor = cursor.map(id);
        let lines = store.replay(42, cursor.as_deref(), Mask::ALL, 1000);
        lines.unwrap().map(Result::unwrap).collect()
    }

    fn lines(ids: &[usize]) -> Vec<String> {
        ids.iter().map(|n| line(*n, FOLLOW, "é")).collect()
    }

    #[test]
    fn damaged_lines_are_dropped_and_the_rest_is_kept() {
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("42.jsonl");
        let mut text = line(1, FOLLOW, "é").into_bytes();
        text.extend_from_slice(b"\n\xff\xfe\n\nnull\n");
        text.extend_from_slice(line(2, FOLLOW, "é").as_bytes());
        text.extend_from_slice(b"\n{\"id\":\"01JFG");
        fs::write(&log, text).unwrap();
        let mut store = Store::open(dir.path(), 10, 1000).unwrap();
        assert_eq!(all(&store, None), lines(&[1, 2]));
        add(&mut store, 3, FOLLOW).unwrap();
        assert_eq!(all(&store, Some(1)), lines(&[2, 3]));
        let kept = lines(&[1, 2, 3]).join("\n") + "\n";
        assert_eq!(fs::read_to_string(&log).unwrap(), kept);
        // Whole but for its end of line.
        fs::write(&log, kept.trim_end()).unwrap();
        let store = Store::open(dir.path(), 10, 1000).unwrap();
        assert_eq!(all(&store, None), lines(&[1, 2, 3]));
        assert_eq!(fs::read_to_string(&log).unwrap(), kept);
    }

    #[test]
    fn a_line_cut_short_by_a_full_disk_does_not_spoil_the_next_one() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = Store::open(dir.path(), 10, 1000).unwrap();
        add(&mut store, 1, FOLLOW).unwrap();
        let log = dir.path().join("42.jsonl");
        let mut file = OpenOptions::new().append(true).open(&log).unwrap();
        file.write_all(&line(2, FOLLOW, "é").as_bytes()[..50])
            .unwrap();
        add(&mut store, 2, FOLLOW).unwrap();
        assert_eq!(all(&store, None), lines(&[1, 2]));
        let store = Store::open(dir.path(), 10, 1000).unwrap();
        assert_eq!(all(&store, None), lines(&[1, 2]));
    }

    #[test]
    fn a_line_cut_short_by_a_crash_does_not_spoil_the_next_one_on_a_full_disk() {
        let dir = tempfile::tempdir().unwrap();
        // The file can't be written again without it.
        fs::create_dir(dir.path().join("42.tmp")).unwrap();
        let log = dir.path().join("42.jsonl");
        fs::write(&log, line(1, FOLLOW, "é") + "\n{\"id\":\"01JFG").unwrap();
        let mut store = Store::open(dir.path(), 10, 1000).unwrap();
        add(&mut store, 2, FOLLOW).unwrap();
        let store = Store::open(dir.path(), 10, 1000).unwrap();
        assert_eq!(all(&store, None), lines(&[1, 2]));
    }

    #[test]
    fn an_event_counts_as_kept_when_the_file_can_not_be_made_smaller() {
        let dir = tempfile::tempdir().unwrap();
        // Compacting writes to this name first.
        let tmp = dir.path().join("42.tmp");
        fs::create_dir(&tmp).unwrap();
        let mut store = Store::open(dir.path(), 2, 1000).unwrap();
        for n in 0..30 {
            add(&mut store, n, FOLLOW).unwrap();
        }
        assert_eq!(all(&store, None), lines(&[28, 29]));
        let mut store = Store::open(dir.path(), 2, 1000).unwrap();
        assert_eq!(all(&store, None), lines(&[28, 29]));
        fs::remove_dir(&tmp).unwrap();
        add(&mut store, 30, FOLLOW).unwrap();
        assert_eq!(all(&store, None), lines(&[29, 30]));
        let kept = fs::read_to_string(dir.path().join("42.jsonl")).unwrap();
        assert_eq!(kept, lines(&[29, 30]).join("\n") + "\n");
    }

    #[test]
    fn a_replay_is_not_changed_by_what_comes_after_it() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = Store::open(dir.path(), 4, 1000).unwrap();
        for n in 0..4 {
            add(&mut store, n, if n == 1 { CHAT } else { FOLLOW }).unwrap();
        }
        let replay = store.replay(42, None, Mask::FOLLOWS, 1000).unwrap();
        for n in 4..40 {
            add(&mut store, n, FOLLOW).unwrap();
        }
        store.sweep(42, false, 5000).unwrap();
        assert!(!store.rooms.contains_key(&42));
        let got: Vec<String> = replay.map(Result::unwrap).collect();
        assert_eq!(got, lines(&[0, 2, 3]));
    }
}
