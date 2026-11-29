//! Backup destination ownership: competing backups to one destination,
//! existing destinations, the copy fallback (hard links unavailable,
//! injected with the `backup-hard-link` failpoint) and failed backups. Each
//! test works in its own temporary directory and holds a `FailScenario`, so
//! the tests of this binary run one at a time.

mod common;

use std::collections::BTreeMap;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};

use common::{Model, config};
use vraxelith_model::{Signal, convert_logs, convert_spans, synth};
use vraxelith_storage::{Engine, Error, OtlpRequest, StreamKey};

const BASE: u64 = 1_700_000_000_000_000_000;

fn rt() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .unwrap()
}

/// Logs and spans (spans have trace filters), some flushed into segments
/// and some only in the WAL and memtables.
async fn ingest(engine: &Engine, model: &mut Model, seed: u64) {
    for i in 0..4u64 {
        let s = seed * 100 + i;
        let r = synth::logs_request(s, 1, 40, BASE + i * 1_000_000_000, 1_000_000_000);
        model.add(
            &StreamKey::new("t", Signal::Logs),
            &convert_logs(&r, 0).unwrap().batch,
        );
        engine.ingest("t", OtlpRequest::Logs(r)).await.unwrap();
        let (r, _) = synth::traces_request(s, 8, 3, BASE + i * 1_000_000_000, 1_000_000_000);
        model.add(
            &StreamKey::new("t", Signal::Traces),
            &convert_spans(&r, 0).unwrap().batch,
        );
        engine.ingest("t", OtlpRequest::Traces(r)).await.unwrap();
        if i == 1 {
            engine.flush(true).await.unwrap();
        }
    }
}

/// Every file under `dir`, relative path -> bytes.
fn files(dir: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut out = BTreeMap::new();
    let mut stack = vec![dir.to_path_buf()];
    while let Some(d) = stack.pop() {
        for e in std::fs::read_dir(&d).unwrap() {
            let p = e.unwrap().path();
            if p.is_dir() {
                stack.push(p);
            } else {
                out.insert(
                    p.strip_prefix(dir).unwrap().to_path_buf(),
                    std::fs::read(&p).unwrap(),
                );
            }
        }
    }
    out
}

/// The live segment and trace-filter files of a data directory.
fn segment_files(data: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let f = files(&data.join("segments"));
    assert!(
        f.keys()
            .any(|p| p.extension().is_some_and(|e| e == "tfilter"))
    );
    assert!(
        f.keys()
            .any(|p| p.extension().is_some_and(|e| e == "parquet"))
    );
    f
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Mode {
    HardLink,
    Copy,
}

fn set_mode(mode: Mode) {
    match mode {
        Mode::HardLink => fail::remove("backup-hard-link"),
        Mode::Copy => fail::cfg("backup-hard-link", "return").unwrap(),
    }
}

fn assert_refused(e: &Error, dest: &Path) {
    assert!(
        matches!(e, Error::InvalidArgument(m) if m.contains("already exists")
            && m.contains(&dest.display().to_string())),
        "{e}"
    );
}

/// The backup's files: hard links to the live files (same inode), or
/// copies (other inodes) with the same bytes.
fn assert_backup_files(data: &Path, dest: &Path, mode: Mode) {
    let live = data.join("segments");
    let copy = dest.join("segments");
    let bf = files(&copy);
    assert!(!bf.is_empty());
    for (rel, bytes) in &bf {
        let (a, b) = (live.join(rel), copy.join(rel));
        assert_eq!(&std::fs::read(&a).unwrap(), bytes);
        let same = std::fs::metadata(&a).unwrap().ino() == std::fs::metadata(&b).unwrap().ino();
        assert_eq!(same, mode == Mode::HardLink, "{mode:?}: {}", rel.display());
    }
}

/// Two backups of one engine to one destination, started together: exactly
/// one succeeds, the other is refused; the live files are unchanged, and
/// the live database and the restored backup hold every row.
fn same_engine(mode: Mode) {
    let _scenario = fail::FailScenario::setup();
    set_mode(mode);
    let d = tempfile::tempdir().unwrap();
    let (data, dest) = (d.path().join("data"), d.path().join("backup"));
    let rt = rt();
    let mut model = Model::default();
    let (engine, _) = rt.block_on(Engine::open(config(&data))).unwrap();
    rt.block_on(ingest(&engine, &mut model, 1));
    rt.block_on(engine.flush(true)).unwrap();
    let before = segment_files(&data);
    // More rows, only in the WAL and memtables: the winner flushes them.
    rt.block_on(ingest(&engine, &mut model, 2));
    let (a, b) = rt.block_on(async { tokio::join!(engine.backup(&dest), engine.backup(&dest)) });
    let (ok, err) = match (a, b) {
        (Ok(m), Err(e)) | (Err(e), Ok(m)) => (m, e),
        (a, b) => panic!(
            "exactly one must succeed: {:?} / {:?}",
            a.is_ok(),
            b.is_ok()
        ),
    };
    assert_refused(&err, &dest);
    assert!(!ok.wal_required);
    let after = segment_files(&data);
    for (p, bytes) in &before {
        assert_eq!(
            after.get(p),
            Some(bytes),
            "live file changed: {}",
            p.display()
        );
    }
    assert_backup_files(&data, &dest, mode);
    model.check(&engine);
    assert!(rt.block_on(engine.verify()).unwrap().errors.is_empty());
    drop(engine);
    let (restored, _) = rt.block_on(Engine::open(config(&dest))).unwrap();
    model.check(&restored);
    assert!(rt.block_on(restored.verify()).unwrap().errors.is_empty());
}

#[test]
fn competing_backups_of_one_engine_hard_links() {
    same_engine(Mode::HardLink);
}

#[test]
fn competing_backups_of_one_engine_copy_fallback() {
    same_engine(Mode::Copy);
}

/// Backups of two independent engines (separate data directories, as two
/// processes would be) to one destination, started together from two
/// threads: exactly one succeeds; the destination holds the winner's
/// database; neither engine's live files change.
fn independent_engines(mode: Mode) {
    let _scenario = fail::FailScenario::setup();
    set_mode(mode);
    let d = tempfile::tempdir().unwrap();
    let dest = d.path().join("backup");
    let mut engines = Vec::new();
    for (i, name) in ["x", "y"].into_iter().enumerate() {
        let data = d.path().join(name);
        let rt = rt();
        let mut model = Model::default();
        let (engine, _) = rt.block_on(Engine::open(config(&data))).unwrap();
        rt.block_on(ingest(&engine, &mut model, 10 + i as u64));
        rt.block_on(engine.flush(true)).unwrap();
        let before = segment_files(&data);
        engines.push((rt, engine, model, data, before));
    }
    let barrier = std::sync::Barrier::new(2);
    let results: Vec<_> = std::thread::scope(|s| {
        let hs: Vec<_> = engines
            .iter()
            .map(|(rt, engine, ..)| {
                let (barrier, dest) = (&barrier, &dest);
                s.spawn(move || {
                    barrier.wait();
                    rt.block_on(engine.backup(dest))
                })
            })
            .collect();
        hs.into_iter().map(|h| h.join().unwrap()).collect()
    });
    let winners: Vec<usize> = (0..2).filter(|&i| results[i].is_ok()).collect();
    assert_eq!(winners.len(), 1, "exactly one must succeed");
    let (w, l) = (winners[0], 1 - winners[0]);
    assert_refused(results[l].as_ref().unwrap_err(), &dest);
    for (rt, engine, model, data, before) in &engines {
        assert_eq!(&segment_files(data), before, "live files changed");
        model.check(engine);
        assert!(rt.block_on(engine.verify()).unwrap().errors.is_empty());
    }
    assert_backup_files(&engines[w].3, &dest, mode);
    let (rt, _, model, ..) = &engines[w];
    let (restored, _) = rt.block_on(Engine::open(config(&dest))).unwrap();
    model.check(&restored);
    assert!(rt.block_on(restored.verify()).unwrap().errors.is_empty());
}

#[test]
fn competing_backups_of_independent_engines_hard_links() {
    independent_engines(Mode::HardLink);
}

#[test]
fn competing_backups_of_independent_engines_copy_fallback() {
    independent_engines(Mode::Copy);
}

/// A destination that already exists (a directory with a file, or a file)
/// is refused, in either mode, and left exactly as it was.
#[test]
fn existing_destination_is_refused_and_untouched() {
    let _scenario = fail::FailScenario::setup();
    let d = tempfile::tempdir().unwrap();
    let data = d.path().join("data");
    let rt = rt();
    let mut model = Model::default();
    let (engine, _) = rt.block_on(Engine::open(config(&data))).unwrap();
    rt.block_on(ingest(&engine, &mut model, 3));
    rt.block_on(engine.flush(true)).unwrap();
    let before = segment_files(&data);
    let dir_dest = d.path().join("dir");
    std::fs::create_dir(&dir_dest).unwrap();
    std::fs::write(dir_dest.join("keep"), b"someone else's").unwrap();
    let file_dest = d.path().join("file");
    std::fs::write(&file_dest, b"not a directory").unwrap();
    for mode in [Mode::HardLink, Mode::Copy] {
        set_mode(mode);
        let e = rt.block_on(engine.backup(&dir_dest)).unwrap_err();
        assert_refused(&e, &dir_dest);
        assert_eq!(
            files(&dir_dest),
            BTreeMap::from([(PathBuf::from("keep"), b"someone else's".to_vec())])
        );
        let e = rt.block_on(engine.backup(&file_dest)).unwrap_err();
        assert_refused(&e, &file_dest);
        assert_eq!(std::fs::read(&file_dest).unwrap(), b"not a directory");
    }
    assert_eq!(segment_files(&data), before);
    model.check(&engine);
}

/// A backup that fails after claiming its destination (here, its flush
/// fails) removes the directory it created, and nothing else; the
/// destination can then be used.
#[test]
fn failed_backup_removes_only_what_it_created() {
    let _scenario = fail::FailScenario::setup();
    let d = tempfile::tempdir().unwrap();
    let (data, dest) = (d.path().join("data"), d.path().join("nested/backup"));
    let rt = rt();
    let mut model = Model::default();
    let (engine, _) = rt.block_on(Engine::open(config(&data))).unwrap();
    rt.block_on(ingest(&engine, &mut model, 4));
    fail::cfg("flush-before-split", "1*return").unwrap();
    assert!(rt.block_on(engine.backup(&dest)).is_err());
    assert!(!dest.exists(), "the claimed destination is removed");
    assert!(d.path().join("nested").is_dir(), "its parent is kept");
    fail::remove("flush-before-split");
    rt.block_on(engine.backup(&dest)).unwrap();
    model.check(&engine);
    drop(engine);
    let (restored, _) = rt.block_on(Engine::open(config(&dest))).unwrap();
    model.check(&restored);
}

/// Every directory of the backup tree, `dest` included.
fn dirs(dest: &Path) -> usize {
    let mut n = 0;
    let mut stack = vec![dest.to_path_buf()];
    while let Some(d) = stack.pop() {
        n += 1;
        for e in std::fs::read_dir(&d).unwrap() {
            let p = e.unwrap().path();
            if p.is_dir() {
                stack.push(p);
            }
        }
    }
    n
}

/// (event, files in the backup, manifest present)
type Event = (&'static str, usize, bool);

/// Order of the backup's directory syncs (`backup-sync-dir`) and its
/// manifest store (`backup-before-manifest`), as observed through failpoint
/// callbacks: the destination's entry in its parent, then every directory
/// of the backup tree, are synced after every file is in place and before
/// the manifest is written; no manifest exists at any sync. In both modes.
#[test]
fn backup_syncs_every_new_entry_before_its_manifest() {
    use std::sync::{Arc, Mutex};
    let _scenario = fail::FailScenario::setup();
    let d = tempfile::tempdir().unwrap();
    let data = d.path().join("data");
    let rt = rt();
    let mut model = Model::default();
    let (engine, _) = rt.block_on(Engine::open(config(&data))).unwrap();
    rt.block_on(ingest(&engine, &mut model, 5));
    rt.block_on(engine.flush(true)).unwrap();
    let want_files = segment_files(&data).len();
    for (i, mode) in [Mode::HardLink, Mode::Copy].into_iter().enumerate() {
        set_mode(mode);
        let dest = d.path().join(format!("backup-{i}"));
        let log: Arc<Mutex<Vec<Event>>> = Arc::default();
        for (fp, name) in [
            ("backup-sync-dir", "sync"),
            ("backup-before-manifest", "manifest"),
        ] {
            let (log, dest) = (log.clone(), dest.clone());
            fail::cfg_callback(fp, move || {
                let n = if dest.join("segments").exists() {
                    files(&dest.join("segments")).len()
                } else {
                    0
                };
                let m = dest.join("MANIFEST").exists() || dest.join("MANIFEST.tmp").exists();
                log.lock().unwrap().push((name, n, m));
            })
            .unwrap();
        }
        rt.block_on(engine.backup(&dest)).unwrap();
        fail::remove("backup-sync-dir");
        fail::remove("backup-before-manifest");
        let log = log.lock().unwrap().clone();
        let n_dirs = dirs(&dest);
        // The claim syncs the parent, before any file exists.
        assert_eq!(log[0], ("sync", 0, false), "{mode:?}: {log:?}");
        // Then one sync per directory of the tree, all files in place, then
        // the manifest.
        assert_eq!(log.len(), 1 + n_dirs + 1, "{mode:?}: {log:?}");
        for e in &log[1..=n_dirs] {
            assert_eq!(*e, ("sync", want_files, false), "{mode:?}: {log:?}");
        }
        assert_eq!(log[n_dirs + 1], ("manifest", want_files, false));
        assert!(dest.join("MANIFEST").exists());
        assert_backup_files(&data, &dest, mode);
    }
}

/// A failed directory sync (injected) at the claim, at a directory of the
/// tree, or at the destination itself: the backup fails, publishes no
/// manifest, and removes exactly what it created. A file another writer
/// put into the destination meanwhile is kept, so the destination stays.
/// The live files are unchanged; a later backup succeeds.
#[test]
fn failed_directory_sync_publishes_no_manifest_and_removes_only_its_entries() {
    let _scenario = fail::FailScenario::setup();
    let d = tempfile::tempdir().unwrap();
    let data = d.path().join("data");
    let rt = rt();
    let mut model = Model::default();
    let (engine, _) = rt.block_on(Engine::open(config(&data))).unwrap();
    rt.block_on(ingest(&engine, &mut model, 6));
    rt.block_on(engine.flush(true)).unwrap();
    let before = segment_files(&data);
    // Syncs in a successful backup: the claim's parent, then one per
    // directory of the tree.
    let probe = d.path().join("probe");
    rt.block_on(engine.backup(&probe)).unwrap();
    let syncs = 1 + dirs(&probe);
    for (k, foreign) in [(1, false), (2, true), (syncs, true), (syncs, false)] {
        let dest = d.path().join(format!("backup-{k}-{foreign}"));
        fail::cfg("backup-sync-dir", &format!("{}*off->1*return->off", k - 1)).unwrap();
        if foreign {
            let dest = dest.clone();
            fail::cfg_callback("backup-hard-link", move || {
                let f = dest.join("foreign");
                if !f.exists() {
                    std::fs::write(&f, b"not the backup's").unwrap();
                }
            })
            .unwrap();
        }
        let e = rt.block_on(engine.backup(&dest)).unwrap_err();
        assert!(matches!(e, Error::Io { .. }), "{e}");
        fail::remove("backup-sync-dir");
        fail::remove("backup-hard-link");
        if foreign {
            assert_eq!(
                files(&dest),
                BTreeMap::from([(PathBuf::from("foreign"), b"not the backup's".to_vec())]),
                "sync {k}: only the other writer's file is left"
            );
        } else {
            assert!(!dest.exists(), "sync {k}: the destination is removed");
        }
        assert_eq!(segment_files(&data), before);
    }
    let dest = d.path().join("backup");
    rt.block_on(engine.backup(&dest)).unwrap();
    model.check(&engine);
    drop(engine);
    let (restored, _) = rt.block_on(Engine::open(config(&dest))).unwrap();
    model.check(&restored);
    assert!(rt.block_on(restored.verify()).unwrap().errors.is_empty());
}
