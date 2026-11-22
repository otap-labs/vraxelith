//! Memory and CPU sampling shared by the sustained-load binaries (included
//! with `#[path]`): `/proc` status, CPU time and a classification of
//! resident memory by mapping, for any process, plus glibc's own counters
//! (`mallinfo2`) for the calling process.

#![allow(dead_code)]

use serde::Serialize;

#[derive(Serialize, Clone, Copy, Default, Debug)]
pub struct ProcMem {
    pub rss_mb: f64,
    pub rss_anon_mb: f64,
    pub rss_file_mb: f64,
}

/// `VmRSS`, `RssAnon` and `RssFile` of a process (`None`: this process).
pub fn proc_mem(pid: Option<u32>) -> ProcMem {
    let path = match pid {
        Some(p) => format!("/proc/{p}/status"),
        None => "/proc/self/status".into(),
    };
    let text = std::fs::read_to_string(path).unwrap_or_default();
    let kb = |key: &str| {
        text.lines()
            .find(|l| l.starts_with(key))
            .and_then(|l| l.split_whitespace().nth(1))
            .and_then(|v| v.parse::<f64>().ok())
            .unwrap_or(0.0)
            / 1024.0
    };
    ProcMem {
        rss_mb: kb("VmRSS:"),
        rss_anon_mb: kb("RssAnon:"),
        rss_file_mb: kb("RssFile:"),
    }
}

/// User plus system CPU seconds of a process (`/proc/PID/stat`).
pub fn cpu_seconds_of(pid: u32) -> f64 {
    let text = std::fs::read_to_string(format!("/proc/{pid}/stat")).unwrap_or_default();
    // Fields after the parenthesised command name; utime and stime are the
    // 14th and 15th fields overall.
    let rest = text.rsplit_once(')').map(|(_, r)| r).unwrap_or("");
    let f: Vec<&str> = rest.split_whitespace().collect();
    let ticks = |i: usize| f.get(i).and_then(|v| v.parse::<f64>().ok()).unwrap_or(0.0);
    // SAFETY: sysconf has no preconditions.
    let hz = unsafe { libc::sysconf(libc::_SC_CLK_TCK) } as f64;
    (ticks(11) + ticks(12)) / hz.max(1.0)
}

/// Resident memory by mapping kind, from `/proc/PID/smaps` (MB):
/// - `main_heap`: `[heap]`, the main glibc arena (brk);
/// - `arena_heaps`: anonymous read-write mappings that start on a 64 MiB
///   boundary and are at most 64 MiB, the heaps glibc creates for its
///   secondary arenas (`HEAP_MAX_SIZE` on 64-bit);
/// - `other_anon`: other anonymous mappings: allocations glibc served
///   with their own `mmap` (above the mmap threshold), thread stacks, and
///   runtime mappings;
/// - `file`: file-backed mappings (the binary, libraries, mapped files).
///
/// The arena rule is a heuristic based on glibc's layout.
#[derive(Serialize, Clone, Copy, Default, Debug)]
pub struct Smaps {
    pub main_heap_mb: f64,
    pub arena_heaps_mb: f64,
    pub arena_heaps: u32,
    pub other_anon_mb: f64,
    pub file_mb: f64,
}

pub fn smaps(pid: Option<u32>) -> Smaps {
    let path = match pid {
        Some(p) => format!("/proc/{p}/smaps"),
        None => "/proc/self/smaps".into(),
    };
    let Ok(text) = std::fs::read_to_string(path) else {
        return Smaps::default();
    };
    const HEAP_MAX: u64 = 64 << 20;
    let mut out = Smaps::default();
    let mut kind = 0u8; // 1 main, 2 arena, 3 other anon, 4 file, 0 skip
    for line in text.lines() {
        let first = line.split_whitespace().next().unwrap_or("");
        if let Some((a, b)) = first.split_once('-')
            && let (Ok(start), Ok(end)) = (u64::from_str_radix(a, 16), u64::from_str_radix(b, 16))
        {
            let mut parts = line.split_whitespace();
            let _range = parts.next();
            let perms = parts.next().unwrap_or("");
            let _offset = parts.next();
            let _dev = parts.next();
            let inode = parts.next().unwrap_or("0");
            let name: String = parts.collect::<Vec<_>>().join(" ");
            kind = if name == "[heap]" {
                1
            } else if name.is_empty() && inode == "0" {
                if perms.starts_with("rw")
                    && start.is_multiple_of(HEAP_MAX)
                    && end - start <= HEAP_MAX
                {
                    out.arena_heaps += 1;
                    2
                } else {
                    3
                }
            } else if name.starts_with('[') {
                3
            } else {
                4
            };
            continue;
        }
        if let Some(v) = line.strip_prefix("Rss:") {
            let mb = v
                .split_whitespace()
                .next()
                .and_then(|v| v.parse::<f64>().ok())
                .unwrap_or(0.0)
                / 1024.0;
            match kind {
                1 => out.main_heap_mb += mb,
                2 => out.arena_heaps_mb += mb,
                3 => out.other_anon_mb += mb,
                4 => out.file_mb += mb,
                _ => {}
            }
        }
    }
    out
}

/// glibc allocator totals over all arenas (`mallinfo2`, MB):
/// - `in_use`: bytes in allocated chunks (`uordblks`), excluding
///   mmapped chunks;
/// - `free_in_arenas`: free bytes kept inside arenas (`fordblks`);
/// - `arena_system`: bytes obtained for arenas with brk or mmap (`arena`);
/// - `mmapped`: bytes in chunks served with their own mmap (`hblkhd`).
///
/// The call locks every arena briefly.
#[derive(Serialize, Clone, Copy, Default, Debug)]
pub struct Mallinfo {
    pub in_use_mb: f64,
    pub free_in_arenas_mb: f64,
    pub arena_system_mb: f64,
    pub mmapped_mb: f64,
    pub releasable_top_mb: f64,
}

pub fn mallinfo() -> Mallinfo {
    // SAFETY: mallinfo2 takes no arguments and returns a plain struct.
    let m = unsafe { libc::mallinfo2() };
    let mb = |v: usize| v as f64 / 1e6;
    Mallinfo {
        in_use_mb: mb(m.uordblks),
        free_in_arenas_mb: mb(m.fordblks),
        arena_system_mb: mb(m.arena),
        mmapped_mb: mb(m.hblkhd),
        releasable_top_mb: mb(m.keepcost),
    }
}
