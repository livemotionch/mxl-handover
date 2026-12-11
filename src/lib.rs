//! Updates without interruption for MXL media functions (the contract:
//! lm-mxl-stack `docs/function-handover.md`).
//!
//! A new version of a function starts next to the running one as a
//! **standby** (`LM_HANDOVER=standby`): it opens the same output flows (MXL
//! lets several writers hold a flow; only the last one to let go deletes
//! it), reads its inputs, but writes no grain, does not register in NMOS,
//! does not save its state and refuses control. The orchestrator then
//!
//! 1. **freezes** the running one (`POST /api/v1/handover/freeze`): it
//!    refuses control from then on and answers its state. Refused (409
//!    `busy`) while something moves (a transition, a fade): asked again;
//! 2. **loads** that state into the standby (`POST …/load`) and waits until
//!    it is **ready** (`GET …`);
//! 3. picks grain `at` and tells the running one to **release** its flows
//!    there (it writes the grains below `at`) and the standby to
//!    **activate** there (it writes from `at`): each grain is written by
//!    exactly one;
//! 4. stops the old one (it keeps its hands off the state and the flows:
//!    they are the new one's) and **registers** the new one in NMOS
//!    (`POST …/register`; the same ids).
//!
//! `POST …/abort` undoes either side. A standby started while nobody else
//! writes its flows (after a reboot, or when the old one is gone) is active
//! at once ([`Handover::start`]): the env stays on its container.
//!
//! What this crate does: the state machine ([`Handover`]), the start-up
//! check ([`other_writer`]), the routes ([`router`]) and the control guard
//! ([`guard`]). What the function does: implement [`Function`] (its
//! snapshot, taken under the freeze; loading it; whether something moves;
//! registering), ask [`Handover::writes`] before writing grain `n` and tell
//! [`Handover::wrote`] after, draw the frames it doesn't write while
//! [`Handover::warms`] (else its first grains come late), report
//! [`Handover::set_ready`], and keep its state files and flows only while
//! [`Handover::owns_state`]. It registers in NMOS at start only when not a
//! standby ([`Handover::is_standby`]), and deregisters at shutdown only when
//! [`Handover::is_registered`].

use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Mutex;
use std::time::{Duration, Instant};

mod api;

pub use api::{guard, router, Busy, Function, API};

/// The env a standby starts with (`LM_HANDOVER=standby`).
pub const ENV: &str = "LM_HANDOVER";

/// No grain index: never (a standby) or no end (active).
pub const NEVER: u64 = u64::MAX;

/// The handover state, shared by the function's engine and the API.
pub struct Handover {
    /// The first grain written (`NEVER`: a standby)
    write_from: AtomicU64,
    /// The first grain no longer written (`NEVER`: no end)
    write_until: AtomicU64,
    /// The last grain written (0: none yet)
    last_written: AtomicU64,
    /// The function is ready to take over (e.g. every output open)
    ready: AtomicBool,
    /// A standby got its state
    loaded: AtomicBool,
    /// Control is refused until then (freeze)
    frozen_until: Mutex<Option<Instant>>,
    /// Registered in NMOS (at start, or on the orchestrator's word)
    registered: AtomicBool,
}

impl Default for Handover {
    fn default() -> Self {
        Handover::active()
    }
}

impl Handover {
    /// A function that writes from its start (no handover).
    pub fn active() -> Handover {
        Handover {
            write_from: AtomicU64::new(0),
            write_until: AtomicU64::new(NEVER),
            last_written: AtomicU64::new(0),
            ready: AtomicBool::new(false),
            loaded: AtomicBool::new(true),
            frozen_until: Mutex::new(None),
            registered: AtomicBool::new(true),
        }
    }

    /// A standby: writes nothing until activated.
    pub fn standby() -> Handover {
        let h = Handover::active();
        h.write_from.store(NEVER, Ordering::SeqCst);
        h.loaded.store(false, Ordering::SeqCst);
        h.registered.store(false, Ordering::SeqCst);
        h
    }

    /// What a function starts as, and its presence (keep it for the whole
    /// run; call this first thing, before opening any flow): a standby when
    /// `LM_HANDOVER=standby` and another process of this instance runs: it
    /// holds the presence lock in the instance's state directory
    /// `state_dir` (its volume, shared by both versions), or (a version
    /// without the lock) writes any flow in the output domain
    /// `output_domain`. Else active (logged when standby was asked): after
    /// a reboot, or when the old process is gone.
    pub fn start(state_dir: &Path, output_domain: &Path) -> std::io::Result<(Handover, Presence)> {
        let asked = std::env::var(ENV).is_ok_and(|v| v == "standby");
        let (presence, present) = Presence::claim(state_dir)?;
        let other = present || any_writer(output_domain);
        Ok((
            Handover::decide(asked, other, &format!("in {}", state_dir.display())),
            presence,
        ))
    }

    /// [`Handover::start`] by one output flow only (0.1, 0.2): misses a
    /// running process that writes another flow (e.g. another format).
    #[deprecated(
        since = "0.3.0",
        note = "use Handover::start: the presence lock does not depend on flow ids"
    )]
    pub fn at_start(domain: &Path, flow: uuid::Uuid) -> Handover {
        let asked = std::env::var(ENV).is_ok_and(|v| v == "standby");
        Handover::decide(
            asked,
            other_writer(domain, flow),
            &format!("writing flow {flow}"),
        )
    }

    fn decide(asked: bool, other: bool, what: &str) -> Handover {
        if !asked {
            return Handover::active();
        }
        if !other {
            tracing::warn!("{ENV}=standby, but no other process of this function runs ({what}): starting active");
            return Handover::active();
        }
        tracing::info!(
            "standby: taking over from the process that writes these flows when told to"
        );
        Handover::standby()
    }

    /// Whether the engine writes grain `n`.
    pub fn writes(&self, n: u64) -> bool {
        n >= self.write_from.load(Ordering::Relaxed) && n < self.write_until.load(Ordering::Relaxed)
    }

    /// The engine wrote grain `n`.
    pub fn wrote(&self, n: u64) {
        self.last_written.store(n, Ordering::Relaxed);
    }

    /// The last grain written (0: none yet).
    pub fn last_written(&self) -> u64 {
        self.last_written.load(Ordering::SeqCst)
    }

    /// Whether the function is ready to take over (its outputs open, ...).
    pub fn set_ready(&self, ready: bool) {
        self.ready.store(ready, Ordering::Relaxed);
    }

    /// Loaded and ready: the orchestrator may pick the grain.
    pub fn is_ready(&self) -> bool {
        self.is_loaded() && self.ready.load(Ordering::SeqCst)
    }

    pub fn is_loaded(&self) -> bool {
        self.loaded.load(Ordering::SeqCst)
    }

    /// A standby with the state loaded (also once activated, until its
    /// first grain): it should draw every frame it doesn't write (written
    /// nowhere) to be warm when it takes over. Not one that handed over.
    pub fn warms(&self) -> bool {
        self.is_loaded() && !self.is_releasing()
    }

    /// Never activated: a standby.
    pub fn is_standby(&self) -> bool {
        self.write_from.load(Ordering::SeqCst) == NEVER
    }

    /// Told to stop writing at some grain (releasing or released).
    pub fn is_releasing(&self) -> bool {
        self.write_until.load(Ordering::SeqCst) != NEVER
    }

    /// Registered in NMOS: deregister at shutdown only then (a standby's
    /// ids are the running function's).
    pub fn is_registered(&self) -> bool {
        self.registered.load(Ordering::SeqCst)
    }

    /// Whether this function keeps its state files and output flows (saves
    /// its state, removes its output domain at shutdown): it is the one on
    /// air, neither a standby nor one that handed over.
    pub fn owns_state(&self) -> bool {
        !self.is_standby() && !self.is_releasing()
    }

    fn frozen(&self) -> bool {
        let mut f = self.frozen_until.lock().unwrap_or_else(|e| e.into_inner());
        match *f {
            Some(t) if Instant::now() < t => true,
            Some(_) => {
                tracing::warn!("handover: the freeze ran out without a release; control again");
                *f = None;
                false
            }
            None => false,
        }
    }

    fn set_frozen(&self, d: Option<Duration>) {
        *self.frozen_until.lock().unwrap_or_else(|e| e.into_inner()) =
            d.map(|d| Instant::now() + d);
    }

    /// Why control is refused, if it is: a standby, frozen, handed over.
    pub fn refuses_control(&self) -> Option<&'static str> {
        if self.is_standby() {
            Some("standby: this function takes over from another one")
        } else if self.is_releasing() {
            Some("handed over to another function")
        } else if self.frozen() {
            Some("handing over to another function")
        } else {
            None
        }
    }

    /// `standby`, `activating` (until its first grain), `active`,
    /// `releasing` (until its last grain), `released`.
    pub fn phase(&self) -> &'static str {
        let from = self.write_from.load(Ordering::SeqCst);
        let until = self.write_until.load(Ordering::SeqCst);
        let last = self.last_written.load(Ordering::SeqCst);
        if from == NEVER {
            "standby"
        } else if until != NEVER {
            if last + 1 >= until {
                "released"
            } else {
                "releasing"
            }
        } else if last < from {
            "activating"
        } else {
            "active"
        }
    }
}

/// The presence lock's file in a state directory.
pub const PRESENCE_FILE: &str = ".mxl-handover.lock";

/// This process's presence: a shared lock on [`PRESENCE_FILE`] in the
/// instance's state directory, held as long as this value lives (keep it
/// for the whole run). A standby sees the running process by it.
pub struct Presence {
    _file: std::fs::File,
}

impl Presence {
    /// Takes the presence lock; also answers whether another process
    /// held it already.
    pub fn claim(state_dir: &Path) -> std::io::Result<(Presence, bool)> {
        use std::os::unix::io::AsRawFd;
        std::fs::create_dir_all(state_dir)?;
        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(state_dir.join(PRESENCE_FILE))?;
        let fd = file.as_raw_fd();
        // SAFETY: locks on our own descriptor, given up when it closes.
        let alone = unsafe { libc::flock(fd, libc::LOCK_EX | libc::LOCK_NB) } == 0;
        if unsafe { libc::flock(fd, libc::LOCK_SH | libc::LOCK_NB) } != 0 {
            return Err(std::io::Error::last_os_error());
        }
        Ok((Presence { _file: file }, !alone))
    }
}

/// Another process writes any flow in `domain` (see [`other_writer`]).
pub fn any_writer(domain: &Path) -> bool {
    let Ok(dir) = std::fs::read_dir(domain) else {
        return false;
    };
    dir.flatten().any(|e| {
        let name = e.file_name();
        let name = name.to_string_lossy();
        name.strip_suffix(".mxl-flow")
            .and_then(|id| id.parse::<uuid::Uuid>().ok())
            .is_some_and(|id| other_writer(domain, id))
    })
}

/// Another process writes flow `flow` of domain `domain`: it holds the
/// shared lock libmxl's writers take on the flow's `data` file (readers
/// take none). No flow: nobody. Call it before opening the flow yourself.
pub fn other_writer(domain: &Path, flow: uuid::Uuid) -> bool {
    use std::os::unix::io::AsRawFd;
    let path = domain.join(format!("{flow}.mxl-flow")).join("data");
    let Ok(f) = std::fs::File::open(&path) else {
        return false;
    };
    // SAFETY: a lock on our own descriptor, given up when it closes.
    let r = unsafe { libc::flock(f.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
    r != 0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn standby_writes_nothing_until_activated() {
        let h = Handover::standby();
        assert!(!h.writes(0) && !h.writes(1_000_000));
        assert_eq!(h.phase(), "standby");
        assert!(h.refuses_control().is_some());
        assert!(!h.owns_state() && !h.is_registered());
        assert!(!h.warms(), "nothing to draw before the load");
        h.loaded.store(true, Ordering::SeqCst);
        assert!(h.warms());
        h.write_from.store(100, Ordering::SeqCst);
        assert!(h.warms(), "until its first grain");
        assert!(!h.writes(99) && h.writes(100) && h.writes(101));
        assert_eq!(h.phase(), "activating");
        h.wrote(100);
        assert_eq!(h.phase(), "active");
        assert!(h.owns_state());
        assert!(h.refuses_control().is_none());
    }

    #[test]
    fn released_writes_below_at_only() {
        let h = Handover::active();
        assert!(h.writes(0) && h.writes(5) && h.is_registered());
        h.write_until.store(100, Ordering::SeqCst);
        assert!(h.writes(99) && !h.writes(100));
        assert!(!h.warms(), "one that handed over draws nothing more");
        h.wrote(98);
        assert_eq!(h.phase(), "releasing");
        h.wrote(99);
        assert_eq!(h.phase(), "released");
        assert!(!h.owns_state());
        assert!(h.refuses_control().is_some());
    }

    #[test]
    fn the_two_sides_write_every_grain_once() {
        let (old, new) = (Handover::active(), Handover::standby());
        old.write_until.store(50, Ordering::SeqCst);
        new.write_from.store(50, Ordering::SeqCst);
        for n in 0..200 {
            assert!(old.writes(n) ^ new.writes(n), "grain {n}");
        }
    }

    #[test]
    fn freeze_runs_out() {
        let h = Handover::active();
        h.set_frozen(Some(Duration::from_millis(0)));
        assert!(h.refuses_control().is_none());
        h.set_frozen(Some(Duration::from_secs(60)));
        assert_eq!(
            h.refuses_control(),
            Some("handing over to another function")
        );
    }

    #[test]
    fn standby_only_when_asked_and_someone_runs() {
        assert!(!Handover::decide(false, true, "").is_standby());
        assert!(
            !Handover::decide(true, false, "").is_standby(),
            "nobody to take over from"
        );
        assert!(Handover::decide(true, true, "").is_standby());
    }

    #[test]
    fn presence_sees_the_other_process() {
        let dir = tempfile::tempdir().unwrap();
        let (a, others) = Presence::claim(dir.path()).unwrap();
        assert!(!others, "alone");
        let (b, others) = Presence::claim(dir.path()).unwrap();
        assert!(
            others,
            "b sees a's presence (another open file: as another process)"
        );
        drop(a);
        let (c, others) = Presence::claim(dir.path()).unwrap();
        assert!(others, "b still there");
        drop(b);
        drop(c);
        let (_d, others) = Presence::claim(dir.path()).unwrap();
        assert!(
            !others,
            "all gone: a restart after the handover starts active"
        );
    }

    #[test]
    fn any_writer_finds_a_written_flow() {
        use std::os::unix::io::AsRawFd;
        let dir = tempfile::tempdir().unwrap();
        assert!(!any_writer(dir.path()));
        let flow = uuid::Uuid::new_v4();
        let fdir = dir.path().join(format!("{flow}.mxl-flow"));
        std::fs::create_dir_all(&fdir).unwrap();
        std::fs::write(fdir.join("data"), b"x").unwrap();
        std::fs::create_dir_all(dir.path().join("not-a-flow")).unwrap();
        assert!(!any_writer(dir.path()));
        let f = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(fdir.join("data"))
            .unwrap();
        assert_eq!(
            unsafe { libc::flock(f.as_raw_fd(), libc::LOCK_SH | libc::LOCK_NB) },
            0
        );
        assert!(any_writer(dir.path()));
    }

    #[test]
    fn other_writer_sees_the_shared_lock() {
        use std::os::unix::io::AsRawFd;
        let dir = tempfile::tempdir().unwrap();
        let flow = uuid::Uuid::new_v4();
        assert!(!other_writer(dir.path(), flow), "no flow: nobody");
        let fdir = dir.path().join(format!("{flow}.mxl-flow"));
        std::fs::create_dir_all(&fdir).unwrap();
        std::fs::write(fdir.join("data"), b"x").unwrap();
        assert!(!other_writer(dir.path(), flow), "no lock: nobody");
        let f = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(fdir.join("data"))
            .unwrap();
        assert_eq!(
            unsafe { libc::flock(f.as_raw_fd(), libc::LOCK_SH | libc::LOCK_NB) },
            0
        );
        assert!(other_writer(dir.path(), flow), "a writer's shared lock");
        drop(f);
        assert!(!other_writer(dir.path(), flow));
    }
}
