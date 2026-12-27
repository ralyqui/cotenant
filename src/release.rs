#[cfg(all(target_os = "linux", target_env = "gnu", not(miri)))]
pub(crate) use glibc::release_freed_memory;

#[cfg(not(all(target_os = "linux", target_env = "gnu", not(miri))))]
pub(crate) fn release_freed_memory() {}

#[cfg(all(target_os = "linux", target_env = "gnu", not(miri)))]
mod glibc {
    use std::{
        ffi::c_int,
        io,
        sync::OnceLock,
        thread::{self, Thread},
        time::Duration,
    };

    const PAUSE: Duration = Duration::from_secs(1);

    static RELEASER: OnceLock<Option<Thread>> = OnceLock::new();

    unsafe extern "C" {
        safe fn malloc_trim(pad: usize) -> c_int;
    }

    pub(crate) fn release_freed_memory() {
        let releaser = RELEASER.get_or_init(|| start_releaser().ok());
        if let Some(releaser) = releaser {
            releaser.unpark();
        }
    }

    fn start_releaser() -> io::Result<Thread> {
        let handle = thread::Builder::new()
            .name("cotenant-release".into())
            .spawn(|| {
                loop {
                    thread::park();
                    malloc_trim(0);
                    thread::sleep(PAUSE);
                }
            })?;
        Ok(handle.thread().clone())
    }
}
