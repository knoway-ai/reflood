#[cfg(unix)]
const MAX_FDS: libc::rlim_t = 65_536;

#[cfg(unix)]
pub fn presize_fd_table() -> std::io::Result<Option<libc::rlim_t>> {
    use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};

    let mut limit = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: getrlimit writes one `rlimit` into the struct that this
    // function owns.
    if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &raw mut limit) } != 0 {
        return Err(std::io::Error::last_os_error());
    }
    let size = limit.rlim_cur.min(MAX_FDS);
    if size < 2 {
        return Ok(None);
    }
    let lowest = libc::c_int::try_from(size - 1).map_err(std::io::Error::other)?;
    let stderr = std::io::stderr();
    // SAFETY: fcntl with F_DUPFD_CLOEXEC touches no memory of this process, and
    // takes only a free fd.
    let new = unsafe { libc::fcntl(stderr.as_raw_fd(), libc::F_DUPFD_CLOEXEC, lowest) };
    if new < 0 {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: `new` is a fresh fd that nothing else owns; the drop closes it.
    drop(unsafe { OwnedFd::from_raw_fd(new) });
    Ok(Some(size))
}

pub fn apply() {
    #[cfg(unix)]
    if let Err(e) = presize_fd_table() {
        eprintln!("reflood: warning: cannot grow the fd table: {e}; the run goes on");
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    fn table_size() -> u64 {
        let status = std::fs::read_to_string("/proc/self/status").expect("the status reads");
        status
            .lines()
            .find_map(|line| line.strip_prefix("FDSize:"))
            .expect("the status has FDSize")
            .trim()
            .parse()
            .expect("FDSize is a number")
    }

    fn open_fds() -> Vec<u64> {
        std::fs::read_dir("/proc/self/fd")
            .expect("the fd directory reads")
            .map(|entry| {
                entry
                    .expect("an entry reads")
                    .file_name()
                    .to_str()
                    .expect("the name is UTF-8")
                    .parse()
                    .expect("the name is a number")
            })
            .collect()
    }

    #[test]
    fn the_fd_table_grows_to_the_size_and_no_fd_leaks() {
        let size = super::presize_fd_table()
            .expect("the growth works")
            .expect("the soft limit allows a growth");
        let table = table_size();
        assert!(table >= size, "FDSize {table} is below {size}");
        let open = open_fds();
        assert!(
            open.iter().all(|&fd| fd < size - 1),
            "an fd at or above {} is open: {open:?}",
            size - 1
        );
    }
}
