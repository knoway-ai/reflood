use std::fs;
use std::path::Path;

pub fn time_wait_warning() -> Option<String> {
    from_paths(
        Path::new("/proc/net/sockstat"),
        Path::new("/proc/sys/net/ipv4/ip_local_port_range"),
    )
}

fn from_paths(sockstat: &Path, range: &Path) -> Option<String> {
    let sockstat = fs::read_to_string(sockstat).ok()?;
    let range = fs::read_to_string(range).ok()?;
    warning(parse_time_wait(&sockstat)?, parse_port_range(&range)?)
}

fn parse_time_wait(sockstat: &str) -> Option<u64> {
    let line = sockstat.lines().find(|l| l.starts_with("TCP:"))?;
    let mut fields = line.split_whitespace();
    fields.find(|&field| field == "tw")?;
    fields.next()?.parse().ok()
}

fn parse_port_range(text: &str) -> Option<(u32, u32)> {
    let mut parts = text.split_whitespace().map(str::parse::<u32>);
    let low = parts.next()?.ok()?;
    let high = parts.next()?.ok()?;
    (low <= high).then_some((low, high))
}

fn warning(time_wait: u64, (low, high): (u32, u32)) -> Option<String> {
    let ports = u64::from(high - low) + 1;
    (time_wait.saturating_mul(2) > ports).then(|| {
        format!(
            "{time_wait} TCP sockets are in TIME_WAIT, and the local port range has \
             {ports} ports ({low}-{high}). New connections of this run can fail. \
             The run continues; wait about 60 s before the next run."
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const SOCKSTAT: &str = "sockets: used 30123\n\
        TCP: inuse 40 orphan 0 tw 26000 alloc 52 mem 9\n\
        UDP: inuse 3 mem 2\n";

    #[test]
    fn the_time_wait_count_comes_from_the_tcp_line() {
        assert_eq!(parse_time_wait(SOCKSTAT), Some(26000));
        assert_eq!(parse_time_wait("UDP: inuse 3 tw 9\n"), None);
        assert_eq!(parse_time_wait("TCP: inuse 4 orphan 0\n"), None);
        assert_eq!(parse_time_wait("TCP: inuse 4 tw x\n"), None);
        assert_eq!(
            parse_time_wait("TCP: inuse 4 flag tw 7 mem 1\n"),
            Some(7),
            "a bare field does not hide the count"
        );
    }

    #[test]
    fn a_missing_file_gives_no_warning() {
        let dir = std::env::temp_dir().join(format!("reflood-ports-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("the temp dir");
        let sockstat = dir.join("sockstat");
        let range = dir.join("range");
        std::fs::write(&sockstat, "TCP: inuse 1 tw 30000\n").expect("the sockstat file");
        std::fs::write(&range, "32768 60999\n").expect("the range file");
        assert!(from_paths(&sockstat, &range).is_some());
        assert_eq!(from_paths(&dir.join("absent"), &range), None);
        assert_eq!(from_paths(&sockstat, &dir.join("absent")), None);
        std::fs::remove_dir_all(&dir).expect("the cleanup");
    }

    #[test]
    fn the_port_range_reads_two_numbers() {
        assert_eq!(parse_port_range("32768\t60999\n"), Some((32768, 60999)));
        assert_eq!(parse_port_range("1024 1024"), Some((1024, 1024)));
        assert_eq!(parse_port_range("60999 32768"), None);
        assert_eq!(parse_port_range("32768"), None);
        assert_eq!(parse_port_range(""), None);
    }

    #[test]
    fn more_than_half_of_the_range_warns() {
        let range = (32768, 60999);
        let text = warning(26000, range).expect("26000 of 28232 ports warns");
        assert!(text.contains("26000 TCP sockets"), "{text}");
        assert!(text.contains("28232 ports (32768-60999)"), "{text}");
        assert_eq!(warning(14116, range), None, "exactly half does not warn");
        assert!(warning(14117, range).is_some());
        assert_eq!(warning(0, range), None);
        assert!(warning(u64::MAX, range).is_some());
    }
}
