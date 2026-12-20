use std::collections::BTreeMap;
use std::fs::File;
use std::io::{BufRead, BufReader, BufWriter, Write};
use std::path::Path;

use anyhow::{Context, Result, anyhow, bail};
use blake2::Blake2bVar;
use blake2::digest::{Update, VariableOutput};
use rand::RngCore;
use serde::Deserialize;

use crate::corpus::Record;
use crate::generate::temp_path;

pub const SALT_LEN: usize = 16;
pub const DIGEST_LEN: usize = 6;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UaRule {
    pub class: String,
    pub needle: String,
}

impl UaRule {
    pub fn parse(arg: &str) -> Result<Self> {
        let (class, needle) = arg
            .split_once('=')
            .ok_or_else(|| anyhow::anyhow!("--ua-class wants class=substring, got `{arg}`"))?;
        if class.is_empty() || needle.is_empty() {
            bail!("--ua-class wants class=substring, got `{arg}`");
        }
        Ok(Self {
            class: class.to_string(),
            needle: needle.to_lowercase(),
        })
    }
}

#[must_use]
pub fn default_rules() -> Vec<UaRule> {
    [
        ("gptbot", "gptbot"),
        ("claudebot", "claudebot"),
        ("openai-other", "oai-searchbot"),
        ("openai-other", "chatgpt-user"),
        ("other-bot", "bot"),
        ("other-bot", "crawler"),
        ("other-bot", "spider"),
        ("other-bot", "scan"),
        ("browser", "mozilla"),
    ]
    .into_iter()
    .map(|(class, needle)| UaRule {
        class: class.to_string(),
        needle: needle.to_string(),
    })
    .collect()
}

#[must_use]
pub fn classify(ua: &str, rules: &[UaRule]) -> String {
    let lower = ua.to_lowercase();
    for rule in rules {
        if lower.contains(&rule.needle) {
            return rule.class.clone();
        }
    }
    "other".to_string()
}

/// The salt never leaves memory: with it, a corpus gives back the addresses.
#[must_use]
pub fn new_salt() -> [u8; SALT_LEN] {
    let mut salt = [0u8; SALT_LEN];
    rand::rng().fill_bytes(&mut salt);
    salt
}

#[must_use]
pub fn pseudonym(salt: &[u8], ip: &str) -> String {
    let mut hasher = Blake2bVar::new(DIGEST_LEN).expect("48 bits is a valid blake2b length");
    hasher.update(salt);
    hasher.update(ip.as_bytes());
    let mut out = [0u8; DIGEST_LEN];
    hasher
        .finalize_variable(&mut out)
        .expect("buffer matches the digest length");
    let mut s = String::with_capacity(2 + DIGEST_LEN * 2);
    s.push_str("c-");
    for b in out {
        s.push_str(&format!("{b:02x}"));
    }
    s
}

#[derive(Debug, Default, Deserialize)]
struct CaddyHeaders {
    #[serde(rename = "User-Agent", default)]
    user_agent: Vec<String>,
}

#[derive(Debug, Deserialize)]
struct CaddyRequest {
    method: String,
    uri: String,
    remote_ip: String,
    client_ip: Option<String>,
    #[serde(default)]
    headers: CaddyHeaders,
}

#[derive(Debug, Deserialize)]
struct CaddyLine {
    ts: f64,
    duration: f64,
    status: u16,
    #[serde(default)]
    size: u64,
    request: CaddyRequest,
}

pub struct Converter {
    salt: [u8; SALT_LEN],
    names: BTreeMap<String, String>,
    rules: Vec<UaRule>,
}

impl Converter {
    #[must_use]
    pub fn new(names: BTreeMap<String, String>, user_rules: Vec<UaRule>) -> Self {
        let mut rules = user_rules;
        rules.extend(default_rules());
        Self {
            salt: new_salt(),
            names,
            rules,
        }
    }

    #[cfg(test)]
    fn with_salt(
        salt: [u8; SALT_LEN],
        names: BTreeMap<String, String>,
        user_rules: Vec<UaRule>,
    ) -> Self {
        let mut rules = user_rules;
        rules.extend(default_rules());
        Self { salt, names, rules }
    }

    #[must_use]
    pub fn client(&self, ip: &str) -> String {
        self.names
            .get(ip)
            .cloned()
            .unwrap_or_else(|| pseudonym(&self.salt, ip))
    }

    pub fn line(&self, line: &str) -> serde_json::Result<Record> {
        let parsed: CaddyLine = serde_json::from_str(line)?;
        let ua = parsed
            .request
            .headers
            .user_agent
            .first()
            .map_or("", String::as_str);
        let ip = parsed
            .request
            .client_ip
            .as_deref()
            .unwrap_or(&parsed.request.remote_ip);
        // Caddy writes the line at the end of the request.
        Ok(Record {
            ts: parsed.ts - parsed.duration,
            duration: parsed.duration,
            method: parsed.request.method.to_uppercase(),
            uri: parsed.request.uri,
            status: Some(parsed.status),
            size: Some(parsed.size),
            client: self.client(ip),
            ua_class: classify(ua, &self.rules),
            body: None,
            headers: BTreeMap::new(),
        })
    }
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct ConvertStats {
    pub written: u64,
    pub skipped: u64,
    pub clients: usize,
}

pub fn run(
    input: &Path,
    out: &Path,
    names: BTreeMap<String, String>,
    user_rules: Vec<UaRule>,
) -> Result<ConvertStats> {
    if let (Ok(a), Ok(b)) = (std::fs::canonicalize(input), std::fs::canonicalize(out))
        && a == b
    {
        bail!("--out {} is the access log itself", out.display());
    }
    let converter = Converter::new(names, user_rules);
    let file = File::open(input).with_context(|| format!("open access log {}", input.display()))?;
    let reader = BufReader::with_capacity(1 << 20, file);
    let tmp = temp_path(out);
    let zst = out.extension().is_some_and(|e| e == "zst");
    let outcome = write_corpus(&tmp, zst, reader, &converter, input, out);
    match outcome {
        Ok(stats) => {
            if let Err(e) = std::fs::rename(&tmp, out) {
                let _ = std::fs::remove_file(&tmp);
                return Err(anyhow!(e).context(format!("write {}", out.display())));
            }
            Ok(stats)
        }
        Err(e) => {
            let _ = std::fs::remove_file(&tmp);
            Err(e)
        }
    }
}

fn write_corpus(
    tmp: &Path,
    zst: bool,
    reader: impl BufRead,
    converter: &Converter,
    input: &Path,
    out: &Path,
) -> Result<ConvertStats> {
    let file = File::create(tmp).with_context(|| format!("create {}", tmp.display()))?;
    if zst {
        let enc = zstd::stream::write::Encoder::new(file, 3)
            .with_context(|| format!("zstd encode {}", tmp.display()))?;
        let mut writer = BufWriter::with_capacity(1 << 20, enc);
        let stats = convert_lines(reader, &mut writer, converter, input, out)?;
        let enc = writer
            .into_inner()
            .map_err(|e| e.into_error())
            .with_context(|| format!("write {}", tmp.display()))?;
        enc.finish()
            .with_context(|| format!("zstd encode {}", tmp.display()))?;
        Ok(stats)
    } else {
        let mut writer = BufWriter::with_capacity(1 << 20, file);
        let stats = convert_lines(reader, &mut writer, converter, input, out)?;
        writer
            .flush()
            .with_context(|| format!("flush {}", tmp.display()))?;
        Ok(stats)
    }
}

fn convert_lines<W: Write>(
    reader: impl BufRead,
    writer: &mut W,
    converter: &Converter,
    input: &Path,
    out: &Path,
) -> Result<ConvertStats> {
    let mut stats = ConvertStats::default();
    let mut clients = std::collections::BTreeSet::new();
    let mut first_skip: Option<(usize, String)> = None;
    for (i, line) in reader.split(b'\n').enumerate() {
        let line = line.with_context(|| format!("read {}", input.display()))?;
        let Ok(line) = std::str::from_utf8(&line) else {
            stats.skipped += 1;
            first_skip.get_or_insert((i + 1, "the line is not valid UTF-8".to_string()));
            continue;
        };
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        match converter.line(line) {
            Ok(rec) => {
                clients.insert(rec.client.clone());
                writeln!(writer, "{}", serde_json::to_string(&rec)?)
                    .with_context(|| format!("write {}", out.display()))?;
                stats.written += 1;
            }
            Err(e) => {
                stats.skipped += 1;
                first_skip.get_or_insert((i + 1, crate::corpus::json_reason(&e)));
            }
        }
    }
    if stats.written == 0 {
        match first_skip {
            Some((n, reason)) => bail!(
                "{} holds no Caddy JSON access line, nothing to write (line {n}: {reason})",
                input.display()
            ),
            None => bail!("{} holds no line, nothing to write", input.display()),
        }
    }
    stats.clients = clients.len();
    Ok(stats)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn caddy(ip: &str, ua: &str, method: &str) -> String {
        format!(
            r#"{{"level":"info","ts":1700000000.5,"logger":"http.log.access","msg":"handled request","request":{{"remote_ip":"{ip}","remote_port":"5000","client_ip":"{ip}","proto":"HTTP/1.1","method":"{method}","host":"h","uri":"/a?b=1","headers":{{"User-Agent":["{ua}"]}}}},"duration":0.25,"size":42,"status":200}}"#
        )
    }

    #[test]
    fn a_record_starts_at_the_log_time_minus_the_duration() {
        let c = Converter::with_salt([7u8; SALT_LEN], BTreeMap::new(), Vec::new());
        let rec = c.line(&caddy("203.0.113.1", "curl/8.0", "GET")).unwrap();
        assert!((rec.ts - 1_700_000_000.25).abs() < 1e-6, "{}", rec.ts);
        assert!((rec.duration - 0.25).abs() < 1e-9);
    }

    #[test]
    fn the_client_address_wins_over_the_peer_address() {
        let names = BTreeMap::from([
            ("203.0.113.1".to_string(), "peer".to_string()),
            ("203.0.113.9".to_string(), "client".to_string()),
        ]);
        let c = Converter::with_salt([7u8; SALT_LEN], names, Vec::new());
        let behind = caddy("203.0.113.1", "curl/8.0", "GET").replace(
            r#""client_ip":"203.0.113.1""#,
            r#""client_ip":"203.0.113.9""#,
        );
        assert_eq!(c.line(&behind).unwrap().client, "client");
        let old =
            caddy("203.0.113.1", "curl/8.0", "GET").replace(r#""client_ip":"203.0.113.1","#, "");
        assert_eq!(c.line(&old).unwrap().client, "peer");
    }

    #[test]
    fn default_rules_match_in_order() {
        let r = default_rules();
        assert_eq!(
            classify("Mozilla/5.0 (compatible; GPTBot/1.2)", &r),
            "gptbot"
        );
        assert_eq!(
            classify("Mozilla/5.0 (compatible; ClaudeBot/1.0)", &r),
            "claudebot"
        );
        assert_eq!(
            classify("Mozilla/5.0 (compatible; OAI-SearchBot/1.0)", &r),
            "openai-other"
        );
        assert_eq!(classify("Mozilla/5.0 ChatGPT-User/1.0", &r), "openai-other");
        assert_eq!(
            classify("Mozilla/5.0 (compatible; Bingbot/2.0)", &r),
            "other-bot"
        );
        assert_eq!(classify("some-crawler/1", &r), "other-bot");
        assert_eq!(classify("x spider", &r), "other-bot");
        assert_eq!(classify("masscan", &r), "other-bot");
        assert_eq!(classify("Mozilla/5.0 (X11; Linux)", &r), "browser");
        assert_eq!(classify("curl/8.0", &r), "other");
        assert_eq!(classify("", &r), "other");
    }

    #[test]
    fn user_rules_win_over_the_defaults() {
        let mut rules = vec![UaRule::parse("ours=Mozilla").unwrap()];
        rules.extend(default_rules());
        assert_eq!(
            classify("Mozilla/5.0 (compatible; GPTBot/1.2)", &rules),
            "ours"
        );
        assert_eq!(UaRule::parse("ours=Mozilla").unwrap().needle, "mozilla");
        assert!(UaRule::parse("nope").is_err());
        assert!(UaRule::parse("=x").is_err());
        assert!(UaRule::parse("x=").is_err());
    }

    #[test]
    fn the_same_address_gets_one_pseudonym_inside_a_run() {
        let c = Converter::with_salt([7u8; SALT_LEN], BTreeMap::new(), Vec::new());
        assert_eq!(c.client("203.0.113.9"), c.client("203.0.113.9"));
        assert_ne!(c.client("203.0.113.9"), c.client("203.0.113.10"));
        assert!(c.client("203.0.113.9").starts_with("c-"));
        assert_eq!(c.client("203.0.113.9").len(), 2 + DIGEST_LEN * 2);
    }

    #[test]
    fn a_different_salt_gives_a_different_pseudonym() {
        let a = Converter::with_salt([1u8; SALT_LEN], BTreeMap::new(), Vec::new());
        let b = Converter::with_salt([2u8; SALT_LEN], BTreeMap::new(), Vec::new());
        assert_ne!(a.client("203.0.113.9"), b.client("203.0.113.9"));
    }

    #[test]
    fn named_addresses_stay_in_cleartext() {
        let names = BTreeMap::from([("203.0.113.9".to_string(), "gptbot-1".to_string())]);
        let c = Converter::with_salt([7u8; SALT_LEN], names, Vec::new());
        assert_eq!(c.client("203.0.113.9"), "gptbot-1");
        assert!(c.client("203.0.113.10").starts_with("c-"));
    }

    #[test]
    fn five_lines_convert_and_the_bad_one_is_counted() {
        let dir = std::env::temp_dir().join(format!("reflood-convert-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let input = dir.join("access.log");
        let out = dir.join("corpus.jsonl");
        let mut text = String::new();
        for (ip, ua, m) in [
            ("203.0.113.1", "Mozilla/5.0 (compatible; GPTBot/1.2)", "GET"),
            (
                "203.0.113.2",
                "Mozilla/5.0 (compatible; ClaudeBot/1.0)",
                "GET",
            ),
            ("203.0.113.3", "Mozilla/5.0 (X11; Linux)", "HEAD"),
            ("203.0.113.4", "curl/8.0", "POST"),
            ("203.0.113.1", "Mozilla/5.0 (compatible; GPTBot/1.2)", "GET"),
        ] {
            text.push_str(&caddy(ip, ua, m));
            text.push('\n');
        }
        text.push_str("{\"level\":\"info\",\"msg\":\"served config\"}\n");
        std::fs::write(&input, text).unwrap();

        let names = BTreeMap::from([("203.0.113.1".to_string(), "gptbot-1".to_string())]);
        let stats = run(&input, &out, names, Vec::new()).unwrap();
        assert_eq!(stats.written, 5);
        assert_eq!(
            stats.skipped, 1,
            "the non-access line is counted, not fatal"
        );
        assert_eq!(stats.clients, 4);

        let body = std::fs::read_to_string(&out).unwrap();
        let recs: Vec<Record> = body
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert_eq!(recs.len(), 5);
        assert_eq!(recs[0].client, "gptbot-1");
        assert_eq!(recs[0].ua_class, "gptbot");
        assert_eq!(recs[1].ua_class, "claudebot");
        assert_eq!(recs[2].ua_class, "browser");
        assert_eq!(recs[2].method, "HEAD");
        assert_eq!(recs[3].ua_class, "other");
        assert_eq!(recs[3].method, "POST");
        assert_eq!(recs[4].client, "gptbot-1");
        assert_eq!(recs[0].uri, "/a?b=1");
        assert_eq!(recs[0].status, Some(200));
        assert_eq!(recs[0].size, Some(42));
        assert!((recs[0].duration - 0.25).abs() < f64::EPSILON);
        std::fs::remove_dir_all(&dir).ok();
    }

    fn workdir(tag: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!("reflood-{tag}-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn names_in(dir: &Path) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        names.sort();
        names
    }

    #[test]
    fn a_line_that_is_not_utf8_is_skipped_not_fatal() {
        let dir = workdir("utf8");
        let input = dir.join("access.log");
        let out = dir.join("corpus.jsonl");
        let mut bytes = b"{\"msg\":\"\xff\"}\n".to_vec();
        bytes.extend_from_slice(caddy("203.0.113.1", "curl/8.0", "GET").as_bytes());
        bytes.push(b'\n');
        std::fs::write(&input, bytes).unwrap();
        let stats = run(&input, &out, BTreeMap::new(), Vec::new()).unwrap();
        assert_eq!(stats.written, 1);
        assert_eq!(stats.skipped, 1);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn a_zst_out_is_compressed_and_reads_back() {
        let dir = workdir("convert-zst");
        let input = dir.join("access.log");
        let out = dir.join("corpus.jsonl.zst");
        std::fs::write(&input, caddy("203.0.113.1", "curl/8.0", "GET") + "\n").unwrap();
        let stats = run(&input, &out, BTreeMap::new(), Vec::new()).unwrap();
        assert_eq!(stats.written, 1);
        let bytes = std::fs::read(&out).unwrap();
        assert_eq!(&bytes[..4], &[0x28, 0xb5, 0x2f, 0xfd], "a zstd frame");
        let c = crate::corpus::read(&out).unwrap();
        assert_eq!(c.records.len(), 1);
        assert_eq!(c.records[0].uri, "/a?b=1");
        assert_eq!(names_in(&dir), ["access.log", "corpus.jsonl.zst"]);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn an_out_that_is_the_input_is_refused() {
        let dir = workdir("convert-same");
        let input = dir.join("access.log");
        let text = caddy("203.0.113.1", "curl/8.0", "GET") + "\n";
        std::fs::write(&input, &text).unwrap();
        let again = dir.join(".").join("access.log");
        let err = run(&input, &again, BTreeMap::new(), Vec::new()).unwrap_err();
        assert!(
            err.to_string().contains("is the access log itself"),
            "{err}"
        );
        assert_eq!(std::fs::read_to_string(&input).unwrap(), text);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn a_log_with_no_access_line_writes_nothing_and_names_the_first_skip() {
        let dir = workdir("convert-none");
        let input = dir.join("access.log");
        let out = dir.join("corpus.jsonl");
        std::fs::write(&input, "\n{\"level\":\"info\",\"msg\":\"served config\"}\n").unwrap();
        std::fs::write(&out, "kept\n").unwrap();
        let err = run(&input, &out, BTreeMap::new(), Vec::new()).unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("holds no Caddy JSON access line"), "{msg}");
        assert!(msg.contains("line 2: missing field"), "{msg}");
        assert!(!msg.contains("at line 1"), "{msg}");
        assert_eq!(
            std::fs::read_to_string(&out).unwrap(),
            "kept\n",
            "the old file stays whole"
        );
        assert_eq!(names_in(&dir), ["access.log", "corpus.jsonl"]);
        std::fs::remove_dir_all(&dir).ok();
    }
}
