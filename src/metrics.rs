use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use toml::Value;

pub const STATS: [&str; 9] = [
    "min", "p50", "p90", "p95", "p99", "max", "mean", "sum", "rate",
];

pub const FIXED_EVENTS: [&str; 4] = ["sent", "headers", "first_byte", "end"];

pub const MODES: [&str; 3] = ["http", "llm-openai", "llm-anthropic"];

const MODE_HTTP: &str = include_str!("modes/http.toml");
const MODE_LLMO: &str = include_str!("modes/llm-openai.toml");
const MODE_LLMA: &str = include_str!("modes/llm-anthropic.toml");

#[must_use]
pub fn mode_text(mode: &str) -> Option<&'static str> {
    match mode {
        "http" => Some(MODE_HTTP),
        "llm-openai" => Some(MODE_LLMO),
        "llm-anthropic" => Some(MODE_LLMA),
        _ => None,
    }
}

#[must_use]
pub fn mode_list() -> String {
    MODES.join(", ")
}

const TOP_KEYS: [&str; 2] = ["events", "metrics"];
const EVENT_KEYS: [&str; 4] = ["sse_event", "sse_json", "non_empty", "chunk"];
const METRIC_KEYS: [&str; 7] = ["timer", "gaps", "count", "value", "ratio", "report", "unit"];
const KIND_KEYS: [&str; 5] = ["timer", "gaps", "count", "value", "ratio"];
const SOURCE_KEYS: [&str; 4] = ["header", "body_json", "event", "json"];

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckError(String);

impl fmt::Display for CheckError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for CheckError {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Errors(Vec<CheckError>);

impl Errors {
    #[must_use]
    pub fn lines(&self) -> &[CheckError] {
        &self.0
    }
    #[must_use]
    pub fn len(&self) -> usize {
        self.0.len()
    }
}

impl fmt::Display for Errors {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (i, e) in self.0.iter().enumerate() {
            if i > 0 {
                writeln!(f)?;
            }
            write!(f, "{e}")?;
        }
        Ok(())
    }
}

impl std::error::Error for Errors {}

fn push(errors: &mut Vec<CheckError>, text: String) {
    errors.push(CheckError(text));
}

fn valid_name(name: &str) -> bool {
    let mut chars = name.chars();
    match chars.next() {
        Some(c) if c.is_ascii_lowercase() => {
            chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
        }
        _ => false,
    }
}

fn name_message(name: &str) -> String {
    format!("bad name `{name}`: use lowercase letters, digits and `_`, starting with a letter")
}

fn valid_pointer(p: &str) -> bool {
    p.is_empty() || p.starts_with('/')
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Occ {
    Every,
    First,
    Last,
}

impl Occ {
    fn word(self) -> &'static str {
        match self {
            Occ::Every => "",
            Occ::First => "first:",
            Occ::Last => "last:",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Ref {
    pub occ: Occ,
    pub name: String,
}

fn parse_ref(text: &str) -> Option<Ref> {
    let (occ, name) = if let Some(rest) = text.strip_prefix("first:") {
        (Occ::First, rest)
    } else if let Some(rest) = text.strip_prefix("last:") {
        (Occ::Last, rest)
    } else {
        (Occ::Every, text)
    };
    if name.is_empty() || !valid_name(name) {
        return None;
    }
    Some(Ref {
        occ,
        name: name.to_string(),
    })
}

pub struct Input {
    ident: String,
    events: Vec<EventDecl>,
    metrics: Vec<MetricDecl>,
    errors: Vec<CheckError>,
}

struct EventDecl {
    name: String,
    def: Option<EventDef>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct EventDef {
    pub sse_event: Option<String>,
    pub sse_json: Option<String>,
    pub non_empty: bool,
    pub chunk: bool,
}

struct MetricDecl {
    ident: String,
    name: String,
    kind: Option<Kind>,
    report: Option<Vec<String>>,
    unit: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Metric {
    name: String,
    kind: Kind,
    report: Vec<String>,
    unit: String,
}

#[derive(Debug, Clone, PartialEq)]
enum Kind {
    Timer { from: Ref, to: Ref },
    Gaps { event: String },
    Count { event: String },
    Value { sources: Vec<ValueSource> },
    Ratio { num: String, den: String },
}

#[derive(Debug, Clone, PartialEq)]
pub enum ValueSource {
    Header(String),
    BodyJson(String),
    Event(Ref, String),
}

#[derive(Debug, Clone, PartialEq)]
pub struct MetricSet {
    events: BTreeMap<String, EventDef>,
    metrics: Vec<Metric>,
}

impl MetricSet {
    #[must_use]
    pub fn events(&self) -> &BTreeMap<String, EventDef> {
        &self.events
    }
    #[must_use]
    pub fn metrics(&self) -> &[Metric] {
        &self.metrics
    }
}

impl Metric {
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }
    #[must_use]
    pub fn report(&self) -> &[String] {
        &self.report
    }
    #[must_use]
    pub fn unit(&self) -> &str {
        &self.unit
    }
    #[must_use]
    pub fn detail(&self) -> String {
        detail_of(&self.kind)
    }
    #[must_use]
    pub fn kind_word(&self) -> &'static str {
        match &self.kind {
            Kind::Timer { .. } => "timer",
            Kind::Gaps { .. } => "gaps",
            Kind::Count { .. } => "count",
            Kind::Value { .. } => "value",
            Kind::Ratio { .. } => "ratio",
        }
    }
    #[must_use]
    pub fn timer_points(&self) -> Option<(&Ref, &Ref)> {
        match &self.kind {
            Kind::Timer { from, to } => Some((from, to)),
            _ => None,
        }
    }
    #[must_use]
    pub fn gaps_event(&self) -> Option<&str> {
        match &self.kind {
            Kind::Gaps { event } => Some(event),
            _ => None,
        }
    }
    #[must_use]
    pub fn count_event(&self) -> Option<&str> {
        match &self.kind {
            Kind::Count { event } => Some(event),
            _ => None,
        }
    }
    #[must_use]
    pub fn is_fixed_point(r: &Ref) -> bool {
        r.occ == Occ::Every && FIXED_EVENTS.contains(&r.name.as_str())
    }
    #[must_use]
    pub fn value_sources(&self) -> &[ValueSource] {
        match &self.kind {
            Kind::Value { sources } => sources,
            _ => &[],
        }
    }
    #[must_use]
    pub fn ratio_parts(&self) -> Option<(&str, &str)> {
        match &self.kind {
            Kind::Ratio { num, den } => Some((num, den)),
            _ => None,
        }
    }
}

fn show_ref(r: &Ref) -> String {
    format!("{}{}", r.occ.word(), r.name)
}

fn show_source(s: &ValueSource) -> String {
    match s {
        ValueSource::Header(h) => format!("{{ header = {h:?} }}"),
        ValueSource::BodyJson(p) => format!("{{ body_json = {p:?} }}"),
        ValueSource::Event(r, p) => format!("{{ event = {:?}, json = {p:?} }}", show_ref(r)),
    }
}

fn detail_of(kind: &Kind) -> String {
    match kind {
        Kind::Timer { from, to } => format!("timer [{}, {}]", show_ref(from), show_ref(to)),
        Kind::Gaps { event } => format!("gaps {event}"),
        Kind::Count { event } => format!("count {event}"),
        Kind::Value { sources } => {
            let listed: Vec<String> = sources.iter().map(show_source).collect();
            if listed.len() == 1 {
                format!("value {}", listed[0])
            } else {
                format!("value [{}]", listed.join(", "))
            }
        }
        Kind::Ratio { num, den } => format!("ratio [{num}, {den}]"),
    }
}

fn default_report(kind: &Kind) -> Vec<String> {
    let stats: &[&str] = match kind {
        Kind::Timer { .. } | Kind::Gaps { .. } => &["p50", "p95", "p99", "max"],
        Kind::Count { .. } | Kind::Value { .. } => &["p50", "p99", "sum"],
        Kind::Ratio { .. } => &["p50", "p99", "mean"],
    };
    stats.iter().map(|s| (*s).to_string()).collect()
}

fn default_unit(kind: &Kind) -> String {
    match kind {
        Kind::Timer { .. } | Kind::Gaps { .. } => "ms".to_string(),
        _ => String::new(),
    }
}

#[must_use]
pub fn parse(ident: &str, text: &str) -> Input {
    let mut input = Input {
        ident: ident.to_string(),
        events: Vec::new(),
        metrics: Vec::new(),
        errors: Vec::new(),
    };
    let table: Table = match toml::from_str(text) {
        Ok(t) => t,
        Err(e) => {
            push(&mut input.errors, format!("{ident}: {e}"));
            return input;
        }
    };
    for (key, val) in &table {
        if !TOP_KEYS.contains(&key.as_str()) {
            push(
                &mut input.errors,
                format!("{ident}: unknown key `{key}`: the file holds [events] and [metrics]"),
            );
            continue;
        }
        if key == "events" {
            walk_events(ident, val, &mut input.events, &mut input.errors);
        } else {
            walk_metrics(ident, val, &mut input.metrics, &mut input.errors);
        }
    }
    input
}

type Table = toml::map::Map<String, Value>;

fn as_table(val: &Value) -> Option<&Table> {
    match val {
        Value::Table(t) => Some(t),
        _ => None,
    }
}

fn str_at(table: &Table, key: &str, path: &str, errors: &mut Vec<CheckError>) -> Option<String> {
    match table.get(key) {
        None => None,
        Some(Value::String(s)) => Some(s.clone()),
        Some(_) => {
            push(errors, format!("{path}: `{key}` must be a string"));
            None
        }
    }
}

fn bool_at(table: &Table, key: &str, path: &str, errors: &mut Vec<CheckError>) -> Option<bool> {
    match table.get(key) {
        None => None,
        Some(Value::Boolean(b)) => Some(*b),
        Some(_) => {
            push(errors, format!("{path}: `{key}` must be true or false"));
            None
        }
    }
}

fn pointer_at(
    table: &Table,
    key: &str,
    path: &str,
    errors: &mut Vec<CheckError>,
) -> Option<String> {
    let text = str_at(table, key, path, errors)?;
    if !valid_pointer(&text) {
        push(
            errors,
            format!(
                "{path}: `{key}` {text:?} is not a JSON pointer: it must be empty or start with `/`"
            ),
        );
        return None;
    }
    Some(text)
}

fn walk_events(ident: &str, val: &Value, out: &mut Vec<EventDecl>, errors: &mut Vec<CheckError>) {
    let Some(section) = as_table(val) else {
        push(errors, format!("{ident}: `events` must be a table"));
        return;
    };
    for (name, item) in section {
        let path = format!("{ident} [events] {name}");
        if !valid_name(name) {
            push(errors, format!("{path}: {}", name_message(name)));
        }
        let before = errors.len();
        let def = match as_table(item) {
            None => {
                push(errors, format!("{path}: wants a table of matchers"));
                None
            }
            Some(table) => {
                for key in table.keys() {
                    if !EVENT_KEYS.contains(&key.as_str()) {
                        push(errors, format!("{path}: unknown key `{key}`"));
                    }
                }
                let sse_event = str_at(table, "sse_event", &path, errors);
                let sse_json = pointer_at(table, "sse_json", &path, errors);
                let non_empty_present = table.contains_key("non_empty");
                let non_empty = bool_at(table, "non_empty", &path, errors);
                let chunk = bool_at(table, "chunk", &path, errors);
                if non_empty_present && !table.contains_key("sse_json") {
                    push(errors, format!("{path}: `non_empty` needs `sse_json`"));
                }
                if chunk.is_some() && (sse_event.is_some() || table.contains_key("sse_json")) {
                    push(
                        errors,
                        format!("{path}: `chunk` cannot be with `sse_event` or `sse_json`"),
                    );
                }
                let has_matcher = table.contains_key("sse_event")
                    || table.contains_key("sse_json")
                    || table
                        .get("chunk")
                        .is_some_and(|v| v.as_bool() != Some(false));
                if !has_matcher {
                    push(
                        errors,
                        format!(
                            "{path}: no matcher: give `sse_event`, `sse_json` or `chunk = true`"
                        ),
                    );
                }
                if errors.len() > before {
                    None
                } else {
                    Some(EventDef {
                        sse_event,
                        sse_json,
                        non_empty: non_empty.unwrap_or(false),
                        chunk: chunk.unwrap_or(false),
                    })
                }
            }
        };
        out.push(EventDecl {
            name: name.clone(),
            def,
        });
    }
}

fn walk_metrics(ident: &str, val: &Value, out: &mut Vec<MetricDecl>, errors: &mut Vec<CheckError>) {
    let Some(section) = as_table(val) else {
        push(errors, format!("{ident}: `metrics` must be a table"));
        return;
    };
    for (name, item) in section {
        let path = format!("{ident} [metrics] {name}");
        if !valid_name(name) {
            push(errors, format!("{path}: {}", name_message(name)));
        }
        let before = errors.len();
        let decl = match as_table(item) {
            None => {
                push(errors, format!("{path}: wants a table of metric keys"));
                None
            }
            Some(table) => {
                for key in table.keys() {
                    if !METRIC_KEYS.contains(&key.as_str()) {
                        push(errors, format!("{path}: unknown key `{key}`"));
                    }
                }
                let kind = walk_kind(table, &path, errors);
                let report = walk_report(table, &path, errors);
                let unit = walk_unit(table, &path, errors);
                if errors.len() > before {
                    None
                } else {
                    Some((kind, report, unit))
                }
            }
        };
        out.push(MetricDecl {
            ident: ident.to_string(),
            name: name.clone(),
            kind: decl.as_ref().and_then(|(k, _, _)| k.clone()),
            report: decl.as_ref().and_then(|(_, r, _)| r.clone()),
            unit: decl.as_ref().and_then(|(_, _, u)| u.clone()),
        });
    }
}

fn walk_kind(table: &Table, path: &str, errors: &mut Vec<CheckError>) -> Option<Kind> {
    let present: Vec<&str> = KIND_KEYS
        .iter()
        .copied()
        .filter(|k| table.contains_key(*k))
        .collect();
    match present.len() {
        0 => {
            push(
                errors,
                format!(
                    "{path}: wants exactly one kind key, got 0: \
                     timer, gaps, count, value or ratio"
                ),
            );
            None
        }
        1 => {
            let key = present[0];
            let val = table.get(key)?;
            parse_kind(key, val, path, errors)
        }
        n => {
            let listed: Vec<String> = present.iter().map(|k| format!("`{k}`")).collect();
            push(
                errors,
                format!(
                    "{path}: wants exactly one kind key, got {n}: {}",
                    listed.join(", ")
                ),
            );
            None
        }
    }
}

fn parse_kind(key: &str, val: &Value, path: &str, errors: &mut Vec<CheckError>) -> Option<Kind> {
    let before = errors.len();
    let kind = match key {
        "timer" => parse_timer(val, path, errors),
        "gaps" => parse_bare(val, key, path, errors).map(|event| Kind::Gaps { event }),
        "count" => parse_bare(val, key, path, errors).map(|event| Kind::Count { event }),
        "value" => parse_value(val, path, errors).map(|sources| Kind::Value { sources }),
        "ratio" => parse_ratio(val, path, errors),
        _ => None,
    };
    if errors.len() > before { None } else { kind }
}

fn parse_timer(val: &Value, path: &str, errors: &mut Vec<CheckError>) -> Option<Kind> {
    let Value::Array(items) = val else {
        push(
            errors,
            format!("{path}: `timer` must be an array of two event points"),
        );
        return None;
    };
    if items.len() != 2 {
        push(
            errors,
            format!(
                "{path}: `timer` needs two event points, got {}",
                items.len()
            ),
        );
        return None;
    }
    let mut points = Vec::with_capacity(2);
    for (i, item) in items.iter().enumerate() {
        let Value::String(text) = item else {
            push(
                errors,
                format!("{path}: `timer` point {} must be a string", i + 1),
            );
            return None;
        };
        match parse_ref(text) {
            Some(r) => points.push(r),
            None => {
                push(
                    errors,
                    format!(
                        "{path}: `{text}` is not an event reference: \
                         use `<event>`, `first:<event>` or `last:<event>`"
                    ),
                );
                return None;
            }
        }
    }
    let from = points.remove(0);
    let to = points.remove(0);
    Some(Kind::Timer { from, to })
}

fn parse_bare(val: &Value, key: &str, path: &str, errors: &mut Vec<CheckError>) -> Option<String> {
    let Value::String(text) = val else {
        push(
            errors,
            format!("{path}: `{key}` must be one event name, written as a string"),
        );
        return None;
    };
    match parse_ref(text) {
        Some(r) if r.occ == Occ::Every => Some(r.name),
        _ => {
            if let Some(r) = parse_ref(text) {
                push(
                    errors,
                    format!(
                        "{path}: `{key}` wants one bare event name, got `{}{}`",
                        r.occ.word(),
                        r.name
                    ),
                );
            } else {
                push(
                    errors,
                    format!(
                        "{path}: `{key}` wants one bare event name, got `{text}`: \
                         a name is lowercase letters, digits and `_`"
                    ),
                );
            }
            None
        }
    }
}

fn parse_value(val: &Value, path: &str, errors: &mut Vec<CheckError>) -> Option<Vec<ValueSource>> {
    let items: Vec<&Value> = match val {
        Value::Table(_) => vec![val],
        Value::Array(arr) => {
            if arr.is_empty() {
                push(errors, format!("{path}: `value` needs at least one source"));
                return None;
            }
            arr.iter().collect()
        }
        _ => {
            push(
                errors,
                format!("{path}: `value` wants a source table or an array of them"),
            );
            return None;
        }
    };
    let mut sources = Vec::with_capacity(items.len());
    for (i, item) in items.iter().enumerate() {
        let idx = i + 1;
        sources.push(parse_source(item, path, idx, errors)?);
    }
    Some(sources)
}

fn parse_source(
    val: &Value,
    path: &str,
    idx: usize,
    errors: &mut Vec<CheckError>,
) -> Option<ValueSource> {
    let where_at = format!("{path}: source {idx}");
    let before = errors.len();
    let table = match as_table(val) {
        Some(t) => t,
        None => {
            push(
                errors,
                format!("{where_at}: must be a table of `header`, `body_json` or `event`"),
            );
            return None;
        }
    };
    for key in table.keys() {
        if !SOURCE_KEYS.contains(&key.as_str()) {
            push(errors, format!("{where_at}: unknown key `{key}`"));
        }
    }
    let header = str_at(table, "header", &where_at, errors);
    let body_json = pointer_at(table, "body_json", &where_at, errors);
    let event = str_at(table, "event", &where_at, errors);
    let json = pointer_at(table, "json", &where_at, errors);

    let given: Vec<&str> = SOURCE_KEYS
        .iter()
        .copied()
        .filter(|k| table.contains_key(*k))
        .collect();
    let out = match given.as_slice() {
        ["header"] => {
            let h = header?;
            if h.is_empty() {
                push(errors, format!("{where_at}: `header` needs a name"));
                None
            } else {
                Some(ValueSource::Header(h))
            }
        }
        ["body_json"] => {
            let p = body_json?;
            Some(ValueSource::BodyJson(p))
        }
        ["event", "json"] => {
            let (Some(e), Some(p)) = (event, json) else {
                return None;
            };
            match parse_ref(&e) {
                Some(r) => Some(ValueSource::Event(r, p)),
                None => {
                    push(
                        errors,
                        format!(
                            "{where_at}: `{e}` is not an event reference: \
                             use `<event>`, `first:<event>` or `last:<event>`"
                        ),
                    );
                    None
                }
            }
        }
        ["event"] => {
            push(
                errors,
                format!("{where_at}: `event` needs `json` beside it"),
            );
            None
        }
        ["json"] => {
            push(
                errors,
                format!("{where_at}: `json` needs `event` beside it"),
            );
            None
        }
        [] => {
            push(
                errors,
                format!("{where_at}: give `header`, `body_json`, or `event` with `json`"),
            );
            None
        }
        _ => {
            let listed: Vec<String> = given.iter().map(|k| format!("`{k}`")).collect();
            push(
                errors,
                format!(
                    "{where_at}: a source has one form, got {}",
                    listed.join(", ")
                ),
            );
            None
        }
    };
    if errors.len() > before { None } else { out }
}

fn parse_ratio(val: &Value, path: &str, errors: &mut Vec<CheckError>) -> Option<Kind> {
    let Value::Array(items) = val else {
        push(
            errors,
            format!("{path}: `ratio` must be an array of two metric names"),
        );
        return None;
    };
    if items.len() != 2 {
        push(
            errors,
            format!(
                "{path}: `ratio` needs two metric names, got {}",
                items.len()
            ),
        );
        return None;
    }
    let mut names = Vec::with_capacity(2);
    for (i, item) in items.iter().enumerate() {
        let Value::String(text) = item else {
            push(
                errors,
                format!("{path}: `ratio` item {} must be a string", i + 1),
            );
            return None;
        };
        if !valid_name(text) {
            push(errors, format!("{path}: {}", name_message(text)));
            return None;
        }
        names.push(text.clone());
    }
    Some(Kind::Ratio {
        num: names[0].clone(),
        den: names[1].clone(),
    })
}

fn walk_report(table: &Table, path: &str, errors: &mut Vec<CheckError>) -> Option<Vec<String>> {
    let val = table.get("report")?;
    let Value::Array(items) = val else {
        push(
            errors,
            format!("{path}: `report` must be an array of statistic names"),
        );
        return None;
    };
    let mut out = Vec::with_capacity(items.len());
    for (i, item) in items.iter().enumerate() {
        let Value::String(text) = item else {
            push(
                errors,
                format!("{path}: `report` item {} must be a string", i + 1),
            );
            return None;
        };
        if !STATS.contains(&text.as_str()) {
            push(
                errors,
                format!(
                    "{path}: unknown statistic `{text}`: use {}",
                    STATS.join(", ")
                ),
            );
            return None;
        }
        out.push(text.clone());
    }
    Some(out)
}

fn walk_unit(table: &Table, path: &str, errors: &mut Vec<CheckError>) -> Option<String> {
    str_at(table, "unit", path, errors)
}

pub fn validate(inputs: &[Input]) -> Result<MetricSet, Errors> {
    let mut errors: Vec<CheckError> = Vec::new();

    for input in inputs {
        errors.extend(input.errors.iter().cloned());
    }

    let mut event_owner: BTreeMap<String, &str> = BTreeMap::new();
    let mut events: BTreeMap<String, EventDef> = BTreeMap::new();
    let mut metric_owner: BTreeMap<String, &str> = BTreeMap::new();
    let mut order: Vec<&MetricDecl> = Vec::new();
    for input in inputs {
        for decl in &input.events {
            if FIXED_EVENTS.contains(&decl.name.as_str()) {
                push(
                    &mut errors,
                    format!(
                        "{} [events] {}: also a fixed event ({}): a file cannot declare it",
                        input.ident,
                        decl.name,
                        FIXED_EVENTS.join(", ")
                    ),
                );
            } else if let Some(first) = event_owner.get(&decl.name) {
                push(
                    &mut errors,
                    format!(
                        "{} [events] {}: also declared in {first}",
                        input.ident, decl.name
                    ),
                );
            } else {
                event_owner.insert(decl.name.clone(), &input.ident);
                if let Some(def) = &decl.def {
                    events.insert(decl.name.clone(), def.clone());
                }
            }
        }
        for decl in &input.metrics {
            if let Some(first) = metric_owner.get(&decl.name) {
                push(
                    &mut errors,
                    format!(
                        "{} [metrics] {}: also declared in {first}",
                        input.ident, decl.name
                    ),
                );
            } else {
                metric_owner.insert(decl.name.clone(), &input.ident);
                order.push(decl);
            }
        }
    }

    let mut known_events: BTreeSet<&str> = event_owner.keys().map(String::as_str).collect();
    known_events.extend(FIXED_EVENTS);
    let mut metrics: Vec<Metric> = Vec::new();
    for decl in &order {
        let path = format!("{} [metrics] {}", decl.ident, decl.name);
        let Some(kind) = &decl.kind else {
            continue;
        };
        let resolved = resolve(kind, &path, &known_events, &events, &mut errors);
        if !resolved {
            continue;
        }
        let report = decl.report.clone().unwrap_or_else(|| default_report(kind));
        let unit = decl.unit.clone().unwrap_or_else(|| default_unit(kind));
        metrics.push(Metric {
            name: decl.name.clone(),
            kind: kind.clone(),
            report,
            unit,
        });
    }

    let mut kinds: BTreeMap<&str, &Kind> = BTreeMap::new();
    for decl in &order {
        if let Some(kind) = &decl.kind {
            kinds.insert(&decl.name, kind);
        }
    }
    for decl in &order {
        let Some(Kind::Ratio { num, den }) = &decl.kind else {
            continue;
        };
        let path = format!("{} [metrics] {}", decl.ident, decl.name);
        for target in [num, den] {
            if !metric_owner.contains_key(target) {
                push(&mut errors, format!("{path}: unknown metric `{target}`"));
                continue;
            }
            if target == &decl.name {
                push(&mut errors, format!("{path}: a ratio cannot use itself"));
                continue;
            }
            if matches!(kinds.get(target.as_str()), Some(Kind::Gaps { .. })) {
                push(
                    &mut errors,
                    format!(
                        "{path}: `{target}` is a gaps metric: \
                         a ratio needs one value per request"
                    ),
                );
            }
        }
    }
    rayons(&order, &kinds, &metric_owner, &mut errors);

    if errors.is_empty() {
        Ok(MetricSet { events, metrics })
    } else {
        Err(Errors(errors))
    }
}

fn resolve(
    kind: &Kind,
    path: &str,
    known_events: &BTreeSet<&str>,
    events: &BTreeMap<String, EventDef>,
    errors: &mut Vec<CheckError>,
) -> bool {
    match kind {
        Kind::Timer { from, to } => {
            let a = one_point(from, path, known_events, errors);
            let b = one_point(to, path, known_events, errors);
            a && b
        }
        Kind::Gaps { event } | Kind::Count { event } => {
            if !known_events.contains(event.as_str()) {
                push(
                    errors,
                    format!(
                        "{path}: unknown event `{event}`: a stream kind names a declared event, \
                         not a fixed one ({})",
                        FIXED_EVENTS.join(", ")
                    ),
                );
                return false;
            }
            if FIXED_EVENTS.contains(&event.as_str()) {
                push(
                    errors,
                    format!(
                        "{path}: fixed event `{event}` never repeats: \
                         a stream kind needs a declared event",
                    ),
                );
                return false;
            }
            true
        }
        Kind::Value { sources } => {
            let mut ok = true;
            for source in sources {
                if let ValueSource::Event(r, _) = source {
                    if !any_point(r, path, known_events, errors) {
                        ok = false;
                        continue;
                    }
                    if FIXED_EVENTS.contains(&r.name.as_str()) {
                        push(
                            errors,
                            format!(
                                "{path}: fixed event `{}` carries no JSON: \
                                 a `json` pointer needs a declared event",
                                r.name
                            ),
                        );
                        ok = false;
                        continue;
                    }
                    if events.get(&r.name).is_some_and(|def| def.chunk) {
                        push(
                            errors,
                            format!(
                                "{path}: event `{}` matches chunks, not JSON: \
                                 a `json` pointer needs an event with `sse_event` or `sse_json`",
                                r.name
                            ),
                        );
                        ok = false;
                    }
                }
            }
            ok
        }
        Kind::Ratio { .. } => true,
    }
}

fn one_point(r: &Ref, path: &str, known: &BTreeSet<&str>, errors: &mut Vec<CheckError>) -> bool {
    if !known.contains(r.name.as_str()) {
        push(errors, format!("{path}: unknown event `{}`", r.name));
        return false;
    }
    if FIXED_EVENTS.contains(&r.name.as_str()) {
        if r.occ != Occ::Every {
            push(
                errors,
                format!(
                    "{path}: fixed event `{}` has one point: drop the `{}` prefix",
                    r.name,
                    r.occ.word()
                ),
            );
            return false;
        }
        return true;
    }
    if r.occ == Occ::Every {
        push(
            errors,
            format!(
                "{path}: event `{}` happens more than once: use `first:{}` or `last:{}`",
                r.name, r.name, r.name
            ),
        );
        return false;
    }
    true
}

fn any_point(r: &Ref, path: &str, known: &BTreeSet<&str>, errors: &mut Vec<CheckError>) -> bool {
    if !known.contains(r.name.as_str()) {
        push(errors, format!("{path}: unknown event `{}`", r.name));
        return false;
    }
    if FIXED_EVENTS.contains(&r.name.as_str()) && r.occ != Occ::Every {
        push(
            errors,
            format!(
                "{path}: fixed event `{}` has one point: drop the `{}` prefix",
                r.name,
                r.occ.word()
            ),
        );
        return false;
    }
    true
}

fn rayons(
    order: &[&MetricDecl],
    kinds: &BTreeMap<&str, &Kind>,
    owner: &BTreeMap<String, &str>,
    errors: &mut Vec<CheckError>,
) {
    let mut color: BTreeMap<&str, u8> = BTreeMap::new();
    let mut stack: Vec<&str> = Vec::new();
    for decl in order {
        if matches!(&decl.kind, Some(Kind::Ratio { .. })) {
            walk(
                decl.name.as_str(),
                kinds,
                owner,
                &mut color,
                &mut stack,
                errors,
            );
        }
    }
}

fn walk<'a>(
    node: &'a str,
    kinds: &BTreeMap<&'a str, &'a Kind>,
    owner: &BTreeMap<String, &str>,
    color: &mut BTreeMap<&'a str, u8>,
    stack: &mut Vec<&'a str>,
    errors: &mut Vec<CheckError>,
) {
    if color.get(node) == Some(&2) {
        return;
    }
    color.insert(node, 1);
    stack.push(node);
    let mut edges: Vec<&str> = Vec::new();
    if let Some(Kind::Ratio { num, den }) = kinds.get(node) {
        for target in [num, den] {
            if target != node && kinds.contains_key(target.as_str()) {
                edges.push(target);
            }
        }
    }
    for target in edges {
        match color.get(target).copied() {
            Some(2) => {}
            Some(1) => {
                let start = stack.iter().position(|n| *n == target).unwrap_or(0);
                let mut names: Vec<&str> = stack[start..].to_vec();
                names.push(target);
                let name = node;
                let ident = owner.get(name).copied().unwrap_or("<file>");
                push(
                    errors,
                    format!("{ident} [metrics] {name}: cycle: {}", names.join(" -> ")),
                );
            }
            _ => walk(target, kinds, owner, color, stack, errors),
        }
    }
    stack.pop();
    color.insert(node, 2);
}

#[cfg(test)]
mod tests {
    use super::*;

    fn errors_of(ident: &str, text: &str) -> Vec<String> {
        let input = parse(ident, text);
        match validate(&[input]) {
            Ok(_) => Vec::new(),
            Err(e) => e.lines().iter().map(ToString::to_string).collect(),
        }
    }

    fn one(text: &str) -> String {
        let all = errors_of("f.toml", text);
        assert_eq!(all.len(), 1, "expected one problem, got {all:?}");
        all[0].clone()
    }

    fn ok(ident: &str, text: &str) -> MetricSet {
        let input = parse(ident, text);
        match validate(&[input]) {
            Ok(set) => set,
            Err(e) => panic!("{e}"),
        }
    }

    fn error_text(e: &Errors) -> String {
        e.lines()
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join("\n")
    }

    #[test]
    fn a_valid_file_validates() {
        let set = ok(
            "f.toml",
            "[events]\ntok = { sse_json = \"/c\", non_empty = true }\n\n\
             [metrics]\ntotal = { timer = [\"sent\", \"end\"] }\n\
             ttft = { timer = [\"sent\", \"first:tok\"] }\n\
             every = { value = [{ event = \"tok\", json = \"/u\" }] }\n",
        );
        assert_eq!(set.metrics().len(), 3);
        assert_eq!(set.events().len(), 1);
        let get = |n: &str| set.metrics().iter().find(|m| m.name() == n).unwrap();
        assert_eq!(get("total").detail(), "timer [sent, end]");
        assert_eq!(get("total").unit(), "ms");
        assert_eq!(
            get("total").report(),
            ["p50", "p95", "p99", "max"],
            "a timer defaults to p50, p95, p99 and max"
        );
        assert_eq!(get("ttft").detail(), "timer [sent, first:tok]");
        assert_eq!(
            get("every").detail(),
            "value { event = \"tok\", json = \"/u\" }",
            "one source prints bare, a list of them gets brackets"
        );
        assert_eq!(
            get("every").report(),
            ["p50", "p99", "sum"],
            "a value defaults to p50, p99 and sum"
        );
    }

    #[test]
    fn an_unknown_key_is_an_error() {
        assert_eq!(
            one("[metrics]\nm = { count = \"sent\", bogus = 1 }\n"),
            "f.toml [metrics] m: unknown key `bogus`"
        );
        assert_eq!(
            one("[events]\ne = { chunk = true, nope = 1 }\n"),
            "f.toml [events] e: unknown key `nope`"
        );
        assert!(one("other = {}\n").contains("unknown key `other`"));
    }

    #[test]
    fn zero_or_two_kind_keys_is_an_error() {
        assert_eq!(
            one("[metrics]\nm = { report = [\"p50\"] }\n"),
            "f.toml [metrics] m: wants exactly one kind key, got 0: \
             timer, gaps, count, value or ratio"
        );
        assert_eq!(
            one("[metrics]\nm = { gaps = \"sent\", count = \"sent\" }\n"),
            "f.toml [metrics] m: wants exactly one kind key, got 2: `gaps`, `count`"
        );
    }

    #[test]
    fn an_unknown_event_or_metric_reference_is_an_error() {
        assert_eq!(
            one("[metrics]\nm = { timer = [\"sent\", \"gone\"] }\n"),
            "f.toml [metrics] m: unknown event `gone`"
        );
        assert_eq!(
            one("[metrics]\nr = { ratio = [\"total\", \"missing\"] }\n\
                 total = { timer = [\"sent\", \"end\"] }\n"),
            "f.toml [metrics] r: unknown metric `missing`"
        );
    }

    #[test]
    fn a_fixed_name_cannot_be_declared() {
        assert_eq!(
            one("[events]\nsent = { chunk = true }\n"),
            "f.toml [events] sent: also a fixed event (sent, headers, first_byte, end): \
             a file cannot declare it"
        );
    }

    #[test]
    fn first_and_last_are_wrong_on_a_fixed_event() {
        assert_eq!(
            one("[metrics]\nm = { timer = [\"first:sent\", \"end\"] }\n"),
            "f.toml [metrics] m: fixed event `sent` has one point: drop the `first:` prefix"
        );
        assert!(
            one("[metrics]\nm = { timer = [\"sent\", \"last:end\"] }\n")
                .contains("drop the `last:` prefix")
        );
    }

    #[test]
    fn a_bare_event_is_wrong_where_one_point_is_needed() {
        assert_eq!(
            one("[events]\ntok = { chunk = true }\n\n\
                 [metrics]\nm = { timer = [\"sent\", \"tok\"] }\n"),
            "f.toml [metrics] m: event `tok` happens more than once: \
             use `first:tok` or `last:tok`"
        );
    }

    #[test]
    fn a_stream_kind_needs_a_declared_event() {
        assert_eq!(
            one("[metrics]\ng = { gaps = \"sent\" }\n"),
            "f.toml [metrics] g: fixed event `sent` never repeats: \
             a stream kind needs a declared event"
        );
        assert_eq!(
            one("[metrics]\nc = { count = \"end\" }\n"),
            "f.toml [metrics] c: fixed event `end` never repeats: \
             a stream kind needs a declared event"
        );
        assert_eq!(
            one("[metrics]\nc = { count = \"nope\" }\n"),
            "f.toml [metrics] c: unknown event `nope`: \
             a stream kind names a declared event, not a fixed one \
             (sent, headers, first_byte, end)"
        );
        assert!(
            one("[metrics]\ng = { gaps = \"gone\" }\n").contains("unknown event `gone`"),
            "gaps refuses an unknown event too"
        );
        assert_eq!(
            one("[events]\ntok = { chunk = true }\n\n[metrics]\ng = { gaps = \"first:tok\" }\n"),
            "f.toml [metrics] g: `gaps` wants one bare event name, got `first:tok`"
        );
        assert!(
            errors_of(
                "f.toml",
                "[events]\ntok = { chunk = true }\n\n[metrics]\nc = { count = \"tok\" }\n"
            )
            .is_empty()
        );
    }

    #[test]
    fn a_ratio_on_gaps_on_itself_or_in_a_cycle_is_an_error() {
        assert_eq!(
            one("[events]\ntok = { chunk = true }\n\n\
                 [metrics]\ng = { gaps = \"tok\" }\n\
                 total = { timer = [\"sent\", \"end\"] }\n\
                 r = { ratio = [\"total\", \"g\"] }\n"),
            "f.toml [metrics] r: `g` is a gaps metric: \
             a ratio needs one value per request"
        );
        assert_eq!(
            one("[metrics]\ntotal = { timer = [\"sent\", \"end\"] }\n\
                 r = { ratio = [\"r\", \"total\"] }\n"),
            "f.toml [metrics] r: a ratio cannot use itself"
        );
        let cycle = one("[metrics]\na = { ratio = [\"b\", \"total\"] }\n\
             b = { ratio = [\"a\", \"total\"] }\n\
             total = { timer = [\"sent\", \"end\"] }\n");
        assert!(
            cycle.contains("cycle:") && cycle.contains("a -> b -> a"),
            "got {cycle}"
        );
    }

    #[test]
    fn a_bad_json_pointer_is_an_error() {
        assert_eq!(
            one("[events]\ne = { sse_json = \"choices/0\" }\n"),
            "f.toml [events] e: `sse_json` \"choices/0\" is not a JSON pointer: \
             it must be empty or start with `/`"
        );
        assert!(
            one("[metrics]\nm = { value = [{ body_json = \"nope\" }] }\n")
                .contains("is not a JSON pointer")
        );
    }

    #[test]
    fn a_json_source_on_a_chunk_event_is_an_error() {
        assert_eq!(
            one("[events]\ne = { chunk = true }\n\n\
                 [metrics]\nm = { value = [{ event = \"e\", json = \"/n\" }] }\n"),
            "f.toml [metrics] m: event `e` matches chunks, not JSON: \
             a `json` pointer needs an event with `sse_event` or `sse_json`"
        );
        assert!(
            one("[events]\ne = { chunk = true }\n\n\
                 [metrics]\nm = { value = [{ event = \"last:e\", json = \"/n\" }] }\n")
            .contains("matches chunks, not JSON")
        );
        assert!(
            errors_of(
                "f.toml",
                "[events]\ne = { sse_event = \"usage\" }\n\n\
                 [metrics]\nm = { value = [{ event = \"last:e\", json = \"/n\" }] }\n"
            )
            .is_empty(),
            "an event with only `sse_event` carries JSON data"
        );
        assert!(
            errors_of(
                "f.toml",
                "[events]\ne = { chunk = true }\n\n\
             [metrics]\nc = { count = \"e\" }\n\
             t = { timer = [\"sent\", \"last:e\"] }\n"
            )
            .is_empty()
        );
    }

    #[test]
    fn a_json_source_on_a_fixed_event_is_an_error() {
        for event in FIXED_EVENTS {
            assert_eq!(
                one(&format!(
                    "[metrics]\nm = {{ value = [{{ event = \"{event}\", json = \"/n\" }}] }}\n"
                )),
                format!(
                    "f.toml [metrics] m: fixed event `{event}` carries no JSON: \
                     a `json` pointer needs a declared event"
                )
            );
        }
    }

    #[test]
    fn an_empty_matcher_is_an_error() {
        assert_eq!(
            one("[events]\ne = {}\n"),
            "f.toml [events] e: no matcher: give `sse_event`, `sse_json` or `chunk = true`"
        );
        assert_eq!(
            one("[events]\ne = { chunk = false }\n"),
            "f.toml [events] e: no matcher: give `sse_event`, `sse_json` or `chunk = true`",
            "`chunk = false` is not a matcher"
        );
        assert_eq!(
            one("[events]\ne = { chunk = 1 }\n"),
            "f.toml [events] e: `chunk` must be true or false"
        );
    }

    #[test]
    fn chunk_cannot_be_with_sse_keys() {
        assert_eq!(
            one("[events]\ne = { chunk = true, sse_event = \"x\" }\n"),
            "f.toml [events] e: `chunk` cannot be with `sse_event` or `sse_json`"
        );
        assert!(
            one("[events]\ne = { chunk = true, sse_json = \"/x\" }\n")
                .contains("`chunk` cannot be with")
        );
    }

    #[test]
    fn non_empty_needs_sse_json() {
        assert_eq!(
            one("[events]\ne = { sse_event = \"x\", non_empty = true }\n"),
            "f.toml [events] e: `non_empty` needs `sse_json`"
        );
    }

    #[test]
    fn an_unknown_statistic_is_an_error() {
        assert_eq!(
            one("[metrics]\nm = { count = \"sent\", report = [\"p50\", \"p75\"] }\n"),
            "f.toml [metrics] m: unknown statistic `p75`: \
             use min, p50, p90, p95, p99, max, mean, sum, rate"
        );
    }

    #[test]
    fn a_bad_name_is_an_error() {
        assert_eq!(
            one("[metrics]\nTimeline = { timer = [\"sent\", \"end\"] }\n"),
            "f.toml [metrics] Timeline: bad name `Timeline`: use lowercase letters, \
             digits and `_`, starting with a letter"
        );
        assert!(one("[events]\n9lives = { chunk = true }\n").contains("bad name `9lives`"));
        assert!(one("[events]\na-b = { chunk = true }\n").contains("bad name `a-b`"));
        assert!(one("[events]\ntOk = { chunk = true }\n").contains("bad name `tOk`"));
    }

    #[test]
    fn a_name_in_two_files_is_an_error() {
        let inputs = vec![
            parse(
                "one.toml",
                "[metrics]\ntotal = { timer = [\"sent\", \"end\"] }\n",
            ),
            parse("two.toml", "[metrics]\ntotal = { count = \"sent\" }\n"),
        ];
        let err = validate(&inputs).expect_err("two files, one name");
        assert_eq!(
            error_text(&err),
            "two.toml [metrics] total: also declared in one.toml"
        );
    }

    #[test]
    fn every_built_in_mode_passes_check() {
        for mode in MODES {
            let text = mode_text(mode).expect("a mode from the list");
            let set = match validate(&[parse(mode, text)]) {
                Ok(set) => set,
                Err(e) => panic!("{mode}: {e}"),
            };
            if mode == "http" {
                assert_eq!(set.metrics().len(), 3, "{mode}");
                assert!(set.events().is_empty(), "{mode}");
            } else {
                assert_eq!(set.metrics().len(), 8, "{mode}");
                assert_eq!(set.events().len(), 2, "{mode}");
            }
        }
    }

    #[test]
    fn metrics_keep_the_order_of_the_file() {
        let text = mode_text("http").expect("the http mode");
        let set = ok("http", text);
        let names: Vec<&str> = set.metrics().iter().map(|m| m.name()).collect();
        assert_eq!(names, ["total", "headers", "first_byte"]);
        let set = ok(
            "f.toml",
            "[events]\nzzz = { chunk = true }\naaa = { chunk = true }\n\n\
             [metrics]\nm = { timer = [\"sent\", \"last:zzz\"] }\n",
        );
        let events: Vec<&String> = set.events().keys().collect();
        assert_eq!(events, ["aaa", "zzz"], "events read as a map, sorted");
        assert_eq!(set.metrics()[0].name(), "m");
    }
}
