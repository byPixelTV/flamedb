use serde::{Deserialize, Deserializer, de::Error as _};
use std::collections::BTreeMap;

pub type Tags = BTreeMap<String, String>;

#[derive(Debug, Default)]
pub struct WriteOptions {
    pub entity: Option<String>,
    pub boards: Tags,
    pub tags: Tags,
    /// Overrides the server timestamp with Unix nanoseconds.
    pub timestamp_ns: Option<i64>,
    pub quorum: bool,
}

#[derive(Debug)]
pub struct WriteItem {
    pub metric: String,
    pub value: f64,
    pub options: WriteOptions,
}

#[derive(Debug, Deserialize)]
pub struct BatchResult {
    pub ok: bool,
    pub accepted: usize,
    pub failed: usize,
    #[serde(default)]
    pub errors: Vec<BatchItemError>,
}

#[derive(Debug, Deserialize)]
pub struct BatchItemError {
    /// Zero-based index in the submitted batch.
    pub index: usize,
    pub error: String,
}

#[derive(Debug, Clone, Copy)]
pub enum Order {
    Asc,
    Desc,
}

#[derive(Debug, Clone, Copy)]
pub enum Aggregate {
    Count,
    Sum,
    Avg,
}

#[derive(Debug, Default)]
pub struct GetOptions<'a> {
    pub where_tags: Tags,
    /// FlameDB date, RFC 3339 timestamp, or relative time such as `now-7d`.
    pub from: Option<&'a str>,
    pub to: Option<&'a str>,
    pub limit: Option<u32>,
    pub offset: Option<u64>,
    pub order: Option<Order>,
    pub aggregate: Option<Aggregate>,
    /// FlameDB bucket interval such as `1h` or `1d`.
    pub group_by: Option<&'a str>,
}

#[derive(Debug)]
pub struct Event {
    /// Unix nanoseconds.
    pub timestamp: i64,
    pub metric: String,
    pub value: f64,
    pub tags: Tags,
}

impl<'de> Deserialize<'de> for Event {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        // Current servers emit both sets of names. A Serde alias alone would
        // reject that response as a duplicate field.
        #[derive(Deserialize)]
        struct Fields {
            timestamp: Option<i64>,
            metric: Option<String>,
            value: Option<f64>,
            tags: Option<Tags>,
            #[serde(rename = "Timestamp")]
            legacy_timestamp: Option<i64>,
            #[serde(rename = "Metric")]
            legacy_metric: Option<String>,
            #[serde(rename = "Value")]
            legacy_value: Option<f64>,
            #[serde(rename = "Tags")]
            legacy_tags: Option<Tags>,
        }

        let fields = Fields::deserialize(deserializer)?;
        Ok(Self {
            timestamp: fields
                .timestamp
                .or(fields.legacy_timestamp)
                .ok_or_else(|| D::Error::missing_field("timestamp"))?,
            metric: fields
                .metric
                .or(fields.legacy_metric)
                .ok_or_else(|| D::Error::missing_field("metric"))?,
            value: fields
                .value
                .or(fields.legacy_value)
                .ok_or_else(|| D::Error::missing_field("value"))?,
            tags: fields.tags.or(fields.legacy_tags).unwrap_or_default(),
        })
    }
}

#[derive(Debug, Deserialize)]
pub struct AggregateResult {
    #[serde(rename = "type")]
    pub kind: String,
    pub value: f64,
    pub count: u64,
}

#[derive(Debug, Deserialize)]
pub struct SeriesPoint {
    /// Unix nanoseconds at the start of the bucket.
    pub ts: i64,
    pub value: f64,
    pub count: u64,
}

#[derive(Debug, Deserialize)]
pub struct GetResult {
    #[serde(default)]
    pub events: Vec<Event>,
    #[serde(default)]
    pub metrics: BTreeMap<String, Vec<Event>>,
    pub aggregate: Option<AggregateResult>,
    #[serde(default)]
    pub aggregates: BTreeMap<String, AggregateResult>,
    #[serde(default)]
    pub series: Vec<SeriesPoint>,
    #[serde(default)]
    pub series_by_metric: BTreeMap<String, Vec<SeriesPoint>>,
}

#[derive(Debug, Default)]
pub struct LeaderboardOptions<'a> {
    pub board: Option<&'a str>,
    pub limit: Option<u32>,
    pub offset: Option<u64>,
    pub from: Option<&'a str>,
    pub to: Option<&'a str>,
    /// Tag identifying the entity when querying a time window.
    pub entity_tag: Option<&'a str>,
}

#[derive(Debug)]
pub struct Group<'a> {
    pub name: &'a str,
    pub members: &'a [&'a str],
}

#[derive(Debug, Deserialize)]
pub struct LeaderboardEntry {
    pub entity_id: String,
    #[serde(rename = "value")]
    pub score: f64,
}

#[derive(Debug, Deserialize)]
pub struct RankedEntry {
    pub entity_id: String,
    #[serde(rename = "value")]
    pub score: f64,
    /// One-based rank in the full leaderboard.
    pub rank: u64,
}

#[derive(Debug, Default)]
pub struct DeleteOptions<'a> {
    pub dry_run: bool,
    pub where_tags: Tags,
    pub entity: Option<&'a str>,
    pub from: Option<&'a str>,
    pub to: Option<&'a str>,
}

#[derive(Debug, Deserialize)]
pub struct DeleteResult {
    pub dry_run: bool,
    pub events: u64,
    pub leaderboard_entries: u64,
}

#[derive(Debug, Deserialize)]
pub struct StatsResult {
    pub metric: String,
    pub tag_stats: Vec<TagStats>,
}

#[derive(Debug, Deserialize)]
pub struct TagStats {
    pub tag_key: String,
    pub cardinality: u64,
}
