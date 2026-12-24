use crate::models::*;
use crate::{Client, Error, Result};
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::{Map, Value};
use std::collections::BTreeSet;
use std::fmt::Write as _;

impl Client {
    /// Writes one event and optionally increments leaderboard scores.
    pub async fn write(&mut self, metric: &str, value: f64, options: &WriteOptions) -> Result<()> {
        self.execute(&write_line(metric, value, options)?).await?;
        Ok(())
    }

    /// Writes a native batch. The returned counters and item errors describe
    /// partial success. An I/O failure leaves the outcome unknown.
    pub async fn write_batch(&mut self, items: &[WriteItem]) -> Result<BatchResult> {
        let mut frame = String::from("WRITE_BATCH\n");
        for item in items {
            frame.push_str(&write_line(&item.metric, item.value, &item.options)?);
            frame.push('\n');
        }
        frame.push_str("END\n");
        let result: BatchResult = decode(self.request(frame).await?)?;
        let indexes: BTreeSet<_> = result.errors.iter().map(|error| error.index).collect();
        if result.accepted.checked_add(result.failed) != Some(items.len())
            || result.ok != (result.failed == 0)
            || result.errors.len() != result.failed
            || indexes.len() != result.failed
            || indexes.last().is_some_and(|&index| index >= items.len())
        {
            return Err(Error::InvalidResponse("inconsistent batch result"));
        }
        Ok(result)
    }

    /// Sets an absolute score on the default board or the specified named board.
    pub async fn set(
        &mut self,
        metric: &str,
        entity: &str,
        value: f64,
        board: Option<&str>,
    ) -> Result<()> {
        let mut command = mutation("SET", metric, value)?;
        append_entity(&mut command, board, entity)?;
        self.execute(&command).await?;
        Ok(())
    }

    /// Reads one or more metrics, with optional aggregation and bucketing.
    pub async fn get(&mut self, metrics: &[&str], options: &GetOptions<'_>) -> Result<GetResult> {
        if metrics.is_empty() {
            return Err(Error::InvalidInput("at least one metric is required"));
        }
        for metric in metrics {
            identifier(metric)?;
        }
        let mut command = format!("GET {}", metrics.join(","));
        append_where(&mut command, &options.where_tags)?;
        append_window(&mut command, options.from, options.to);
        append_page(&mut command, options.limit, options.offset)?;
        match options.order {
            Some(Order::Asc) => command.push_str(" ORDER ASC"),
            Some(Order::Desc) => command.push_str(" ORDER DESC"),
            None => {}
        }
        match options.aggregate {
            Some(Aggregate::Count) => command.push_str(" COUNT"),
            Some(Aggregate::Sum) => command.push_str(" SUM"),
            Some(Aggregate::Avg) => command.push_str(" AVG"),
            None => {}
        }
        if let Some(interval) = options.group_by {
            write!(command, " GROUP BY {}", quote(interval)).unwrap();
        }
        decode(self.execute(&command).await?)
    }

    pub async fn leaderboard(
        &mut self,
        metric: &str,
        options: &LeaderboardOptions<'_>,
    ) -> Result<Vec<LeaderboardEntry>> {
        self.leaderboard_query(command_for_metric("LEADERBOARD", metric)?, options)
            .await
    }

    /// Sums the scores of the supplied members for each group.
    pub async fn group_leaderboard(
        &mut self,
        metric: &str,
        groups: &[Group<'_>],
        options: &LeaderboardOptions<'_>,
    ) -> Result<Vec<LeaderboardEntry>> {
        if groups.is_empty() {
            return Err(Error::InvalidInput("at least one group is required"));
        }
        let mut command = command_for_metric("GROUP_LEADERBOARD", metric)?;
        for group in groups {
            if group.name.trim().is_empty()
                || group.name.contains(':')
                || group.members.is_empty()
                || group.members.iter().any(|member| {
                    member.is_empty() || member.trim() != *member || member.contains(',')
                })
            {
                return Err(Error::InvalidInput("invalid leaderboard group"));
            }
            let spec = format!("{}:{}", group.name, group.members.join(","));
            write!(command, " GROUP {}", quote(&spec)).unwrap();
        }
        self.leaderboard_query(command, options).await
    }

    async fn leaderboard_query(
        &mut self,
        mut command: String,
        options: &LeaderboardOptions<'_>,
    ) -> Result<Vec<LeaderboardEntry>> {
        #[derive(Deserialize)]
        struct Reply {
            #[serde(default)]
            leaderboard: Vec<LeaderboardEntry>,
        }
        append_leaderboard_options(&mut command, options)?;
        Ok(decode::<Reply>(self.execute(&command).await?)?.leaderboard)
    }

    /// Returns the one-based global rank, or `None` if the entity is absent.
    pub async fn get_rank(
        &mut self,
        metric: &str,
        entity: &str,
        options: &LeaderboardOptions<'_>,
    ) -> Result<Option<u64>> {
        let command = ranking_command("RANK", metric, entity)?;
        Ok(self.ranking(command, options).await?.rank)
    }

    /// Returns the entity's score, including zero, or `None` if it is absent.
    pub async fn get_score(
        &mut self,
        metric: &str,
        entity: &str,
        options: &LeaderboardOptions<'_>,
    ) -> Result<Option<f64>> {
        let command = ranking_command("SCORE", metric, entity)?;
        Ok(self.ranking(command, options).await?.score)
    }

    /// Returns the entity and its neighbors with their global ranks.
    pub async fn get_around_entity(
        &mut self,
        metric: &str,
        entity: &str,
        radius: u32,
        options: &LeaderboardOptions<'_>,
    ) -> Result<Vec<RankedEntry>> {
        if radius > 100_000 {
            return Err(Error::InvalidInput("ranking radius exceeds 100,000"));
        }
        let mut command = ranking_command("AROUND", metric, entity)?;
        write!(command, " {radius}").unwrap();
        self.ranking(command, options)
            .await?
            .around
            .ok_or(Error::InvalidResponse("missing ranking neighbors"))
    }

    /// Counts all entities in the selected leaderboard.
    pub async fn get_leaderboard_count(
        &mut self,
        metric: &str,
        options: &LeaderboardOptions<'_>,
    ) -> Result<u64> {
        let command = command_for_metric("LEADERBOARD_COUNT", metric)?;
        Ok(self.ranking(command, options).await?.count)
    }

    async fn ranking(
        &mut self,
        mut command: String,
        options: &LeaderboardOptions<'_>,
    ) -> Result<Ranking> {
        append_leaderboard_options(&mut command, options)?;
        let fields: Map<String, Value> = field(self.execute(&command).await?, "ranking")?;
        if !fields.contains_key("rank") || !fields.contains_key("score") {
            return Err(Error::InvalidResponse("missing ranking fields"));
        }
        let ranking: Ranking = decode(fields)?;
        let valid_rank = |rank| rank > 0 && rank <= ranking.count;
        if ranking.rank.is_some() != ranking.score.is_some()
            || ranking.rank.is_some_and(|rank| !valid_rank(rank))
            || ranking
                .around
                .iter()
                .flatten()
                .any(|entry| !valid_rank(entry.rank) || entry.entity_id.is_empty())
        {
            return Err(Error::InvalidResponse("inconsistent ranking result"));
        }
        Ok(ranking)
    }

    /// Deletes or previews events and/or default leaderboard entries.
    pub async fn delete(
        &mut self,
        metric: &str,
        options: &DeleteOptions<'_>,
    ) -> Result<DeleteResult> {
        let verb = if options.dry_run {
            "PREVIEW_DELETE"
        } else {
            "DELETE"
        };
        let mut command = command_for_metric(verb, metric)?;
        append_where(&mut command, &options.where_tags)?;
        append_window(&mut command, options.from, options.to);
        if let Some(entity) = options.entity {
            append_entity(&mut command, None, entity)?;
        }
        let result: DeleteResult = field(self.execute(&command).await?, "delete")?;
        if result.dry_run != options.dry_run {
            return Err(Error::InvalidResponse("inconsistent delete result"));
        }
        Ok(result)
    }

    /// Lists cluster-wide metrics, optionally filtered by tags.
    pub async fn list_metrics(&mut self, where_tags: &Tags) -> Result<Vec<String>> {
        let mut command = String::from("METRICS");
        append_where(&mut command, where_tags)?;
        field(self.execute(&command).await?, "metric_keys")
    }

    /// Returns cardinalities for the specified tag keys.
    pub async fn stats(&mut self, metric: &str, tags: &[&str]) -> Result<StatsResult> {
        let mut command = command_for_metric("STATS", metric)?;
        if tags.is_empty() {
            return Err(Error::InvalidInput("at least one tag key is required"));
        }
        command.push_str(" TAGS");
        for tag in tags {
            identifier(tag)?;
            if tag.eq_ignore_ascii_case("__LOCAL") {
                return Err(Error::InvalidInput("reserved stats tag key"));
            }
            write!(command, " {tag}").unwrap();
        }
        field(self.execute(&command).await?, "stats")
    }
}

#[derive(Deserialize)]
struct Ranking {
    rank: Option<u64>,
    score: Option<f64>,
    count: u64,
    around: Option<Vec<RankedEntry>>,
}

fn decode<T: DeserializeOwned>(fields: Map<String, Value>) -> Result<T> {
    Ok(serde_json::from_value(Value::Object(fields))?)
}

fn field<T: DeserializeOwned>(mut fields: Map<String, Value>, name: &'static str) -> Result<T> {
    let value = fields.remove(name).ok_or(Error::InvalidResponse(name))?;
    Ok(serde_json::from_value(value)?)
}

fn quote(value: &str) -> String {
    serde_json::to_string(value).expect("serializing a string is infallible")
}

fn identifier(value: &str) -> Result<()> {
    if value.is_empty()
        || value.contains([',', '=', '"'])
        || value.chars().any(|c| c.is_whitespace() || c.is_control())
    {
        return Err(Error::InvalidInput("invalid metric, board, or tag name"));
    }
    Ok(())
}

fn board_name(board: &str) -> Result<()> {
    identifier(board)?;
    if board.contains(':') {
        return Err(Error::InvalidInput("invalid board name"));
    }
    Ok(())
}

fn command_for_metric(verb: &str, metric: &str) -> Result<String> {
    identifier(metric)?;
    Ok(format!("{verb} {metric}"))
}

fn ranking_command(verb: &str, metric: &str, entity: &str) -> Result<String> {
    let mut command = command_for_metric(verb, metric)?;
    write!(command, " {}", quoted_entity(entity)?).unwrap();
    Ok(command)
}

fn mutation(verb: &str, metric: &str, value: f64) -> Result<String> {
    let mut command = command_for_metric(verb, metric)?;
    if !value.is_finite() {
        return Err(Error::InvalidInput("value must be finite"));
    }
    write!(command, " {value:e}").unwrap();
    Ok(command)
}

fn quoted_entity(entity: &str) -> Result<String> {
    if entity.is_empty() {
        return Err(Error::InvalidInput("entity must be nonempty"));
    }
    Ok(quote(entity))
}

fn append_entity(command: &mut String, board: Option<&str>, entity: &str) -> Result<()> {
    let entity = quoted_entity(entity)?;
    if let Some(board) = board {
        board_name(board)?;
        write!(command, " lb.{board}={entity}").unwrap();
    } else {
        write!(command, " lb={entity}").unwrap();
    }
    Ok(())
}

fn write_line(metric: &str, value: f64, options: &WriteOptions) -> Result<String> {
    let mut command = mutation("WRITE", metric, value)?;
    if let Some(entity) = &options.entity {
        append_entity(&mut command, None, entity)?;
    }
    for (board, entity) in &options.boards {
        append_entity(&mut command, Some(board), entity)?;
    }
    for (key, value) in &options.tags {
        identifier(key)?;
        if matches!(key.as_str(), "lb" | "ts")
            || key.starts_with("lb.")
            || ["QUORUM", "__LOCAL", "__REPLICA"]
                .iter()
                .any(|flag| key.eq_ignore_ascii_case(flag))
        {
            return Err(Error::InvalidInput("reserved write tag key"));
        }
        write!(command, " {key}={}", quote(value)).unwrap();
    }
    if let Some(timestamp) = options.timestamp_ns {
        if timestamp <= 0 {
            return Err(Error::InvalidInput("timestamp must be positive"));
        }
        write!(command, " ts={timestamp}").unwrap();
    }
    if options.quorum {
        command.push_str(" QUORUM");
    }
    Ok(command)
}

fn append_where(command: &mut String, tags: &Tags) -> Result<()> {
    for (index, (key, value)) in tags.iter().enumerate() {
        identifier(key)?;
        let prefix = if index == 0 { "WHERE" } else { "AND" };
        write!(command, " {prefix} {key}={}", quote(value)).unwrap();
    }
    Ok(())
}

fn append_window(command: &mut String, from: Option<&str>, to: Option<&str>) {
    if let Some(from) = from {
        write!(command, " FROM {}", quote(from)).unwrap();
    }
    if let Some(to) = to {
        write!(command, " TO {}", quote(to)).unwrap();
    }
}

fn append_page(command: &mut String, limit: Option<u32>, offset: Option<u64>) -> Result<()> {
    if let Some(limit) = limit {
        if limit > 1_000_000 {
            return Err(Error::InvalidInput("limit exceeds 1,000,000"));
        }
        write!(command, " LIMIT {limit}").unwrap();
    }
    if let Some(offset) = offset {
        if offset > i64::MAX as u64 {
            return Err(Error::InvalidInput(
                "offset exceeds the server's integer range",
            ));
        }
        write!(command, " OFFSET {offset}").unwrap();
    }
    Ok(())
}

fn append_leaderboard_options(
    command: &mut String,
    options: &LeaderboardOptions<'_>,
) -> Result<()> {
    let windowed = options.from.is_some() || options.to.is_some();
    if windowed && (options.board.is_some() || options.entity_tag.is_none()) {
        return Err(Error::InvalidInput(
            "time windows require an entity tag and the default board",
        ));
    }
    if let Some(board) = options.board {
        board_name(board)?;
        write!(command, " BOARD {board}").unwrap();
    }
    if let Some(tag) = options.entity_tag {
        identifier(tag)?;
        write!(command, " ENTITY {tag}").unwrap();
    }
    append_window(command, options.from, options.to);
    append_page(command, options.limit, options.offset)
}
