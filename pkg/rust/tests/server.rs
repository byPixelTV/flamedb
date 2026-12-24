use flamedb::{
    Aggregate, Client, DeleteOptions, Error, GetOptions, Group, LeaderboardOptions, Tags,
    WriteItem, WriteOptions,
};
use std::time::Duration;

#[tokio::test]
#[ignore = "requires a FlameDB server from the Go compatibility harness"]
async fn real_server() -> flamedb::Result<()> {
    let address = std::env::var("FLAMEDB_RUST_TEST_ADDR").expect("missing test server address");
    assert!(matches!(
        Client::connect(&address, "unknown-key").await,
        Err(Error::Authentication(_))
    ));
    let mut db = Client::connect(&address, "compat-key").await?;
    let metric = "sdk:rust";
    let entity = "pixel \"🚀\"";
    let region = "eu \\ west\n";
    let timestamp = 1_704_067_200_000_000_001;
    let tags = Tags::from([
        ("region".into(), region.into()),
        ("player".into(), entity.into()),
    ]);
    db.write(
        metric,
        3.0,
        &WriteOptions {
            entity: Some(entity.into()),
            boards: Tags::from([("season".into(), entity.into())]),
            tags: tags.clone(),
            timestamp_ns: Some(timestamp),
            quorum: true,
        },
    )
    .await?;

    let batch = db
        .write_batch(&[
            WriteItem {
                metric: metric.into(),
                value: 2.0,
                options: WriteOptions {
                    entity: Some(entity.into()),
                    tags: tags.clone(),
                    timestamp_ns: Some(timestamp + 1),
                    ..Default::default()
                },
            },
            WriteItem {
                metric: "lb".into(),
                value: 1.0,
                options: WriteOptions::default(),
            },
        ])
        .await?;
    assert!(!batch.ok);
    assert_eq!(
        (batch.accepted, batch.failed, batch.errors[0].index),
        (1, 1, 1)
    );

    let data = db
        .get(
            &[metric, "sdk:missing"],
            &GetOptions {
                where_tags: tags.clone(),
                ..Default::default()
            },
        )
        .await?;
    let events = &data.metrics[metric];
    assert_eq!(events.len(), 2);
    assert_eq!(events[0].timestamp, timestamp + 1);
    assert_eq!(events[1].timestamp, timestamp);
    assert_eq!(events[0].tags["region"], region);
    assert!(data.metrics["sdk:missing"].is_empty());

    let series = db
        .get(
            &[metric],
            &GetOptions {
                aggregate: Some(Aggregate::Sum),
                from: Some("2024-01-01"),
                to: Some("2024-01-02"),
                group_by: Some("1h"),
                ..Default::default()
            },
        )
        .await?;
    assert_eq!(series.series[0].value, 5.0);
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let stats = db.stats(metric, &["region"]).await?;
            if stats.tag_stats[0].cardinality == 1 {
                return Ok::<_, Error>(());
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("tag cardinality was not updated")?;
    assert_eq!(db.list_metrics(&tags).await?, [metric]);

    let board = LeaderboardOptions {
        board: Some("season"),
        ..Default::default()
    };
    assert_eq!(db.leaderboard(metric, &board).await?[0].score, 3.0);
    let all_time = LeaderboardOptions::default();
    db.set(metric, "zero", 0.0, None).await?;
    assert_eq!(db.get_rank(metric, entity, &all_time).await?, Some(1));
    assert_eq!(db.get_score(metric, "zero", &all_time).await?, Some(0.0));
    assert_eq!(db.get_score(metric, "missing", &all_time).await?, None);
    assert_eq!(db.get_leaderboard_count(metric, &all_time).await?, 2);
    assert_eq!(
        db.get_around_entity(metric, entity, 1, &all_time).await?[1].rank,
        2
    );
    let groups = [Group {
        name: "team",
        members: &[entity, "zero"],
    }];
    assert_eq!(
        db.group_leaderboard(metric, &groups, &all_time).await?[0].score,
        5.0
    );

    let mut deletion = DeleteOptions {
        dry_run: true,
        where_tags: tags,
        ..Default::default()
    };
    assert_eq!(db.delete(metric, &deletion).await?.events, 2);
    deletion.dry_run = false;
    assert_eq!(db.delete(metric, &deletion).await?.events, 2);
    assert!(
        db.get(&[metric], &GetOptions::default())
            .await?
            .events
            .is_empty()
    );
    println!("RUST_SDK_OK");
    Ok(())
}
