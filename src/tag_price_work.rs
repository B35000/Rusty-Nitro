use crate::AppState;
use crate::blockchain_work::{
    get_all_e5s_sequencing_info,
    filter_events,
    get_ecid_obj,
    fetch_cid_data_from_hash,
};

use std::{ 
    sync::Arc, 
    collections::{HashMap, HashSet},
    error::Error,
};
use sqlx::{types::Json, QueryBuilder, Sqlite};
use serde::{de, Deserialize, Deserializer};
use serde_json::Value;
use futures::future::join_all;
type Shared = Arc<AppState>;



const BUCKET_MS: i64 = 12 * 60 * 1000;
const TAG_INDEX_KEY: &str = "E52e4";

pub async fn update_tag_indexer_price_tracking_info(state: &Shared) 
-> Result<(), Box<dyn Error>>{
    let available_e5s_sequencing_info = get_all_e5s_sequencing_info(state).await?;
    let tasks = available_e5s_sequencing_info.iter().map(|e5_info| async move {
        if let Err(e) = update_tag_indexer_price_for_e5(state, &e5_info.e5).await {
            let e5 = &e5_info.e5;
            eprintln!("{e5}: event loading update failed: {e}");
        }
    });
    join_all(tasks).await;
    Ok(())
}

async fn update_tag_indexer_price_for_e5(state: &Shared, e5: &str) 
-> Result<(), Box<dyn Error>>{
     // Snapshot the sync cursor BEFORE reading events. The JS reads it at the end,
    // so any events loaded while it was busy would be skipped on the next run.
    let sync_cursor: Option<u64> = state
        .sync
        .read()
        .await
        .get(e5)
        .and_then(|s| s.current_block.get(TAG_INDEX_KEY))
        .copied();

    let from_block = state
        .tag_index_block_number
        .read()
        .await
        .get(e5)
        .copied()
        .unwrap_or_default();

    let filter = HashMap::from([
        ("p1".to_string(), "31".to_string()), // tag_indexer_transaction_record
        ("p3".to_string(), "35".to_string()),
    ]);
    let from_filter = HashMap::from([
        ("p".to_string(), "p7".to_string()), // block_number
        ("value".to_string(), from_block.to_string()),
    ]);

    let indexer_events = filter_events(state, e5, "E52", "e4", &filter, &from_filter).await?;

    // unique hashes, in order (the JS `includes` check)
    let mut seen = HashSet::new();
    let mut hashes = Vec::new();
    for event in &indexer_events {
        let Ok(ecid) = get_ecid_obj(&event.p4) else { continue };
        let hash = if ecid.option == "ni" { ecid.nitro_cid } else { ecid.cid };
        if seen.insert(hash.clone()) {
            hashes.push(hash);
        }
    }

    let mut rows = Vec::new();
    for hash in &hashes {
        let Some(raw) = fetch_cid_data_from_hash(state, hash).await? else {
            continue; // JS: hash_data[cid] == null
        };
        for record in parse_tag_index_records(&raw) {
            rows.extend(rows_for_record(&record));
        }
    }

    upsert_tag_price_rows(state, &rows).await?;

    // advance only after the write succeeded
    if let Some(block) = sync_cursor {
        state
            .tag_index_block_number
            .write()
            .await
            .insert(e5.to_string(), block as i64);
    }

    Ok(())
}




fn lenient_i64<'de, D: Deserializer<'de>>(d: D) -> Result<i64, D::Error> {
    match Value::deserialize(d)? {
        Value::Number(n) => n
            .as_i64()
            .or_else(|| n.as_f64().map(|f| f as i64))
            .ok_or_else(|| de::Error::custom("bad number")),
        Value::String(s) => s.trim().parse().map_err(de::Error::custom),
        other => Err(de::Error::custom(format!("expected number, got {other}"))),
    }
}

fn lenient_string<'de, D: Deserializer<'de>>(d: D) -> Result<String, D::Error> {
    match Value::deserialize(d)? {
        Value::String(s) => Ok(s),
        Value::Number(n) => Ok(n.to_string()),
        other => Err(de::Error::custom(format!("expected string, got {other}"))),
    }
}

#[derive(Debug, Deserialize)]
struct TagIndexContainer {
    // values stay as raw JSON because the "color" key has a different shape
    #[serde(default)]
    tags: HashMap<String, Value>,
}

#[derive(Debug, Deserialize)]
struct TagIndexRecord {
    #[serde(default)]
    tags: Vec<String>,
    #[serde(rename = "type")]
    item_type: String,
    lan: String,
    state: String,
    #[serde(deserialize_with = "lenient_i64")]
    time: i64,
    #[serde(deserialize_with = "lenient_string")]
    e5_id: String,
    e5: String,
    #[serde(default)]
    amounts: Value, // passed through untouched, so no need to type it
    #[serde(deserialize_with = "lenient_string")]
    sender: String,
    #[serde(deserialize_with = "lenient_string")]
    identifier: String,
}

fn parse_tag_index_records(raw: &str) -> Vec<TagIndexRecord> {
    let Ok(container) = serde_json::from_str::<TagIndexContainer>(raw) else {
        return vec![]; // JS: JSON.parse failure
    };

    let mut out = Vec::new();
    for (key, value) in container.tags {
        if key == "color" {
            continue;
        }
        let Value::Array(items) = value else { continue };
        for item in items {
            match serde_json::from_value::<TagIndexRecord>(item) {
                Ok(record) => out.push(record),
                Err(e) => eprintln!("skipping malformed tag index record: {e}"),
            }
        }
    }
    out
}

#[derive(Debug, Clone)]
pub struct TagPriceRow {
    pub bucket: i64,
    pub item_type: String,
    pub lan: String,
    pub tag: String,
    pub state: String,
    pub e5: String, // the item's e5, not the e5 being synced
    pub identifier: String,
    pub sender: String,
    pub amounts: Value,
    pub e5_id: String,
    pub other_tags: Vec<String>,
}

fn rows_for_record(r: &TagIndexRecord) -> Vec<TagPriceRow> {
    // div_euclid floors, matching Math.floor
    let bucket = r.time.div_euclid(BUCKET_MS) * BUCKET_MS;

    r.tags
        .iter()
        .map(|tag| TagPriceRow {
            bucket,
            item_type: r.item_type.clone(),
            lan: r.lan.clone(),
            tag: tag.clone(),
            state: r.state.clone(),
            e5: r.e5.clone(),
            identifier: r.identifier.clone(),
            sender: r.sender.clone(),
            amounts: r.amounts.clone(),
            e5_id: r.e5_id.clone(),
            other_tags: r.tags.iter().filter(|t| *t != tag).cloned().collect(),
        })
        .collect()
}


pub async fn upsert_tag_price_rows(
    state: &Shared,
    rows: &[TagPriceRow],
) -> Result<u64, sqlx::Error> {
    if rows.is_empty() {
        return Ok(0);
    }

    let mut tx = state.db.begin().await?;
    let mut changed = 0u64;

    // 11 binds per row, so 2,000 rows = 22,000 binds (limit is 32,766)
    for chunk in rows.chunks(2_000) {
        let mut qb: QueryBuilder<Sqlite> = QueryBuilder::new(
            "INSERT INTO tag_price_index (
                bucket, item_type, lan, tag, state, e5, identifier,
                sender, amounts, e5_id, other_tags
            ) ",
        );

        qb.push_values(chunk, |mut b, r| {
            b.push_bind(r.bucket)
                .push_bind(&r.item_type)
                .push_bind(&r.lan)
                .push_bind(&r.tag)
                .push_bind(&r.state)
                .push_bind(&r.e5)
                .push_bind(&r.identifier)
                .push_bind(&r.sender)
                .push_bind(Json(&r.amounts))
                .push_bind(&r.e5_id)
                .push_bind(Json(&r.other_tags));
        });

        qb.push(
            " ON CONFLICT(bucket, item_type, lan, tag, state, e5, identifier) DO UPDATE SET
                sender = excluded.sender,
                amounts = excluded.amounts,
                e5_id = excluded.e5_id,
                other_tags = excluded.other_tags",
        );

        changed += qb.build().execute(&mut *tx).await?.rows_affected();
    }

    tx.commit().await?;
    Ok(changed)
}









