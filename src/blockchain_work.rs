use crate::AppState;
use crate::E5SyncState;

use alloy::{
    primitives::{U256, address, Address},
    providers::ProviderBuilder,
    eips::BlockNumberOrTag, 
    primitives::B256, 
    providers::Provider
};
use std::{ 
    sync::Arc, 
    collections::{BTreeMap, HashMap},
    time::Duration,
    error::Error,
    str::FromStr
};
// use sqlx::sqlite::{
//     SqliteConnectOptions, 
//     SqliteJournalMode, 
//     SqlitePoolOptions
// };
use sqlx::{
    QueryBuilder, 
    Sqlite,
    types::Json
};
use tokio::time::{
    sleep,
};
use serde::Deserialize;
use serde_json::Value;
use reqwest::Client;
use base64::{
    engine::general_purpose::STANDARD, 
    Engine as _
};
use chrono::{
    Utc, 
    Timelike
};
use futures::future::join_all;




type Shared = Arc<AppState>;
const RPC_DELAY: Duration = Duration::from_millis(2000);

pub async fn load_all_e5_events(state: &Shared) -> Result<(), Box<dyn Error>> {
    let available_e5s_sequencing_info = get_all_e5s_sequencing_info(state).await?;
    let tasks = available_e5s_sequencing_info.iter().map(|e5_info| async move {
        if let Err(e) = load_e5_events(state, &e5_info).await {
            let e5 = &e5_info.e5;
            eprintln!("{e5}: event loading update failed: {e}");
        }
    });
    join_all(tasks).await;
    Ok(())
}

pub async fn load_e5_events(
    state: &Shared, 
    e5_info: &E5SequencingInfo
) -> Result<(), Box<dyn Error>> {
    let e5_rpcs = get_e5_rpcs(state, &e5_info.e5).await?;
    let e5_addresses = get_e5_addresses(&state, &e5_info.e5).await?;
    let rpc_to_use = E5s::get_working_e5_rpc_to_use(&e5_rpcs, &e5_addresses[0]).await?;
    sleep(RPC_DELAY).await;
    begin_check_for_reorgs(state, &e5_info.e5, rpc_to_use).await?;
    let block_height: u64;
    let mut new_objects: Vec<Vec<U256>>;
    let mut all_new_hashes: Vec<EcidObject> = Vec::new();

    if e5_info.e5 == "E25" {
        (block_height, new_objects) = Old_E5s::load_newer_event_data(&state, &e5_info, &rpc_to_use, &e5_addresses[0]).await?;
    }else{
        (block_height, new_objects) = E5s::load_newer_event_data(&state, &e5_info, &rpc_to_use, &e5_addresses[0]).await?;
    }
    sleep(RPC_DELAY).await;
    
    let (mut cid_to_target_pointer, mut target_to_internal_id_pointer) = E52s::load_newer_event_data(&state, &e5_info, &rpc_to_use, &e5_addresses[1], &block_height, &mut all_new_hashes).await?;
    sleep(RPC_DELAY).await;
    
    F5s::load_newer_event_data(&state, &e5_info, &rpc_to_use, &e5_addresses[2], &block_height, &mut new_objects[2/* new_subscriptions */]).await?;
    sleep(RPC_DELAY).await;
    
    G5s::load_newer_event_data(&state, &e5_info, &rpc_to_use, &e5_addresses[3], &block_height, &mut new_objects[2/* new_contracts */]).await?;
    sleep(RPC_DELAY).await;

    G52s::load_newer_event_data(&state, &e5_info, &rpc_to_use, &e5_addresses[4], &block_height).await?;
    sleep(RPC_DELAY).await;

    H5s::load_newer_event_data(&state, &e5_info, &rpc_to_use, &e5_addresses[5], &block_height ,&mut new_objects[1/* new_exchanges */], &e5_addresses[6]).await?;
    sleep(RPC_DELAY).await;

    if e5_info.e5 == "E25" {
        Old_H52s::load_newer_event_data(&state, &e5_info, &rpc_to_use, &e5_addresses[6], &block_height, &mut all_new_hashes).await?;
        sleep(RPC_DELAY).await;
    }else{
        H52s::load_newer_event_data(&state, &e5_info, &rpc_to_use, &e5_addresses[6], &block_height, &mut all_new_hashes).await?;
        sleep(RPC_DELAY).await;
    }
    
    fetch_and_store_ecid_hash_data(state, &all_new_hashes, &mut cid_to_target_pointer, &mut target_to_internal_id_pointer, &e5_info.e5).await?;

    Ok(())
}

async fn set_e5_addresses(
    state: &Shared,
    name: &str,
    addresses: &[String],
) -> Result<(), sqlx::Error> {
    let mut tx = state.db.begin().await?;

    sqlx::query("DELETE FROM e5_addresses WHERE name = ?")
        .bind(name)
        .execute(&mut *tx)
        .await?;

    for (position, address) in addresses.iter().enumerate() {
        sqlx::query("INSERT INTO e5_addresses (name, position, address) VALUES (?, ?, ?)")
            .bind(name)
            .bind(position as i64)
            .bind(address)
            .execute(&mut *tx)
            .await?;
    }

    tx.commit().await // dropping tx without commit rolls back
}




#[derive(sqlx::FromRow, Clone)]
pub struct AddressRow {
    e5: String,
    position: i64,
    address: String,
}

async fn get_e5_addresses(
    state: &Shared, 
    e5: &str
) -> Result<Vec<AddressRow>, sqlx::Error> {
    let mut tx = state.db.begin().await?;

    let rows: Vec<AddressRow> = sqlx::query_as("SELECT * FROM e5_addresses WHERE e5 = ? ORDER BY position")
        .bind(e5)
        .fetch_all(&mut *tx)
        .await?;

    Ok(rows)
}

#[derive(sqlx::FromRow, Clone)]
pub struct E5RPC {
    pub e5: String,
    pub position: i64,
    pub link: String,
}

async fn get_e5_rpcs(
    state: &Shared, 
    e5: &str
) -> Result<Vec<E5RPC>, sqlx::Error> {
    let mut tx = state.db.begin().await?;

    let rows: Vec<E5RPC> = sqlx::query_as("SELECT * FROM e5_web3s WHERE e5 = ? ORDER BY position")
        .bind(e5)
        .fetch_all(&mut *tx)
        .await?;

    Ok(rows)
}





#[derive(sqlx::FromRow, Clone)]
pub struct E5SequencingInfo {
    pub e5: String,
    pub first_block: u64,
    pub current_block: u64,
    pub iteration: u64
}

async fn get_e5_sequencing_info(
    state: &Shared, 
    e5: &str
) -> Result<Vec<E5SequencingInfo>, sqlx::Error> {
    let mut tx = state.db.begin().await?;

    let rows: Vec<E5SequencingInfo> = sqlx::query_as("SELECT * FROM e5_sequencing_info WHERE e5 = ?")
        .bind(e5)
        .fetch_all(&mut *tx)
        .await?;

    Ok(rows)
}

pub async fn get_all_e5s_sequencing_info(
    state: &Shared, 
) -> Result<Vec<E5SequencingInfo>, sqlx::Error> {
    let mut tx = state.db.begin().await?;

    let rows: Vec<E5SequencingInfo> = sqlx::query_as("SELECT * FROM e5_sequencing_info")
        .fetch_all(&mut *tx)
        .await?;

    Ok(rows)
}






#[derive(Debug, Clone, sqlx::FromRow)]
pub struct EventLog {
    pub p1: String,
    pub p2: String,
    pub p3: String,
    pub p4: String,
    pub p5: String,
    pub p6: String,
    pub p7: String,
    pub p8: String,
    pub p9: String,
    pub p10: String,
    pub p11: String,
    pub block_number: i64,
    pub block_timestamp: i64,
    pub event_name: String,
    pub contract_name: String,
    #[sqlx(json)]
    pub addresses: Vec<String>,
    pub e5: String,
    pub tx_hash: String,
    pub log_index: i64
}

impl EventLog {
    /// Equivalent of eventt['returnValues'][key]
    pub fn param(&self, key: &str) -> Option<&str> {
        let v = match key {
            "p1" => &self.p1,
            "p2" => &self.p2,
            "p3" => &self.p3,
            "p4" => &self.p4,
            "p5" => &self.p5,
            "p6" => &self.p6,
            "p7" => &self.p7,
            "p8" => &self.p8,
            "p9" => &self.p9,
            "p10" => &self.p10,
            "p11" => &self.p11,
            _ => return None,
        };
        Some(v.as_str())
    }
}

enum Condition<'a> {
    /// plain value: exact match
    Equals(&'a str),
    /// "$$:a|b|c": the value equals, or starts with, any item
    OneOf(Vec<&'a str>),
}

pub async fn insert_logs_into_db(
    state: &Shared, 
    rows: &[EventLog],
) -> Result<u64, sqlx::Error> {
    if rows.is_empty() {
        return Ok(0);
    }
    let mut tx = state.db.begin().await?;
    let mut inserted = 0u64;

    for chunk in rows.chunks(900) {
        let mut qb: QueryBuilder<Sqlite> = QueryBuilder::new(
            "INSERT INTO event_logs (
                p1, p2, p3, p4, p5, p6, p7, p8, p9, p10, p11,
                block_number, block_timestamp, event_name, contract_name,
                addresses, e5, tx_hash, log_index
            ) ",
        );

        qb.push_values(chunk, |mut b, r| {
            b.push_bind(&r.p1)
                .push_bind(&r.p2)
                .push_bind(&r.p3)
                .push_bind(&r.p4)
                .push_bind(&r.p5)
                .push_bind(&r.p6)
                .push_bind(&r.p7)
                .push_bind(&r.p8)
                .push_bind(&r.p9)
                .push_bind(&r.p10)
                .push_bind(&r.p11)
                .push_bind(r.block_number)
                .push_bind(r.block_timestamp)
                .push_bind(&r.event_name)
                .push_bind(&r.contract_name)
                .push_bind(Json(&r.addresses))
                .push_bind(&r.e5)
                .push_bind(&r.tx_hash)
                .push_bind(&r.log_index);
        });

        qb.push(" ON CONFLICT (tx_hash) DO NOTHING");
        inserted += qb.build().execute(&mut *tx).await?.rows_affected();
    }

    tx.commit().await?;
    Ok(inserted)
}

pub async fn fetch_event_data_for_specific_e5(
    state: &Shared, 
    requested_e5: &str,
    requested_contract: &str,
    requested_event_id: &str,
) -> Result<Vec<EventLog>, sqlx::Error> {
    sqlx::query_as(
        "SELECT * FROM event_logs
         WHERE e5 = ? AND contract_name = ? AND event_name = ?
         ORDER BY block_number, rowid",
    )
    .bind(requested_e5)
    .bind(requested_contract)
    .bind(requested_event_id)
    .fetch_all(&state.db)
    .await
}

pub async fn filter_events(
    state: &Shared,
    requested_e5: &str,
    requested_contract: &str,
    requested_event_id: &str,
    filter: &HashMap<String, String>,
    from_filter: &HashMap<String, String>
) -> Result<Vec<EventLog>, Box<dyn Error>> {
    let mut events = fetch_event_data_for_specific_e5(
        state,
        requested_e5,
        requested_contract,
        requested_event_id,
    )
    .await?;

    // parse the filter once, not once per event
    let conditions: Vec<(&str, Condition)> = filter
        .iter()
        .map(|(key, value)| {
            let cond = match value.strip_prefix("$$:") {
                Some(list) => Condition::OneOf(list.split('|').collect()),
                None => Condition::Equals(value.as_str()),
            };
            (key.as_str(), cond)
        })
        .collect();

    // parseInt(x) < NaN is always false in JS, so an unparseable threshold
    // means "don't filter", which is what None does here
    let from: Option<(&str, U256)> = match (from_filter.get("p"), from_filter.get("value")) {
        (Some(p), Some(v)) => v.parse::<U256>().ok().map(|min| (p.as_str(), min)),
        _ => None,
    };

    events.retain(|ev| {
        for (key, cond) in &conditions {
            let Some(actual) = ev.param(key) else {
                return false; // unknown param name: can't match
            };
            let ok = match cond {
                Condition::Equals(expected) => actual == *expected,
                // starts_with also covers the exact match, which JS checked separately
                Condition::OneOf(items) => items.iter().any(|item| actual.starts_with(*item)),
            };
            if !ok {
                return false;
            }
        }

        if let Some((p, min)) = &from {
            // unparseable event value -> NaN in JS -> not rejected
            if let Some(Ok(value)) = ev.param(p).map(|s| s.parse::<U256>()) {
                if value < *min {
                    return false;
                }
            }
        }
        true
    });

    Ok(events)
}







#[derive(Debug, Clone, sqlx::FromRow)]
pub struct E5Object {
    #[sqlx(json)]
    pub data: Vec<Vec<String>>,
    pub object_id: i64,
    pub object_e5_id: String,
    pub e5: String,
    pub is_e_token: bool,
    pub spend_balance: String,
    pub object_type: i64,
}

pub async fn insert_e5_objects(
    state: &Shared,
    objects: &[E5Object],
) -> Result<u64, sqlx::Error> {
    if objects.is_empty() {
        return Ok(0);
    }

    let mut tx = state.db.begin().await?;
    let mut changed = 0u64;

    for chunk in objects.chunks(900) {
        let mut qb: QueryBuilder<Sqlite> =
            QueryBuilder::new("INSERT INTO e5_objects (object_id, object_e5_id, data, e5, is_e_token, spend_balance, object_type) ");

        qb.push_values(chunk, |mut b, o| {
            b.push_bind(o.object_id)
            .push_bind(&o.object_e5_id)
            .push_bind(Json(&o.data))
            .push_bind(&o.e5)
            .push_bind(o.is_e_token)
            .push_bind(&o.spend_balance)
            .push_bind(o.object_type);
        });

        qb.push(
            " ON CONFLICT(object_id, e5) DO UPDATE SET data = excluded.data \
             WHERE e5_objects.data IS NOT excluded.data",
        );

        changed += qb.build().execute(&mut *tx).await?.rows_affected();
    }

    tx.commit().await?;
    Ok(changed)
}




#[derive(Debug, Clone, sqlx::FromRow)]
pub struct Account {
    pub address: String,
    pub account_id: i64,
    pub e5: String,
    pub withdraw_balance: String,
    pub last_transaction_block: i64,
    pub last_transaction_time: i64,
    pub entered_contracts_count: i64,
    pub transaction_count_data: i64
}

pub async fn insert_e5_accounts(
    state: &Shared,
    objects: &[Account],
) -> Result<u64, sqlx::Error> {
    if objects.is_empty() {
        return Ok(0);
    }

    let mut tx = state.db.begin().await?;
    let mut changed = 0u64;

    for chunk in objects.chunks(900) {
        let mut qb: QueryBuilder<Sqlite> =
            QueryBuilder::new("INSERT INTO accounts (address, account_id, e5, withdraw_balance, last_transaction_block, last_transaction_time, entered_contracts_count, transaction_count_data) ");

        qb.push_values(chunk, |mut b, o| {
            b.push_bind(&o.address)
            .push_bind(o.account_id)
            .push_bind(&o.e5)
            .push_bind(&o.withdraw_balance)
            .push_bind(o.last_transaction_block)
            .push_bind(o.last_transaction_time)
            .push_bind(o.entered_contracts_count)
            .push_bind(o.transaction_count_data);
        });

        qb.push(
            " ON CONFLICT(e5, account_id) DO UPDATE SET entry_value = excluded.entry_value",
        );

        changed += qb.build().execute(&mut *tx).await?.rows_affected();
    }

    tx.commit().await?;
    Ok(changed)
}




#[derive(Debug, Clone, sqlx::FromRow)]
pub struct BootEntry {
    pub e5: String,
    pub entry_id: String,
    pub entry_value: String
}

pub async fn insert_boot_entry(
    state: &Shared,
    objects: &[BootEntry],
) -> Result<u64, sqlx::Error> {
    if objects.is_empty() {
        return Ok(0);
    }

    let mut tx = state.db.begin().await?;
    let mut changed = 0u64;

    for chunk in objects.chunks(900) {
        let mut qb: QueryBuilder<Sqlite> =
            QueryBuilder::new("INSERT INTO boot_data (e5, entry_id, entry_value) ");

        qb.push_values(chunk, |mut b, o| {
            b.push_bind(&o.e5)
            .push_bind(&o.entry_id)
            .push_bind(&o.entry_value);
        });

        qb.push(
            " ON CONFLICT(e5, entry_id) DO UPDATE SET entry_value = excluded.entry_value",
        );

        changed += qb.build().execute(&mut *tx).await?.rows_affected();
    }

    tx.commit().await?;
    Ok(changed)
}





#[derive(Debug, Clone, sqlx::FromRow)]
pub struct IndexerLinks {
    pub e5: String,
    pub indexer_id: String,
    pub indexer_owner: String,
    pub indexer_link: String
}

pub async fn upsert_indexer_links(
    state: &Shared,
    links: &[IndexerLinks],
) -> Result<u64, sqlx::Error> {
    if links.is_empty() {
        return Ok(0);
    }

    let mut tx = state.db.begin().await?;
    let mut changed = 0u64;

    // 4 binds per row, so 5,000 rows = 20,000 binds (limit is 32,766)
    for chunk in links.chunks(5_000) {
        let mut qb: QueryBuilder<Sqlite> = QueryBuilder::new(
            "INSERT INTO indexer_links (e5, indexer_id, indexer_owner, indexer_link) ",
        );

        qb.push_values(chunk, |mut b, l| {
            b.push_bind(&l.e5)
                .push_bind(&l.indexer_id)
                .push_bind(&l.indexer_owner)
                .push_bind(&l.indexer_link);
        });

        qb.push(
            " ON CONFLICT(e5, indexer_id) DO UPDATE SET \
             indexer_owner = excluded.indexer_owner, \
             indexer_link = excluded.indexer_link",
        );

        changed += qb.build().execute(&mut *tx).await?.rows_affected();
    }

    tx.commit().await?;
    Ok(changed)
}

pub async fn get_nitro_link_from_e5_id(
    state: &Shared, 
    e5_id: &str
) -> Result<Vec<IndexerLinks>, sqlx::Error> {
    let mut tx = state.db.begin().await?;

    let rows: Vec<IndexerLinks> = sqlx::query_as("SELECT * FROM indexer_links WHERE indexer_id = ?")
        .bind(e5_id)
        .fetch_all(&mut *tx)
        .await?;

    Ok(rows)
}





#[derive(Debug, Clone, sqlx::FromRow)]
pub struct EcidObject {
    pub cid: String,
    pub internal_id: String,
    pub option: String,
    pub full: String,
    pub e5_id: String,
    pub nitro_cid: String,
}

pub fn get_ecid_obj(
    ecid: &str
) -> Result<EcidObject, String> {
    if !ecid.contains('.') {
        return Ok(EcidObject {
            cid: ecid.to_string(),
            internal_id: String::new(),
            option: String::new(),
            full: ecid.to_string(),
            e5_id: String::new(),
            nitro_cid: String::new(),
        });
    }

    let mut parts = ecid.splitn(2, '.');

    let option = parts.next().unwrap_or("");
    let cid = parts.next()
        .ok_or("Invalid ECID: missing CID")?;

    let mut cid_parts = cid.splitn(2, '_');

    let id = cid_parts.next().unwrap_or("").to_string();
    let internal_id = cid_parts.next().unwrap_or("").to_string();

    let (e5_id, nitro_cid) = if option == "ni" {
        let mut nitro_parts = id.splitn(2, '-');

        let e5_id = nitro_parts.next().unwrap_or("");
        let nitro_cid = nitro_parts.next()
            .ok_or("Invalid NI ECID: missing Nitro CID")?;

        (e5_id.to_string(), nitro_cid.to_string())
    } else {
        (String::new(), String::new())
    };

    Ok(EcidObject {
        cid: id,
        internal_id,
        option: option.to_string(),
        full: ecid.to_string(),
        e5_id,
        nitro_cid,
    })
}


#[derive(Clone, Deserialize)]
pub struct RunData {
    pub tags: HashMap<String, ContainerDataTagEntry>,
    pub ciphertext: String,
    #[serde(default)]
    pub c: bool,
    #[serde(default)]
    pub a: bool,
}

#[derive(Clone, Deserialize)]
pub enum ContainerDataTagEntry {
    /* normal run objects */
    Elements(Vec<String>),
    Type(String),
    Lan(String),
    State(String),
    Countries(Vec<String>),
    ObligationData(ObligationData),

    /* obligation records */
    Tags(Vec<String>),
    Time(i64),
    E5ID(String),
    E5(String),
    Amount(Vec<PriceAmount>),
    Sender(i64),
    Identifier(String),
    RecipientAccount(String),
    Obligations(HashMap<String, String>),
    WebappUpdateObject(WebappUpdate)
}

#[derive(Clone, Deserialize)]
pub struct WebappUpdate {
    pub reference_link: String,
    pub version_text: String,
}

#[derive(Clone, Deserialize)]
pub struct PriceAmount{
    pub id: String,
    pub amount: String,
}

#[derive(Clone, Deserialize)]
pub struct ObligationData {
    pub data: Vec<ObligationPromiseData>,
    pub sender: i64,
    pub e5: String,
    pub data_to_be_signed: String,
    pub signature_object: String,
    pub time: i64,
}

#[derive(Clone, Deserialize)]
pub struct ObligationPromiseData{
    pub id: String,
    pub hard_id: String,
    pub city: String,
    pub region: String,
    pub identifier: String,
    pub confirm_transfers: bool,
    pub obligation_fulfiller: String,
    pub obligation_fulfiller_address: String,
    pub promises: HashMap<String, ObligationPromise>
}

#[derive(Clone, Deserialize)]
pub struct ObligationPromise{
    pub proportions: Vec<String>,
    pub transfers: Vec<ObligationTransfers>,
    pub progressive_proportions: HashMap<i64, HashMap<String, String>>,
}

#[derive(Clone, Deserialize)]
pub struct ObligationTransfers{
    pub exchange: String,
    pub amount: String
}


pub async fn fetch_and_store_ecid_hash_data(
    state: &Shared,
    all_new_hashes: &Vec<EcidObject>,
    cid_to_target_pointer: &mut HashMap<String, Vec<i64>>,
    target_to_internal_id_pointer: &mut HashMap<i64, String>,
    e5: &str,
) -> Result<(), Box<dyn Error>> {
    // let mut old_ipfs_links: Vec<&EcidObject> = Vec::new();
    // let mut old_nftstorage_links: Vec<&EcidObject> = Vec::new();
    // let mut arweave_links: Vec<&EcidObject> = Vec::new();
    // let mut nitro_links: Vec<&EcidObject> = Vec::new();
    
    for ecid_obj in all_new_hashes.into_iter() {
        let object_ids = cid_to_target_pointer.entry(ecid_obj.cid.clone()).or_insert_with(Vec::new);
        // if ecid_obj.option == "in" {
        //     // old_ipfs_links.push(ecid_obj);
        //     load_old_infura_ecid_data(ecid_obj, state).await?;
        // }
        // else if ecid_obj.option == "nf" {
        //     // old_nftstorage_links.push(ecid_obj);
        //     load_old_nft_ecid_data(ecid_obj, state).await?;
        // }
        if ecid_obj.option == "ni" {
            // nitro_links.push(ecid_obj);
            load_nitro_ecid_data(ecid_obj, state, object_ids, target_to_internal_id_pointer, e5).await?;
        }
        else if ecid_obj.option == "ar" {
            // arweave_links.push(ecid_obj);
            load_arweave_ecid_data(ecid_obj, state, object_ids, target_to_internal_id_pointer, e5).await?;
        }
    }

    Ok(())
}

// async fn load_old_infura_ecid_data(
//     ecid_obj: &EcidObject,
//     state: &Shared,
// ) -> Result<(), Box<dyn Error>> {

//     Ok(())
// }

// async fn load_old_nft_ecid_data(
//     ecid_obj: &EcidObject,
//     state: &Shared,
// ) -> Result<(), Box<dyn Error>> {
    
//     Ok(())
// }

async fn load_nitro_ecid_data(
    ecid_obj: &EcidObject,
    state: &Shared,
    object_ids: &Vec<i64>,
    target_to_internal_id_pointer: &mut HashMap<i64, String>,
    e5: &str,
) -> Result<(), Box<dyn Error>> {
    if cid_already_stored(state, &ecid_obj.nitro_cid).await? {
        println!("cid already exists...");
        return Ok(());
    }
    let nitro_cid = ecid_obj.nitro_cid.clone();
    let e5_id = ecid_obj.e5_id.clone();
    let indexer_links: Vec<IndexerLinks> = get_nitro_link_from_e5_id(state, &e5_id).await?;

    let nitro_url = indexer_links[0].indexer_link.clone();
    sleep(Duration::from_millis(1100)).await;

    let arg_string = serde_json::json!({ "hashes": [nitro_cid] }).to_string();
    let body: Value = state
        .http
        .get(format!("{nitro_url}/data/e"))
        .query(&[("arg_string", arg_string)])
        .send()
        .await?
        .json::<Value>()
        .await?;

    
    let Some(cid_data) = body["data"][nitro_cid].as_str() else {
        let nitro_cid = ecid_obj.nitro_cid.clone();
        return Err(format!("no data returned for {nitro_cid}").into());
    };

    let nitro_cid = ecid_obj.nitro_cid.clone();
    match attempt_parsing(cid_data) {
        Some(run_data) => {
            store_run_data(state, &ecid_obj.nitro_cid, cid_data, &run_data).await?;
            record_object_trends(state, &ecid_obj, object_ids, &run_data, target_to_internal_id_pointer, e5).await?;
        },
        None => println!("could not parse {nitro_cid}"),
    }

    Ok(())
}

async fn load_arweave_ecid_data(
    ecid_obj: &EcidObject,
    state: &Shared,
    object_ids: &Vec<i64>,
    target_to_internal_id_pointer: &mut HashMap<i64, String>,
    e5: &str,
) -> Result<(), Box<dyn Error>> {
    if cid_already_stored(state, &ecid_obj.cid).await? {
        println!("cid already exists...");
        return Ok(());
    }
    let id = ecid_obj.cid.clone();
    let decoded = String::from_utf8(STANDARD.decode(id)?)?;

    let body: String = state
        .http
        .get(format!("https://arweave.net/{decoded}"))
        .send()
        .await?
        .text()
        .await?;

    let id = ecid_obj.cid.clone();
    match attempt_parsing(&body) {
        Some(run_data) => {
            store_run_data(state, &ecid_obj.cid, &body, &run_data).await?;
            record_object_trends(state, &ecid_obj, object_ids, &run_data, target_to_internal_id_pointer, e5).await?;
        },
        None => println!("could not parse {id}"),
    }

    Ok(())
}




fn as_i64(v: &Value) -> Option<i64> {
    v.as_i64().or_else(|| v.as_str()?.parse().ok()) // accepts 5 or "5"
}

fn as_string(v: &Value) -> Option<String> {
    match v {
        Value::String(s) => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        _ => None,
    }
}

fn from_val<T: serde::de::DeserializeOwned>(v: &Value) -> Option<T> {
    serde_json::from_value(v.clone()).ok()
}

fn parse_tag_entry(key: &str, v: &Value) -> Option<ContainerDataTagEntry> {
    use ContainerDataTagEntry as T;
    // replace these keys with the real ones your JS uses
    Some(match key {
        /* normal run objects */
        "elements" => T::Elements(from_val(v)?),
        "type" => T::Type(as_string(v)?),
        "lan" => T::Lan(as_string(v)?),
        "state" => T::State(as_string(v)?),
        "countries" => T::Countries(from_val(v)?),
        "obligation_data" => T::ObligationData(from_val(v)?),

        /* obligation records */
        "tags" => T::Tags(from_val(v)?),
        "time" => T::Time(as_i64(v)?),
        "e5_id" => T::E5ID(as_string(v)?),
        "e5" => T::E5(as_string(v)?),
        "amount" => T::Amount(from_val(v)?),
        "sender" => T::Sender(as_i64(v)?),
        "identifier" => T::Identifier(as_string(v)?),
        "recipient_account" => T::RecipientAccount(as_string(v)?),
        "obligations" => T::Obligations(
            v.as_object()?
                .iter()
                .filter_map(|(k, o)| Some((k.clone(), as_string(o)?)))
                .collect(),
        ),
        "webapp_update" => T::WebappUpdateObject(from_val(v)?),
        _ => return None, // unknown key: skip it
    })
}

pub fn attempt_parsing(data: &str) -> Option<RunData> {
    let root: Value = serde_json::from_str(data).ok()?;
    let obj = root.as_object()?;

    let tags = obj
        .get("tags")
        .and_then(Value::as_object)
        .map(|m| {
            m.iter()
                .filter_map(|(k, v)| Some((k.clone(), parse_tag_entry(k, v)?)))
                .collect()
        })
        .unwrap_or_default();

    Some(RunData {
        tags,
        ciphertext: obj.get("ciphertext").and_then(as_string).unwrap_or_default(),
        c: obj.get("c").and_then(Value::as_bool).unwrap_or(false),
        a: obj.get("a").and_then(Value::as_bool).unwrap_or(false),
    })
}



async fn cid_already_stored(
    state: &Shared, 
    cid: &str
) -> Result<bool, sqlx::Error> {
    let found: Option<i64> = sqlx::query_scalar("SELECT 1 FROM ecid_data WHERE cid = ?")
        .bind(cid)
        .fetch_optional(&state.db)
        .await?;
    Ok(found.is_some())
}


pub async fn fetch_cid_data_from_hash(
    state: &Shared,
    cid: &str
) -> Result<Option<String>, sqlx::Error> {
    sqlx::query_scalar("SELECT raw FROM ecid_data WHERE cid = ?")
        .bind(cid)
        .fetch_optional(&state.db)
        .await

}

async fn store_run_data(
    state: &Shared,
    cid: &str,
    raw: &str,
    run_data: &RunData,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO ecid_data (cid, raw) VALUES (?, ?)
         ON CONFLICT(cid) DO NOTHING",
    )
    .bind(cid)
    .bind(raw)
    .execute(&state.db)
    .await?;

    Ok(())
}




#[derive(Debug, Clone, sqlx::FromRow)]
pub struct Trend {
    pub trend_type: String,
    pub item_type: String,
    pub language: String,
    pub tag: String,
    pub state: String,
    pub object_id: i64,
    pub e5: String,
    pub hits: i64,
    pub time_height: i64,
}

async fn record_object_trends(
    state: &Shared,
    ecid_obj: &EcidObject,
    object_ids: &Vec<i64>,
    run_data: &RunData,
    target_to_internal_id_pointer: &mut HashMap<i64, String>,
    e5: &str,
) -> Result<(), sqlx::Error> {
    let now = Utc::now();
    let start_of_hour = now
        .with_minute(0).unwrap()
        .with_second(0).unwrap()
        .with_nanosecond(0).unwrap();

    let timestamp_ms = start_of_hour.timestamp();
    let mut trends: Vec<Trend> = Vec::new();

    for object_id in object_ids {
        let internal_id = match target_to_internal_id_pointer.get(object_id) {
            Some(internal) => internal,
            None => continue,
        };

        let container_data_registry = match run_data.tags.get(internal_id) {
            Some(entry) => entry,
            None => continue,
        };

        let tags = match container_data_registry {
            ContainerDataTagEntry::Elements(elements) => elements,
            _ => continue,
        };

        let location_state = match container_data_registry {
            ContainerDataTagEntry::State(location_state) => location_state,
            _ => continue,
        };

        let item_type = match container_data_registry {
            ContainerDataTagEntry::Type(item_type) => item_type,
            _ => continue,
        };

        let language = match container_data_registry {
            ContainerDataTagEntry::Lan(language) => language,
            _ => continue,
        };

        
        for tag in tags {
            let trend = Trend {
                trend_type: String::from("uploads"),
                item_type: String::from(item_type),
                language: String::from(language),
                tag: String::from(tag),
                state: String::from(location_state),
                object_id: *object_id,
                e5: String::from(e5),
                hits: 1,
                time_height: timestamp_ms
            };
            trends.push(trend)
        }
    }

    for object_id in object_ids {
        let internal_id = match target_to_internal_id_pointer.get(object_id) {
            Some(internal) => internal,
            None => continue,
        };

        let container_data_registry = match run_data.tags.get(internal_id) {
            Some(entry) => entry,
            None => continue,
        };

        let item_type = match container_data_registry {
            ContainerDataTagEntry::Type(item_type) => item_type,
            _ => continue,
        };

        let countries = match container_data_registry {
            ContainerDataTagEntry::Countries(elements) => elements,
            _ => continue,
        };

        for country in countries {
            let trend = Trend {
                trend_type: String::from("object_targeted_states"),
                item_type: String::from(item_type),
                language: String::from(""),
                tag: String::from(country),
                state: String::from(""),
                object_id: *object_id,
                e5: String::from(e5),
                hits: 1,
                time_height: timestamp_ms
            };
            trends.push(trend)
        }
    }

    store_trend_data(state, &trends).await?;

    Ok(())
}

async fn store_trend_data(
    state: &Shared,
    trends: &[Trend]
) -> Result<u64, sqlx::Error> {
    if trends.is_empty() {
        return Ok(0);
    }

    let mut tx = state.db.begin().await?;
    let mut changed = 0u64;

    // 4 binds per row, so 5,000 rows = 20,000 binds (limit is 32,766)
    for chunk in trends.chunks(5_000) {
        let mut qb: QueryBuilder<Sqlite> = QueryBuilder::new(
            "INSERT INTO trend_data (e5, trend_type, item_type, language, tag, state, object_id, hits, time_height) ",
        );

        qb.push_values(chunk, |mut b, l| {
            b.push_bind(&l.e5)
            .push_bind(&l.trend_type)
            .push_bind(&l.item_type)
            .push_bind(&l.language)
            .push_bind(&l.tag)
            .push_bind(&l.state)
            .push_bind(&l.object_id)
            .push_bind(l.hits)
            .push_bind(l.time_height);
        });

        qb.push(
            " ON CONFLICT(e5, trend_type, item_type, language, tag, object_id, time_height)
              DO UPDATE SET hits = trend_data.hits + excluded.hits",
        );

        changed += qb.build().execute(&mut *tx).await?.rows_affected();
    }

    tx.commit().await?;
    Ok(changed)
}

pub async fn object_ids_for_tag(
    state: &Shared,
    e5: &str,
    tag: &str,
) -> Result<Vec<u64>, sqlx::Error> {
    let ids: Vec<i64> = sqlx::query_scalar(
        "SELECT object_id FROM trend_data WHERE e5 = ? AND tag = ? ORDER BY object_id",
    )
    .bind(e5)
    .bind(tag)
    .fetch_all(&state.db)
    .await?;

    Ok(ids.into_iter().map(|i| i as u64).collect())
}






pub async fn begin_check_for_reorgs(
    state: &Shared,
    e5: &str,
    rpc: &E5RPC
) -> Result<(), Box<dyn Error>> {
    let rpc_url: alloy::transports::http::reqwest::Url = rpc.link.parse()?;
    let provider = ProviderBuilder::new().connect_http(rpc_url);
    let mut all = state.sync.write().await;
    let mut sync = all.entry(e5.to_string()).or_default();
    check_for_reorgs(state, &provider, e5, &mut sync).await?;

    Ok(())
}

#[derive(Debug, Clone, Copy)]
pub struct BlockRecord {
    pub hash: B256,
    pub timestamp: u64,
}

async fn fetch_block_record<P: Provider>(
    provider: &P,
    number: u64,
) -> Result<Option<BlockRecord>, Box<dyn Error>> {
    let block = provider
        .get_block_by_number(BlockNumberOrTag::Number(number))
        .await?;
    sleep(RPC_DELAY).await;
    Ok(block.map(|b| BlockRecord {
        hash: b.header.hash,
        timestamp: b.header.timestamp,
    }))
}

pub async fn check_for_reorgs<P: Provider>(
    state: &Shared,
    provider: &P,
    e5: &str,
    sync: &mut E5SyncState,
) -> Result<Option<u64>, Box<dyn Error>> {
    let current_block_number = provider.get_block_number().await?;
    if current_block_number == 0 {
        return Ok(None);
    }
    sleep(RPC_DELAY).await;

    let Some(current) = fetch_block_record(provider, current_block_number).await? else {
        return Ok(None); // node doesn't have its own tip yet, try next round
    };

    // first run: nothing recorded yet
    let Some((&last_number, &last_recorded)) = sync.block_hashes.last_key_value() else {
        sync.block_hashes.insert(current_block_number, current);
        return Ok(None);
    };

    // compare our last recorded block against the chain
    let last_on_chain = fetch_block_record(provider, last_number).await?;
    let reorged = last_on_chain.map_or(true, |b| b.hash != last_recorded.hash);

    if !reorged {
        // record normally (inserting the same block twice is harmless)
        sync.block_hashes.insert(current_block_number, current);
        return Ok(None);
    }

    // reorg: walk backwards through recorded blocks to find the last one that still matches
    let candidates: Vec<u64> = sync.block_hashes.keys().rev().skip(1).copied().collect();
    let mut last_matching: Option<(u64, u64)> = None; // (block number, timestamp)

    for number in candidates {
        let recorded = sync.block_hashes[&number];
        if let Some(on_chain) = fetch_block_record(provider, number).await? {
            if on_chain.hash == recorded.hash {
                last_matching = Some((number, on_chain.timestamp));
                break;
            }
        }
    }

    let (last_matching_block, last_matching_time) = match last_matching {
        Some(m) => m,
        None => {
            // nothing matched: fall back to the first block
            let first = fetch_block_record(provider, sync.first_block)
                .await?
                .ok_or("first block not found on node")?;
            (sync.first_block, first.timestamp)
        }
    };

    // 1. delete from the DB first, so a failure here leaves our in-memory state untouched
    //    and the next call detects the reorg again
    let deleted = delete_all_events_after_specific_block(state, e5, last_matching_block, last_matching_time).await?;
    let affected_blocks = current_block_number - last_matching_block;
    record_reorg(state, e5, last_matching_block, affected_blocks, last_matching_time).await?;
    println!("reorg on {e5}: rolled back to block {last_matching_block}, deleted {deleted} events");

    // 2. then roll back in-memory state
    if last_matching.is_none() {
        sync.block_hashes.clear();
    } else {
        // split_off returns everything >= the key, so this drops all blocks after the match
        let _ = sync.block_hashes.split_off(&(last_matching_block + 1));
    }
    for cursor in sync.current_block.values_mut() {
        *cursor = last_matching_block;
    }

    Ok(Some(last_matching_block))
}


async fn delete_all_events_after_specific_block(
    state: &Shared,
    e5: &str,
    block: u64,
    time: u64,
) -> Result<u64, sqlx::Error> {
    let mut tx = state.db.begin().await?;

    let res = sqlx::query("DELETE FROM event_logs WHERE e5 = ? AND block_number > ?")
        .bind(e5)
        .bind(block as i64)
        .execute(&mut *tx)
        .await?;

    sqlx::query("DELETE FROM trend_data WHERE e5 = ? AND trend_type IN ('uploads', 'object_targeted_states') AND timestamp > ?")
        .bind(e5)
        .bind(time as i64)
        .execute(&mut *tx)
        .await?;

    tx.commit().await?;
    Ok(res.rows_affected())
}

pub struct Reorg {
    last_valid_block: i64,
    affected_blocks: i64,
    last_valid_block_timestamp: i64,
    e5: String,
}

async fn record_reorg(
    state: &Shared,
    e5: &str,
    last_valid_block: u64,
    affected_blocks: u64,
    last_valid_block_timestamp: u64,
)  -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO reorg_data (last_valid_block, affected_blocks, last_valid_block_timestamp, e5) VALUES (?, ?, ?, ?)
         ON CONFLICT(cid) DO NOTHING",
    )
    .bind(last_valid_block as i64)
    .bind(affected_blocks as i64)
    .bind(last_valid_block_timestamp as i64)
    .bind(e5)
    .execute(&state.db)
    .await?;

    Ok(())
}



pub async fn get_accounts_address(
    state: &Shared, 
    account_id: &str, 
    e5: &str
) -> Result<Option<Address>, Box<dyn Error>> {
    let account: i64 = account_id.parse()?;

    let loaded_address: Option<String> = sqlx::query_scalar(
        "SELECT address FROM accounts WHERE e5 = ? AND account_id = ?"
    )
    .bind(e5)
    .bind(account)
    .fetch_optional(&state.db)
    .await?;

    Ok(Some(
        loaded_address
            .map(|add| add.parse::<Address>())
            .transpose()?
            .unwrap_or(Address::ZERO)
    ))
}










pub mod E5s {
    use crate::AppState;
    use alloy::{
        // eips::BlockNumberOrTag,
        primitives::{U256, Address},
        providers::{Provider, ProviderBuilder},
        // transports::http::reqwest,
        rpc::types::{Filter, Log},
        sol_types::SolEventInterface,
        sol,
    };
    use crate::blockchain_work::{
        E5SequencingInfo,
        E5RPC,
        AddressRow,
        EventLog,
        insert_logs_into_db,
        Account,
        insert_e5_accounts,
        BootEntry,
        insert_boot_entry
    };
    use std::{
        sync::Arc, 
        collections::HashMap,
        error::Error,
        str::FromStr
        // time::Duration
    };
    use tokio::time::{
        sleep, 
        Duration,
        timeout
    };
    type Shared = Arc<AppState>;

    sol!(
        #[allow(missing_docs)]
        #[sol(rpc)]
        E5,
        "abis/E5_new.json"
    );

    pub async fn get_working_e5_rpc_to_use<'a>(
        rpcs: &'a Vec<E5RPC>,
        address_row: &AddressRow,
    ) ->  Result<&'a E5RPC, Box<dyn Error>> {
        let contract_address = Address::from_str(&address_row.address)?;
        for rpc in rpcs {
            let Ok(url) = rpc.link.parse::<alloy::transports::http::reqwest::Url>() else {
                continue; // bad URL, try the next RPC
            };
            let provider = ProviderBuilder::new().connect_http(url);
            let Ok(Ok(_height)) = timeout(Duration::from_secs(5), provider.get_block_number()).await
            else {
                continue;
            };

            match timeout(Duration::from_secs(5), provider.get_code_at(contract_address)).await {
                Ok(Ok(code)) if !code.is_empty() => return Ok(rpc),
                _ => continue,
            }
        }

        Ok(&rpcs[0])
    }

    pub async fn load_newer_event_data(
        state: &Shared,
        e5_info: &E5SequencingInfo,
        rpc: &E5RPC,
        address_row: &AddressRow,
    ) -> Result<(u64, Vec<Vec<U256>>), Box<dyn Error>> {
        let rpc_url: alloy::transports::http::reqwest::Url = rpc.link.parse()?;
        let provider = ProviderBuilder::new().connect_http(rpc_url);
        let contract_address = Address::from_str(&address_row.address)?;
        let contract = E5::new(
            contract_address,
            &provider,
        );

        let mut from_block = match e5_info.current_block {
            0 => e5_info.first_block,
            _ => e5_info.current_block,
        };

        let block_height = contract.f147(U256::from(3/* get_block_number */)).call().await?;
        let block_height = u64::try_from(block_height)?;
        let mut new_objects: Vec<Vec<U256>> = vec![Vec::new(), Vec::new(), Vec::new()];
        new_objects[0/* new_contracts */].push(U256::from(2/* main_contract */));
        new_objects[1/* new_exchanges */].push(U256::from(3/* end_exchange */));
        new_objects[1/* new_exchanges */].push(U256::from(5/* spend_exchange */));
        let mut accounts: Vec<U256> = Vec::new();
        let mut addresses: Vec<String> = Vec::new();
        let object_types: HashMap<i64, String> = HashMap::new();

        loop{
            let mut to_block = from_block + e5_info.iteration;
            if to_block > block_height {
                to_block = block_height;
            }

            if from_block == to_block {
                break;
            }

            let filter = Filter::new()
                .address(contract_address)
                .from_block(from_block)
                .to_block(to_block);

            let logs = provider.get_logs(&filter).await?;
            let mut events: Vec<(E5::E5Events, Log)> = logs
            .into_iter()
            .filter_map(|log| {
                E5::E5Events::decode_log(&log.inner)
                    .ok()
                    .map(|decoded| (decoded.data, log))
            }).collect();

            events.sort_by_key(|(ev, _)| event_name(ev));
            let mut all_events: Vec<EventLog> = Vec::new();

            for (ev, log) in &events {
                // let event_name_id = event_name(ev);
                let block_number = log.block_number.unwrap_or_else(|| { 0 }) as i64;
                let block_timestamp = log.block_timestamp.unwrap_or_else(||{ 0 }) as i64;
                let log_index = log.log_index.unwrap_or_default() as i64;
                let tx_hash = log.transaction_hash.map(|h| h.to_string()).unwrap_or_else(||{ String::from("e") });
                match ev {
                    E5::E5Events::e1(e) => {
                        all_events.push(EventLog {
                            p1: e.p1.to_string(),
                            p2: e.p2.to_string(),
                            p3: e.p3.to_string(),
                            p4: e.p4.to_string(),
                            p5: e.p5.to_string(),

                            p6: String::new(),
                            p7: String::new(),
                            p8: String::new(),
                            p9: String::new(),
                            p10: String::new(),
                            p11: String::new(),
                            block_number: block_number,
                            block_timestamp: block_timestamp,
                            event_name: String::from("e1"),
                            contract_name: String::from("E5"),
                            addresses: vec![String::new()],
                            e5: String::from(&e5_info.e5),
                            tx_hash,
                            log_index,
                        });
                        if e.p1 == U256::from(30/* 30(contract_obj_id) */) {
                            new_objects[0/* new_contracts */].push(e.p1)
                        }
                        else if e.p1 == U256::from(31/* 31(token_exchange) */) {
                            new_objects[1/* new_exchanges */].push(e.p1)
                        }
                        else if e.p1 == U256::from(33/* 33(subscription_object) */) {
                            new_objects[2/* new_subscriptions */].push(e.p1)
                        }
                    },
                    E5::E5Events::e2(e) => {
                        all_events.push(EventLog {
                            p1: e.p1.to_string(),
                            p2: e.p2.to_string(),
                            p3: e.p3.to_string(),
                            p4: e.p4.to_string(),
                            p5: e.p5.to_string(),
                            p6: e.p6.to_string(),
                            p7: e.p7.to_string(),

                            p8: String::new(),
                            p9: String::new(),
                            p10: String::new(),
                            p11: String::new(),
                            block_number: block_number,
                            block_timestamp: block_timestamp,
                            event_name: String::from("e2"),
                            contract_name: String::from("E5"),
                            addresses: vec![String::new()],
                            e5: String::from(&e5_info.e5),
                            tx_hash,
                            log_index,
                        });
                    },
                    E5::E5Events::e3(e) => {
                        all_events.push(EventLog {
                            p1: e.p1.to_string(),
                            p2: e.p2.to_string(),
                            p3: e.p3.to_string(),
                            p4: e.p4.to_string(),

                            p5: String::new(),
                            p6: String::new(),
                            p7: String::new(),
                            p8: String::new(),
                            p9: String::new(),
                            p10: String::new(),
                            p11: String::new(),
                            block_number: block_number,
                            block_timestamp: block_timestamp,
                            event_name: String::from("e3"),
                            contract_name: String::from("E5"),
                            addresses: vec![String::new()],
                            e5: String::from(&e5_info.e5),
                            tx_hash,
                            log_index,
                        });
                    },
                    E5::E5Events::e4(e) => {
                        all_events.push(EventLog {
                            p1: e.p1.to_string(),
                            p2: e.p2.to_string(),
                            p3: e.p3.to_string(),
                            p4: e.p4.to_string(),
                            p5: e.p5.to_string(),
                            p6: e.p6.to_string(),
                            p7: e.p7.to_string(),
                            p8: e.p8.to_string(),
                            p9: e.p9.to_string(),
                            p10: e.p10.to_string(),
                            p11: e.p11.to_string(),

                            block_number: block_number,
                            block_timestamp: block_timestamp,
                            event_name: String::from("e4"),
                            contract_name: String::from("E5"),
                            addresses: vec![String::new()],
                            e5: String::from(&e5_info.e5),
                            tx_hash,
                            log_index,
                        });
                        accounts.push(e.p1);
                        addresses.push(e.p2.to_string());
                    },
                    E5::E5Events::e5(e) => {
                        all_events.push(EventLog {
                            p1: e.p1.to_string(),
                            p2: e.p2.to_string(),
                            p3: e.p3.to_string(),
                            p4: e.p4.to_string(),

                            p5: String::new(),
                            p6: String::new(),
                            p7: String::new(),
                            p8: String::new(),
                            p9: String::new(),
                            p10: String::new(),
                            p11: String::new(),
                            block_number: block_number,
                            block_timestamp: block_timestamp,
                            event_name: String::from("e5"),
                            contract_name: String::from("E5"),
                            addresses: vec![String::new()],
                            e5: String::from(&e5_info.e5),
                            tx_hash,
                            log_index,
                        });
                    },
                    E5::E5Events::e6(e) => {
                        all_events.push(EventLog {
                            p1: e.p1.to_string(),
                            p2: e.p2.to_string(),
                            p3: e.p3.to_string(),
                            p4: e.p4.to_string(),

                            p5: e.p5.to_string(),
                            p6: e.p6.to_string(),
                            p7: String::new(),
                            p8: String::new(),
                            p9: String::new(),
                            p10: String::new(),
                            p11: String::new(),
                            block_number: block_number,
                            block_timestamp: block_timestamp,
                            event_name: String::from("e6"),
                            contract_name: String::from("E5"),
                            addresses: vec![String::new()],
                            e5: String::from(&e5_info.e5),
                            tx_hash,
                            log_index,
                        });
                    },
                    E5::E5Events::e7(e) => {
                        all_events.push(EventLog {
                            p1: e.p1.to_string(),
                            p2: e.p2.to_string(),
                            p3: e.p3.to_string(),
                            p4: e.p4.to_string(),

                            p5: String::new(),
                            p6: String::new(),
                            p7: String::new(),
                            p8: String::new(),
                            p9: String::new(),
                            p10: String::new(),
                            p11: String::new(),
                            block_number: block_number,
                            block_timestamp: block_timestamp,
                            event_name: String::from("e7"),
                            contract_name: String::from("E5"),
                            addresses: vec![
                                String::from(e.p5[0].to_string().to_lowercase()),
                                String::from(e.p5[1].to_string().to_lowercase()),
                                String::from(e.p5[2].to_string().to_lowercase()),
                                String::from(e.p5[3].to_string().to_lowercase()),
                                String::from(e.p5[4].to_string().to_lowercase()),
                                String::from(e.p5[5].to_string().to_lowercase()),
                                String::from(e.p5[6].to_string().to_lowercase())
                            ],
                            e5: String::from(&e5_info.e5),
                            tx_hash,
                            log_index,
                        });
                    },
                }
            }

            insert_logs_into_db(&state, &all_events).await?;
            sleep(Duration::from_millis(2000)).await;

            from_block = to_block + 1;
        }

        if accounts.len() > 0 {
            let withdraw_balance = contract.f167(
                accounts.clone(), 
                vec![], 
                U256::from(1)
            ).call().await?;
            let basic_transaction_data = contract.f287(accounts.clone()).call().await?;
            let transaction_data = basic_transaction_data.v1;
            let mut updated_accounts: Vec<Account> = Vec::new();

            for (i, account) in accounts.into_iter().enumerate() {
                updated_accounts.push(Account{
                    e5: String::from(&e5_info.e5),
                    address: addresses[i].clone(),
                    account_id: i64::try_from(account)?,
                    withdraw_balance: withdraw_balance[i].to_string(),
                    last_transaction_block: i64::try_from(transaction_data[i][0])?,
                    last_transaction_time: i64::try_from(transaction_data[i][1])?,
                    entered_contracts_count: i64::try_from(transaction_data[i][2])?,
                    transaction_count_data: i64::try_from(transaction_data[i][3])?
                })
            }

            insert_e5_accounts(&state, &updated_accounts).await?;
        }

        let e5_balance = contract.f147(U256::from(1/* e5_balance */)).call().await?;
        let transaction_height = contract.f147(U256::from(6/* e5_height */)).call().await?;
        
        let mut boot_entry_items: Vec<BootEntry> = Vec::new();
        boot_entry_items.push(BootEntry{
            e5: String::from(&e5_info.e5),
            entry_id: String::from("e5_balance"),
            entry_value: e5_balance.to_string(),
        });
        boot_entry_items.push(BootEntry{
            e5: String::from(&e5_info.e5),
            entry_id: String::from("transaction_height"),
            entry_value: transaction_height.to_string(),
        });

        insert_boot_entry(&state, &boot_entry_items).await?;

        Ok((block_height, new_objects))
    }

    fn event_name(ev: &E5::E5Events) -> &'static str {
        match ev {
            E5::E5Events::e1(_) => "e1",
            E5::E5Events::e2(_) => "e2",
            E5::E5Events::e3(_) => "e3",
            E5::E5Events::e4(_) => "e4",
            E5::E5Events::e5(_) => "e5",
            E5::E5Events::e6(_) => "e6",
            E5::E5Events::e7(_) => "e7",
        }
    }
}

pub mod Old_E5s {
    use crate::AppState;
    use alloy::{
        // eips::BlockNumberOrTag,
        primitives::{U256, Address},
        providers::{Provider, ProviderBuilder},
        // transports::http::reqwest,
        rpc::types::{Filter, Log},
        sol_types::SolEventInterface,
        sol,
    };
    use crate::blockchain_work::{
        E5SequencingInfo,
        E5RPC,
        AddressRow,
        EventLog,
        insert_logs_into_db,
        Account,
        insert_e5_accounts
    };
    use std::{ 
        sync::Arc, 
        // time::Duration
    };
    use std::{
        error::Error,
        str::FromStr
    };
    use tokio::time::{
        sleep, 
        Duration
    };
    type Shared = Arc<AppState>;

    sol!(
        #[allow(missing_docs)]
        #[sol(rpc)]
        E5_OLD,
        "abis/E5.json"
    );

    pub async fn load_newer_event_data(
        state: &Shared,
        e5_info: &E5SequencingInfo,
        rpc: &E5RPC,
        address_row: &AddressRow,
    ) -> Result<(u64, Vec<Vec<U256>>), Box<dyn Error>> {
        let rpc_url: alloy::transports::http::reqwest::Url = rpc.link.parse()?;
        let provider = ProviderBuilder::new().connect_http(rpc_url);
        let contract_address = Address::from_str(&address_row.address)?;
        let contract = E5_OLD::new(
            contract_address,
            &provider,
        );

        let mut from_block = match e5_info.current_block {
            0 => e5_info.first_block,
            _ => e5_info.current_block,
        };

        let block_height = contract.f147(U256::from(3/* get_block_number */)).call().await?;
        let block_height = u64::try_from(block_height)?;
        let mut new_objects: Vec<Vec<U256>> = vec![Vec::new(), Vec::new(), Vec::new()];
        new_objects[0/* new_contracts */].push(U256::from(2/* main_contract */));
        new_objects[1/* new_exchanges */].push(U256::from(3/* end_exchange */));
        new_objects[1/* new_exchanges */].push(U256::from(5/* spend_exchange */));
        let mut accounts: Vec<U256> = Vec::new();
        let mut addresses: Vec<String> = Vec::new();
        loop{
            let mut to_block = from_block + e5_info.iteration;
            if to_block > block_height {
                to_block = block_height;
            }

            if from_block == to_block {
                break;
            }

            let filter = Filter::new()
                .address(contract_address)
                .from_block(from_block)
                .to_block(to_block);

            let logs = provider.get_logs(&filter).await?;
            let mut events: Vec<(E5_OLD::E5_OLDEvents, Log)> = logs
            .into_iter()
            .filter_map(|log| {
                E5_OLD::E5_OLDEvents::decode_log(&log.inner)
                    .ok()
                    .map(|decoded| (decoded.data, log))
            }).collect();

            events.sort_by_key(|(ev, _)| event_name(ev));

            let mut all_events: Vec<EventLog> = Vec::new();

            for (ev, log) in &events {
                // let event_name_id = event_name(ev);
                let block_number = log.block_number.unwrap_or_else(|| { 0 }) as i64;
                let log_index = log.log_index.unwrap_or_default() as i64;
                let block_timestamp = log.block_timestamp.unwrap_or_else(||{ 0 }) as i64;
                let tx_hash = log.transaction_hash.map(|h| h.to_string()).unwrap_or_else(||{ String::from("e") });
                match ev {
                    E5_OLD::E5_OLDEvents::e1(e) => {
                        all_events.push(EventLog {
                            p1: e.p1.to_string(),
                            p2: e.p2.to_string(),
                            p3: e.p3.to_string(),
                            p4: e.p4.to_string(),
                            p5: e.p5.to_string(),

                            p6: String::new(),
                            p7: String::new(),
                            p8: String::new(),
                            p9: String::new(),
                            p10: String::new(),
                            p11: String::new(),
                            block_number: block_number,
                            block_timestamp: block_timestamp,
                            event_name: String::from("e1"),
                            contract_name: String::from("E5"),
                            addresses: vec![String::new()],
                            e5: String::from(&e5_info.e5),
                            tx_hash,
                            log_index,
                        });
                        if e.p1 == U256::from(30/* 30(contract_obj_id) */) {
                            new_objects[0/* new_contracts */].push(e.p1)
                        }
                        else if e.p1 == U256::from(31/* 31(token_exchange) */) {
                            new_objects[1/* new_exchanges */].push(e.p1)
                        }
                        else if e.p1 == U256::from(33/* 33(subscription_object) */) {
                            new_objects[2/* new_subscriptions */].push(e.p1)
                        }
                    },
                    E5_OLD::E5_OLDEvents::e2(e) => {
                        all_events.push(EventLog {
                            p1: e.p1.to_string(),
                            p2: e.p2.to_string(),
                            p3: e.p3.to_string(),
                            p4: e.p4.to_string(),
                            p5: e.p5.to_string(),
                            p6: e.p6.to_string(),
                            p7: e.p7.to_string(),

                            p8: String::new(),
                            p9: String::new(),
                            p10: String::new(),
                            p11: String::new(),
                            block_number: block_number,
                            block_timestamp: block_timestamp,
                            event_name: String::from("e2"),
                            contract_name: String::from("E5"),
                            addresses: vec![String::new()],
                            e5: String::from(&e5_info.e5),
                            tx_hash,
                            log_index,
                        });
                    },
                    E5_OLD::E5_OLDEvents::e3(e) => {
                        all_events.push(EventLog {
                            p1: e.p1.to_string(),
                            p2: e.p2.to_string(),
                            p3: e.p3.to_string(),
                            p4: e.p4.to_string(),

                            p5: String::new(),
                            p6: String::new(),
                            p7: String::new(),
                            p8: String::new(),
                            p9: String::new(),
                            p10: String::new(),
                            p11: String::new(),
                            block_number: block_number,
                            block_timestamp: block_timestamp,
                            event_name: String::from("e3"),
                            contract_name: String::from("E5"),
                            addresses: vec![String::new()],
                            e5: String::from(&e5_info.e5),
                            tx_hash,
                            log_index,
                        });
                    },
                    E5_OLD::E5_OLDEvents::e4(e) => {
                        all_events.push(EventLog {
                            p1: e.p1.to_string(),
                            p2: e.p2.to_string(),
                            p3: e.p3.to_string(),
                            p4: e.p4.to_string(),
                            p5: e.p5.to_string(),
                            p6: e.p6.to_string(),
                            p7: e.p7.to_string(),
                            p8: e.p8.to_string(),
                            p9: e.p9.to_string(),
                            p10: e.p10.to_string(),
                            p11: e.p11.to_string(),

                            block_number: block_number,
                            block_timestamp: block_timestamp,
                            event_name: String::from("e4"),
                            contract_name: String::from("E5"),
                            addresses: vec![String::new()],
                            e5: String::from(&e5_info.e5),
                            tx_hash,
                            log_index,
                        });
                        accounts.push(e.p1);
                        addresses.push(e.p2.to_string());
                    },
                    E5_OLD::E5_OLDEvents::e5(e) => {
                        all_events.push(EventLog {
                            p1: e.p1.to_string(),
                            p2: e.p2.to_string(),
                            p3: e.p3.to_string(),
                            p4: e.p4.to_string(),

                            p5: String::new(),
                            p6: String::new(),
                            p7: String::new(),
                            p8: String::new(),
                            p9: String::new(),
                            p10: String::new(),
                            p11: String::new(),
                            block_number: block_number,
                            block_timestamp: block_timestamp,
                            event_name: String::from("e5"),
                            contract_name: String::from("E5"),
                            addresses: vec![String::new()],
                            e5: String::from(&e5_info.e5),
                            tx_hash,
                            log_index,
                        });
                    },
                    E5_OLD::E5_OLDEvents::e6(e) => {
                        all_events.push(EventLog {
                            p1: e.p1.to_string(),
                            p2: e.p2.to_string(),
                            p3: e.p3.to_string(),
                            p4: e.p4.to_string(),

                            p5: e.p5.to_string(),
                            p6: e.p6.to_string(),
                            p7: String::new(),
                            p8: String::new(),
                            p9: String::new(),
                            p10: String::new(),
                            p11: String::new(),
                            block_number: block_number,
                            block_timestamp: block_timestamp,
                            event_name: String::from("e6"),
                            contract_name: String::from("E5"),
                            addresses: vec![String::new()],
                            e5: String::from(&e5_info.e5),
                            tx_hash,
                            log_index,
                        });
                    },
                    E5_OLD::E5_OLDEvents::e7(e) => {
                        all_events.push(EventLog {
                            p1: e.p1.to_string(),
                            p2: e.p2.to_string(),
                            p3: e.p3.to_string(),
                            p4: e.p4.to_string(),

                            p5: String::new(),
                            p6: String::new(),
                            p7: String::new(),
                            p8: String::new(),
                            p9: String::new(),
                            p10: String::new(),
                            p11: String::new(),
                            block_number: block_number,
                            block_timestamp: block_timestamp,
                            event_name: String::from("e7"),
                            contract_name: String::from("E5"),
                            addresses: vec![
                                String::from(e.p5[0].to_string().to_lowercase()),
                                String::from(e.p5[1].to_string().to_lowercase()),
                                String::from(e.p5[2].to_string().to_lowercase()),
                                String::from(e.p5[3].to_string().to_lowercase()),
                                String::from(e.p5[4].to_string().to_lowercase()),
                                String::from(e.p5[5].to_string().to_lowercase()),
                                String::from(e.p5[6].to_string().to_lowercase())
                            ],
                            e5: String::from(&e5_info.e5),
                            tx_hash,
                            log_index,
                        });
                    },
                }
            }

            insert_logs_into_db(&state, &all_events).await?;
            sleep(Duration::from_millis(2000)).await;

            from_block = to_block + 1;
        }

        if accounts.len() > 0 {
            let withdraw_balance = contract.f167(
                accounts.clone(), 
                vec![], 
                U256::from(1)
            ).call().await?;
            let transaction_data = contract.f287(accounts.clone()).call().await?;
            let mut updated_accounts: Vec<Account> = Vec::new();

            for (i, account) in accounts.into_iter().enumerate() {
                updated_accounts.push(Account{
                    e5: String::from(&e5_info.e5),
                    address: addresses[i].clone(),
                    account_id: i64::try_from(account)?,
                    withdraw_balance: withdraw_balance[i].to_string(),
                    last_transaction_block: i64::try_from(transaction_data[i][0])?,
                    last_transaction_time: i64::try_from(transaction_data[i][1])?,
                    entered_contracts_count: i64::try_from(transaction_data[i][2])?,
                    transaction_count_data: i64::try_from(transaction_data[i][3])?
                })
            }

            insert_e5_accounts(&state, &updated_accounts).await?;
        }

        Ok((block_height, new_objects))
    }

    fn event_name(ev: &E5_OLD::E5_OLDEvents) -> &'static str {
        match ev {
            E5_OLD::E5_OLDEvents::e1(_) => "e1",
            E5_OLD::E5_OLDEvents::e2(_) => "e2",
            E5_OLD::E5_OLDEvents::e3(_) => "e3",
            E5_OLD::E5_OLDEvents::e4(_) => "e4",
            E5_OLD::E5_OLDEvents::e5(_) => "e5",
            E5_OLD::E5_OLDEvents::e6(_) => "e6",
            E5_OLD::E5_OLDEvents::e7(_) => "e7",
        }
    }
}

pub mod E52s {
    use crate::AppState;
    use alloy::{
        primitives::{Address, U256,}, 
        providers::{Provider, ProviderBuilder}, 
        rpc::types::{Filter, Log}, 
        sol, 
        sol_types::SolEventInterface,
    };
    use crate::blockchain_work::{
        E5SequencingInfo,
        E5RPC,
        AddressRow,
        EventLog,
        insert_logs_into_db,
        IndexerLinks,
        upsert_indexer_links,
        EcidObject,
        get_ecid_obj
    };
    use std::{ 
        sync::Arc, 
        collections::HashMap
        // time::Duration
    };
    use std::{
        error::Error,
        str::FromStr
    };
    use tokio::time::{
        sleep, 
        Duration
    };
    type Shared = Arc<AppState>;

    sol!(
        #[allow(missing_docs)]
        #[sol(rpc)]
        E52,
        "abis/E52.json"
    );



    pub async fn load_newer_event_data(
        state: &Shared,
        e5_info: &E5SequencingInfo,
        rpc: &E5RPC,
        address_row: &AddressRow,
        block_height: &u64,
        all_new_hashes: &mut Vec<EcidObject>,
    ) -> Result<(HashMap<String, Vec<i64>>, HashMap<i64, String>), Box<dyn Error>> {
        let rpc_url: alloy::transports::http::reqwest::Url = rpc.link.parse()?;
        let provider = ProviderBuilder::new().connect_http(rpc_url);
        let contract_address = Address::from_str(&address_row.address)?;

        let mut from_block = match e5_info.current_block {
            0 => e5_info.first_block,
            _ => e5_info.current_block,
        };

        let mut registered_nitro_links: HashMap<String, String> = HashMap::new();
        let mut registered_nitro_links_authors: HashMap<String, String> = HashMap::new();
        let mut cid_to_target_pointer: HashMap<String, Vec<i64>> = HashMap::new();
        let mut target_to_internal_id_pointer: HashMap<i64, String> = HashMap::new();
        loop{
            let mut to_block = from_block + e5_info.iteration;
            if to_block > *block_height {
                to_block = *block_height;
            }

            if from_block == to_block {
                break;
            }

            let filter = Filter::new()
                .address(contract_address)
                .from_block(from_block)
                .to_block(to_block);

            let logs = provider.get_logs(&filter).await?;
            let mut events: Vec<(E52::E52Events, Log)> = logs
            .into_iter()
            .filter_map(|log| {
                E52::E52Events::decode_log(&log.inner)
                    .ok()
                    .map(|decoded| (decoded.data, log))
            }).collect();

            events.sort_by_key(|(ev, _)| event_name(ev));

            let mut all_events: Vec<EventLog> = Vec::new();
            for (ev, log) in &events {
                // let event_name_id = event_name(ev);
                let block_number = log.block_number.unwrap_or_else(|| { 0 }) as i64;
                let log_index = log.log_index.unwrap_or_default() as i64;
                let block_timestamp = log.block_timestamp.unwrap_or_else(||{ 0 }) as i64;
                let tx_hash = log.transaction_hash.map(|h| h.to_string()).unwrap_or_else(||{ String::from("e") });
                match ev {
                    E52::E52Events::e1(e) => {
                        all_events.push(EventLog {
                            p1: e.p1.to_string(),
                            p2: e.p2.to_string(),
                            p3: e.p3.to_string(),
                            p4: e.p4.to_string(),
                            p5: e.p5.to_string(),
                            p6: e.p6.to_string(),
                            p7: e.p7.to_string(),
                            p8: e.p8.to_string(),

                            p9: String::new(),
                            p10: String::new(),
                            p11: String::new(),
                            block_number: block_number,
                            block_timestamp: block_timestamp,
                            event_name: String::from("e1"),
                            contract_name: String::from("E52"),
                            addresses: vec![String::new()],
                            e5: String::from(&e5_info.e5),
                            tx_hash,
                            log_index,
                        });
                    },
                    E52::E52Events::e2(e) => {
                        all_events.push(EventLog {
                            p1: e.p1.to_string(),
                            p2: e.p2.to_string(),
                            p3: e.p3.to_string(),
                            p4: e.p4.to_string(),
                            p5: e.p5.to_string(),
                            p6: e.p6.to_string(),
                            p7: e.p7.to_string(),

                            p8: String::new(),
                            p9: String::new(),
                            p10: String::new(),
                            p11: String::new(),
                            block_number: block_number,
                            block_timestamp: block_timestamp,
                            event_name: String::from("e2"),
                            contract_name: String::from("E52"),
                            addresses: vec![String::new()],
                            e5: String::from(&e5_info.e5),
                            tx_hash,
                            log_index,
                        });
                    },
                    E52::E52Events::e3(e) => {
                        all_events.push(EventLog {
                            p1: e.p1.to_string(),
                            p2: e.p2.to_string(),
                            p3: e.p3.to_string(),
                            p4: e.p4.to_string(),
                            p5: e.p5.to_string(),

                            p6: String::new(),
                            p7: String::new(),
                            p8: String::new(),
                            p9: String::new(),
                            p10: String::new(),
                            p11: String::new(),
                            block_number: block_number,
                            block_timestamp: block_timestamp,
                            event_name: String::from("e3"),
                            contract_name: String::from("E52"),
                            addresses: vec![String::new()],
                            e5: String::from(&e5_info.e5),
                            tx_hash,
                            log_index,
                        });
                    },
                    E52::E52Events::e4(e) => {
                        all_events.push(EventLog {
                            p1: e.p1.to_string(),
                            p2: e.p2.to_string(),
                            p3: e.p3.to_string(),
                            p4: e.p4.to_string(),
                            p5: e.p5.to_string(),
                            p6: e.p6.to_string(),
                            p7: e.p7.to_string(),

                            p8: String::new(),
                            p9: String::new(),
                            p10: String::new(),
                            p11: String::new(),
                            block_number: block_number,
                            block_timestamp: block_timestamp,
                            event_name: String::from("e4"),
                            contract_name: String::from("E52"),
                            addresses: vec![String::new()],
                            e5: String::from(&e5_info.e5),
                            tx_hash,
                            log_index,
                        });
                        if e.p3 == U256::from(400) {
                            let mut id = e.p1.to_string();
                            let object_data = &e.p4;
                            let author = e.p2.to_string();
                            id.push_str(&e5_info.e5);

                            if registered_nitro_links.contains_key(&id) {
                                if author == registered_nitro_links_authors.get(&id).unwrap_or(&id).as_str() {
                                    registered_nitro_links.insert(id, String::from(object_data));
                                }
                            }else{
                                registered_nitro_links.insert(id.clone(), String::from(object_data));
                                registered_nitro_links_authors.insert(id, author);
                            }
                        }
                        match get_ecid_obj(&e.p4) {
                            Ok(obj) => {
                                all_new_hashes.push(obj);
                            },
                            Err(e) => {
                                println!("Invalid ECID: {}", e);
                            }
                        };
                    },
                    E52::E52Events::e5(e) => {
                        all_events.push(EventLog {
                            p1: e.p1.to_string(),
                            p2: e.p2.to_string(),
                            p3: e.p3.to_string(),
                            p4: e.p4.to_string(),

                            p5: e.p5.to_string(),
                            p6: e.p6.to_string(),
                            p7: String::new(),
                            p8: String::new(),
                            p9: String::new(),
                            p10: String::new(),
                            p11: String::new(),
                            block_number: block_number,
                            block_timestamp: block_timestamp,
                            event_name: String::from("e5"),
                            contract_name: String::from("E52"),
                            addresses: vec![String::new()],
                            e5: String::from(&e5_info.e5),
                            tx_hash,
                            log_index,
                        });
                        match get_ecid_obj(&e.p4) {
                            Ok(obj) => {
                                all_new_hashes.push(obj.clone());
                                let object_id = i64::try_from(e.p1)?;
                                let array_item = cid_to_target_pointer.entry(obj.cid).or_insert_with(Vec::new);
                                array_item.push(object_id);
                                target_to_internal_id_pointer.insert(object_id, obj.internal_id);
                            },
                            Err(e) => {
                                println!("Invalid ECID: {}", e);
                            }
                        };
                    },
                }
            }

            insert_logs_into_db(&state, &all_events).await?;
            sleep(Duration::from_millis(2000)).await;

            from_block = to_block + 1;
        }

        let indexer_links: Vec<IndexerLinks> = registered_nitro_links
            .into_iter()
            .map(|(id, link)| IndexerLinks {
                e5: String::from(&e5_info.e5),
                indexer_owner: String::from(registered_nitro_links_authors.get(&id).unwrap_or(&id)),
                indexer_id: id,
                indexer_link: link,
            })
            .collect();

        if indexer_links.len() > 0 {
            upsert_indexer_links(&state, &indexer_links).await?;
        }


        Ok((cid_to_target_pointer, target_to_internal_id_pointer))
    }

    fn event_name(ev: &E52::E52Events) -> &'static str {
        match ev {
            E52::E52Events::e1(_) => "e1",
            E52::E52Events::e2(_) => "e2",
            E52::E52Events::e3(_) => "e3",
            E52::E52Events::e4(_) => "e4",
            E52::E52Events::e5(_) => "e5"
        }
    }
}

pub mod F5s {
    use crate::AppState;
    use alloy::{
        // eips::BlockNumberOrTag,
        primitives::{U256, Address},
        providers::{Provider, ProviderBuilder},
        // transports::http::reqwest,
        rpc::types::{Filter, Log},
        sol_types::SolEventInterface,
        sol,
    };
    use crate::blockchain_work::{
        E5SequencingInfo,
        E5RPC,
        AddressRow,
        EventLog,
        insert_logs_into_db,
        E5Object,
        insert_e5_objects
    };
    use std::{ 
        sync::Arc, 
        // time::Duration
    };
    use std::{
        error::Error,
        str::FromStr
    };
    use tokio::time::{
        sleep, 
        Duration
    };
    type Shared = Arc<AppState>;

    sol!(
        #[allow(missing_docs)]
        #[sol(rpc)]
        F5,
        "abis/F5.json"
    );

    pub async fn load_newer_event_data(
        state: &Shared,
        e5_info: &E5SequencingInfo,
        rpc: &E5RPC,
        address_row: &AddressRow,
        block_height: &u64,
        updated_objects: &mut Vec<U256>
    ) -> Result<(), Box<dyn Error>> {
        let rpc_url: alloy::transports::http::reqwest::Url = rpc.link.parse()?;
        let provider = ProviderBuilder::new().connect_http(rpc_url);
        let contract_address = Address::from_str(&address_row.address)?;

        let mut from_block = match e5_info.current_block {
            0 => e5_info.first_block,
            _ => e5_info.current_block,
        };
        // let mut updated_objects: Vec<U256> = Vec::new();

        loop{
            let mut to_block = from_block + e5_info.iteration;
            if to_block > *block_height {
                to_block = *block_height;
            }

            if from_block == to_block {
                break;
            }

            let filter = Filter::new()
                .address(contract_address)
                .from_block(from_block)
                .to_block(to_block);

            let logs = provider.get_logs(&filter).await?;
            let mut events: Vec<(F5::F5Events, Log)> = logs
            .into_iter()
            .filter_map(|log| {
                F5::F5Events::decode_log(&log.inner)
                    .ok()
                    .map(|decoded| (decoded.data, log))
            }).collect();

            events.sort_by_key(|(ev, _)| event_name(ev));

            let mut all_events: Vec<EventLog> = Vec::new();

            for (ev, log) in &events {
                // let event_name_id = event_name(ev);
                let block_number = log.block_number.unwrap_or_else(|| { 0 }) as i64;
                let log_index = log.log_index.unwrap_or_default() as i64;
                let block_timestamp = log.block_timestamp.unwrap_or_else(||{ 0 }) as i64;
                let tx_hash = log.transaction_hash.map(|h| h.to_string()).unwrap_or_else(||{ String::from("e") });
                match ev {
                    F5::F5Events::e1(e) => {
                        all_events.push(EventLog {
                            p1: e.p1.to_string(),
                            p2: e.p2.to_string(),
                            p3: e.p3.to_string(),
                            p4: e.p4.to_string(),
                            p5: e.p5.to_string(),

                            p6: String::new(),
                            p7: String::new(),
                            p8: String::new(),
                            p9: String::new(),
                            p10: String::new(),
                            p11: String::new(),
                            block_number: block_number,
                            block_timestamp: block_timestamp,
                            event_name: String::from("e1"),
                            contract_name: String::from("F5"),
                            addresses: vec![String::new()],
                            e5: String::from(&e5_info.e5),
                            tx_hash,
                            log_index,
                        });
                    },
                    F5::F5Events::e2(e) => {
                        all_events.push(EventLog {
                            p1: e.p1.to_string(),
                            p2: e.p2.to_string(),
                            p3: e.p3.to_string(),
                            p4: e.p4.to_string(),
                            p5: e.p5.to_string(),

                            p6: String::new(),
                            p7: String::new(),
                            p8: String::new(),
                            p9: String::new(),
                            p10: String::new(),
                            p11: String::new(),
                            block_number: block_number,
                            block_timestamp: block_timestamp,
                            event_name: String::from("e2"),
                            contract_name: String::from("F5"),
                            addresses: vec![String::new()],
                            e5: String::from(&e5_info.e5),
                            tx_hash,
                            log_index,
                        });
                    },
                    F5::F5Events::e5(e) => {
                        all_events.push(EventLog {
                            p1: e.p1.to_string(),
                            p2: e.p2.to_string(),
                            p3: e.p3.to_string(),
                            p4: e.p4.to_string(),
                            p5: e.p5.to_string(),
                            p6: e.p6.to_string(),
                            p7: e.p7.to_string(),

                            p8: String::new(),
                            p9: String::new(),
                            p10: String::new(),
                            p11: String::new(),
                            block_number: block_number,
                            block_timestamp: block_timestamp,
                            event_name: String::from("e5"),
                            contract_name: String::from("F5"),
                            addresses: vec![String::new()],
                            e5: String::from(&e5_info.e5),
                            tx_hash,
                            log_index,
                        });
                        updated_objects.push(e.p1);
                    },
                    F5::F5Events::e4(e) => {
                        all_events.push(EventLog {
                            p1: e.p1.to_string(),
                            p2: e.p2.to_string(),
                            p3: e.p3.to_string(),
                            p4: e.p4.to_string(),
                            p5: e.p5.to_string(),

                            p6: String::new(),
                            p7: String::new(),
                            p8: String::new(),
                            p9: String::new(),
                            p10: String::new(),
                            p11: String::new(),
                            block_number: block_number,
                            block_timestamp: block_timestamp,
                            event_name: String::from("e4"),
                            contract_name: String::from("F5"),
                            addresses: vec![String::new()],
                            e5: String::from(&e5_info.e5),
                            tx_hash,
                            log_index,
                        });
                    },
                }
            }

            insert_logs_into_db(&state, &all_events).await?;
            sleep(Duration::from_millis(2000)).await;

            from_block = to_block + 1;
        }

        let contract = F5::new(
            contract_address,
            &provider,
        );

        let mut e5_objects_to_update: Vec<E5Object> = Vec::new();
        if updated_objects.len() > 0 {
            let subscription_objects = contract.f74(updated_objects.clone()).call().await?;
            let subscription_objects_as_strings: Vec<Vec<Vec<String>>> = subscription_objects.iter()
                .map(|a| {
                    a.iter()
                        .map(|b| b.iter().map(|v| v.to_string()).collect())
                        .collect()
                }).collect();
            
            for (i, object_vector, ) in subscription_objects_as_strings.into_iter().enumerate() {
                let mut item_id = updated_objects[i].to_string();
                item_id.push_str(&e5_info.e5);
                let udpated_object = E5Object{
                    data: object_vector,
                    object_id: i64::try_from(updated_objects[i])?,
                    object_e5_id: item_id,
                    e5: String::from(&e5_info.e5),
                    is_e_token: false,
                    spend_balance: String::from("0"),
                    object_type: 33
                };
                e5_objects_to_update.push(udpated_object)
            }

            insert_e5_objects(&state, &e5_objects_to_update).await?;
        }

        Ok(())
    }

    fn event_name(ev: &F5::F5Events) -> &'static str {
        match ev {
            F5::F5Events::e1(_) => "e1",
            F5::F5Events::e2(_) => "e2",
            F5::F5Events::e5(_) => "e5",
            F5::F5Events::e4(_) => "e4",
        }
    }
}

pub mod G5s {
    use crate::AppState;
    use alloy::{
        // eips::BlockNumberOrTag,
        primitives::{U256, Address},
        providers::{Provider, ProviderBuilder},
        // transports::http::reqwest,
        rpc::types::{Filter, Log},
        sol_types::SolEventInterface,
        sol,
    };
    use crate::blockchain_work::{
        E5SequencingInfo,
        E5RPC,
        AddressRow,
        EventLog,
        insert_logs_into_db,
        E5Object,
        insert_e5_objects
    };
    use std::{ 
        sync::Arc, 
        // time::Duration
    };
    use std::{
        error::Error,
        str::FromStr,
        collections::HashMap,
    };
    use tokio::time::{
        sleep, 
        Duration
    };
    type Shared = Arc<AppState>;

    sol!(
        #[allow(missing_docs)]
        #[sol(rpc)]
        G5,
        "abis/G5.json"
    );

    pub async fn load_newer_event_data(
        state: &Shared,
        e5_info: &E5SequencingInfo,
        rpc: &E5RPC,
        address_row: &AddressRow,
        block_height: &u64,
        updated_objects: &mut Vec<U256>
    ) -> Result<(), Box<dyn Error>> {
        let rpc_url: alloy::transports::http::reqwest::Url = rpc.link.parse()?;
        let provider = ProviderBuilder::new().connect_http(rpc_url);
        let contract_address = Address::from_str(&address_row.address)?;

        let mut from_block = match e5_info.current_block {
            0 => e5_info.first_block,
            _ => e5_info.current_block,
        };
        // let mut updated_objects: Vec<U256> = Vec::new();
        let mut proposals: HashMap<String, bool> = HashMap::new();
        loop{
            let mut to_block = from_block + e5_info.iteration;
            if to_block > *block_height {
                to_block = *block_height;
            }

            if from_block == to_block {
                break;
            }

            let filter = Filter::new()
                .address(contract_address)
                .from_block(from_block)
                .to_block(to_block);

            let logs = provider.get_logs(&filter).await?;
            let mut events: Vec<(G5::G5Events, Log)> = logs
            .into_iter()
            .filter_map(|log| {
                G5::G5Events::decode_log(&log.inner)
                    .ok()
                    .map(|decoded| (decoded.data, log))
            }).collect();

            events.sort_by_key(|(ev, _)| event_name(ev));

            let mut all_events: Vec<EventLog> = Vec::new();

            for (ev, log) in &events {
                // let event_name_id = event_name(ev);
                let block_number = log.block_number.unwrap_or_else(|| { 0 }) as i64;
                let log_index = log.log_index.unwrap_or_default() as i64;
                let block_timestamp = log.block_timestamp.unwrap_or_else(||{ 0 }) as i64;
                let tx_hash = log.transaction_hash.map(|h| h.to_string()).unwrap_or_else(||{ String::from("e") });
                match ev {
                    G5::G5Events::e1(e) => {
                        all_events.push(EventLog {
                            p1: e.p1.to_string(),
                            p2: e.p2.to_string(),
                            p3: e.p3.to_string(),
                            p4: e.p4.to_string(),
                            p5: e.p5.to_string(),
                            p6: e.p6.to_string(),

                            p7: String::new(),
                            p8: String::new(),
                            p9: String::new(),
                            p10: String::new(),
                            p11: String::new(),
                            block_number: block_number,
                            block_timestamp: block_timestamp,
                            event_name: String::from("e1"),
                            contract_name: String::from("G5"),
                            addresses: vec![String::new()],
                            e5: String::from(&e5_info.e5),
                            tx_hash,
                            log_index,
                        });
                        proposals.insert(e.p2.to_string(), true);
                    },
                    G5::G5Events::e2(e) => {
                        all_events.push(EventLog {
                            p1: e.p1.to_string(),
                            p2: e.p2.to_string(),
                            p3: e.p3.to_string(),
                            p4: e.p4.to_string(),
                            p5: e.p5.to_string(),
                            p6: e.p6.to_string(),
                            p7: e.p7.to_string(),

                            p8: String::new(),
                            p9: String::new(),
                            p10: String::new(),
                            p11: String::new(),
                            block_number: block_number,
                            block_timestamp: block_timestamp,
                            event_name: String::from("e2"),
                            contract_name: String::from("G5"),
                            addresses: vec![String::new()],
                            e5: String::from(&e5_info.e5),
                            tx_hash,
                            log_index,
                        });
                        updated_objects.push(e.p1);
                    },
                }
            }

            insert_logs_into_db(&state, &all_events).await?;
            sleep(Duration::from_millis(2000)).await;

            from_block = to_block + 1;
        }

        let contract = G5::new(
            contract_address,
            &provider,
        );

        let mut e5_objects_to_update: Vec<E5Object> = Vec::new();
        if updated_objects.len() > 0 {
            let contract_or_proposal_objects = contract.f78(updated_objects.clone(), true).call().await?;
            let contract_or_proposal_objects_as_strings: Vec<Vec<Vec<String>>> = contract_or_proposal_objects.iter()
                .map(|a| {
                    a.iter()
                        .map(|b| b.iter().map(|v| v.to_string()).collect())
                        .collect()
                }).collect();
            
            for (i, object_vector, ) in contract_or_proposal_objects_as_strings.into_iter().enumerate() {
                let mut item_id = updated_objects[i].to_string();
                item_id.push_str(&e5_info.e5);
                let object_id = i64::try_from(updated_objects[i])?;
                let mut object_type = 30_i64;
                if proposals.contains_key(&object_id.to_string()) {
                    object_type =  32_i64;
                }
                let udpated_object = E5Object{
                    data: object_vector,
                    object_id,
                    object_e5_id: item_id,
                    e5: String::from(&e5_info.e5),
                    is_e_token: false,
                    spend_balance: String::from("0"),
                    object_type
                };
                e5_objects_to_update.push(udpated_object)
            }

            insert_e5_objects(&state, &e5_objects_to_update).await?;
        }

        Ok(())
    }

    fn event_name(ev: &G5::G5Events) -> &'static str {
        match ev {
            G5::G5Events::e1(_) => "e1",
            G5::G5Events::e2(_) => "e2",
        }
    }
}

pub mod G52s {
    use crate::AppState;
    use alloy::{
        // eips::BlockNumberOrTag,
        primitives::{U256, Address},
        providers::{Provider, ProviderBuilder},
        // transports::http::reqwest,
        rpc::types::{Filter, Log},
        sol_types::SolEventInterface,
        sol,
    };
    use crate::blockchain_work::{
        E5SequencingInfo,
        E5RPC,
        AddressRow,
        EventLog,
        insert_logs_into_db
    };
    use std::{ 
        sync::Arc, 
        // time::Duration
    };
    use std::{
        error::Error,
        str::FromStr
    };
    use tokio::time::{
        sleep, 
        Duration
    };
    type Shared = Arc<AppState>;

    sol!(
        #[allow(missing_docs)]
        #[sol(rpc)]
        G52,
        "abis/G52.json"
    );


    pub async fn load_newer_event_data(
        state: &Shared,
        e5_info: &E5SequencingInfo,
        rpc: &E5RPC,
        address_row: &AddressRow,
        block_height: &u64
    ) -> Result<(), Box<dyn Error>> {
        let rpc_url: alloy::transports::http::reqwest::Url = rpc.link.parse()?;
        let provider = ProviderBuilder::new().connect_http(rpc_url);
        let contract_address = Address::from_str(&address_row.address)?;

        let mut from_block = match e5_info.current_block {
            0 => e5_info.first_block,
            _ => e5_info.current_block,
        };

        loop{
            let mut to_block = from_block + e5_info.iteration;
            if to_block > *block_height {
                to_block = *block_height;
            }

            if from_block == to_block {
                break;
            }

            let filter = Filter::new()
                .address(contract_address)
                .from_block(from_block)
                .to_block(to_block);

            let logs = provider.get_logs(&filter).await?;
            let mut events: Vec<(G52::G52Events, Log)> = logs
            .into_iter()
            .filter_map(|log| {
                G52::G52Events::decode_log(&log.inner)
                    .ok()
                    .map(|decoded| (decoded.data, log))
            }).collect();

            events.sort_by_key(|(ev, _)| event_name(ev));

            let mut all_events: Vec<EventLog> = Vec::new();

            for (ev, log) in &events {
                // let event_name_id = event_name(ev);
                let block_number = log.block_number.unwrap_or_else(|| { 0 }) as i64;
                let log_index = log.log_index.unwrap_or_default() as i64;
                let block_timestamp = log.block_timestamp.unwrap_or_else(||{ 0 }) as i64;
                let tx_hash = log.transaction_hash.map(|h| h.to_string()).unwrap_or_else(||{ String::from("e") });
                match ev {
                    G52::G52Events::e1(e) => {
                        all_events.push(EventLog {
                            p1: e.p1.to_string(),
                            p2: e.p2.to_string(),
                            p3: e.p3.to_string(),
                            p4: e.p4.to_string(),
                            p5: e.p5.to_string(),
                            p6: e.p6.to_string(),

                            p7: String::new(),
                            p8: String::new(),
                            p9: String::new(),
                            p10: String::new(),
                            p11: String::new(),
                            block_number: block_number,
                            block_timestamp: block_timestamp,
                            event_name: String::from("e1"),
                            contract_name: String::from("G52"),
                            addresses: vec![String::new()],
                            e5: String::from(&e5_info.e5),
                            tx_hash,
                            log_index,
                        });
                    },
                    G52::G52Events::e2(e) => {
                        all_events.push(EventLog {
                            p1: e.p1.to_string(),
                            p2: e.p2.to_string(),
                            p3: e.p3.to_string(),
                            p4: e.p4.to_string(),
                            p5: e.p5.to_string(),
                            p6: e.p6.to_string(),
                            p7: e.p7.to_string(),

                            p8: String::new(),
                            p9: String::new(),
                            p10: String::new(),
                            p11: String::new(),
                            block_number: block_number,
                            block_timestamp: block_timestamp,
                            event_name: String::from("e2"),
                            contract_name: String::from("G52"),
                            addresses: vec![String::new()],
                            e5: String::from(&e5_info.e5),
                            tx_hash,
                            log_index,
                        });
                    },
                    G52::G52Events::e3(e) => {
                        all_events.push(EventLog {
                            p1: e.p1.to_string(),
                            p2: e.p2.to_string(),
                            p3: e.p3.to_string(),
                            p4: e.p4.to_string(),
                            p5: String::new(),

                            p6: String::new(),
                            p7: String::new(),
                            p8: String::new(),
                            p9: String::new(),
                            p10: String::new(),
                            p11: String::new(),
                            block_number: block_number,
                            block_timestamp: block_timestamp,
                            event_name: String::from("e3"),
                            contract_name: String::from("G52"),
                            addresses: vec![String::new()],
                            e5: String::from(&e5_info.e5),
                            tx_hash,
                            log_index,
                        });
                    },
                    G52::G52Events::archive(e) => {
                        all_events.push(EventLog {
                            p1: e.p1.to_string(),
                            p2: e.p2.to_string(),
                            p3: e.p3.to_string(),
                            p4: e.p4.to_string(),

                            p5: String::new(),
                            p6: String::new(),
                            p7: String::new(),
                            p8: String::new(),
                            p9: String::new(),
                            p10: String::new(),
                            p11: String::new(),
                            block_number: block_number,
                            block_timestamp: block_timestamp,
                            event_name: String::from("archive"),
                            contract_name: String::from("G52"),
                            addresses: vec![String::new()],
                            e5: String::from(&e5_info.e5),
                            tx_hash,
                            log_index,
                        });
                    },
                }
            }

            insert_logs_into_db(&state, &all_events).await?;
            sleep(Duration::from_millis(2000)).await;

            from_block = to_block + 1;
        }

        Ok(())
    }

    fn event_name(ev: &G52::G52Events) -> &'static str {
        match ev {
            G52::G52Events::e1(_) => "e1",
            G52::G52Events::e2(_) => "e2",
            G52::G52Events::e3(_) => "e3",
            G52::G52Events::archive(_) => "archive",
        }
    }
}

pub mod H5s {
    use crate::{AppState, blockchain_work::H52s::H52};
    use alloy::{
        // eips::BlockNumberOrTag,
        primitives::{U256, Address},
        providers::{Provider, ProviderBuilder},
        // transports::http::reqwest,
        rpc::types::{Filter, Log},
        sol_types::SolEventInterface,
        sol,
    };
    use crate::blockchain_work::{
        E5SequencingInfo,
        E5RPC,
        AddressRow,
        EventLog,
        insert_logs_into_db,
        E5Object,
        insert_e5_objects,
        H52s
    };
    use std::{ 
        sync::Arc, 
        // time::Duration
    };
    use std::{
        error::Error,
        str::FromStr
    };
    use tokio::time::{
        sleep, 
        Duration
    };
    type Shared = Arc<AppState>;

    sol!(
        #[allow(missing_docs)]
        #[sol(rpc)]
        H5,
        "abis/H5.json"
    );


    pub async fn load_newer_event_data(
        state: &Shared,
        e5_info: &E5SequencingInfo,
        rpc: &E5RPC,
        address_row: &AddressRow,
        block_height: &u64,
        updated_objects: &mut Vec<U256>,
        h52_address: &AddressRow,
    ) -> Result<(), Box<dyn Error>> {
        let rpc_url: alloy::transports::http::reqwest::Url = rpc.link.parse()?;
        let provider = ProviderBuilder::new().connect_http(rpc_url);
        let contract_address = Address::from_str(&address_row.address)?;

        let mut from_block = match e5_info.current_block {
            0 => e5_info.first_block,
            _ => e5_info.current_block,
        };
        // let mut updated_objects: Vec<U256> = Vec::new();

        loop{
            let mut to_block = from_block + e5_info.iteration;
            if to_block > *block_height {
                to_block = *block_height;
            }

            if from_block == to_block {
                break;
            }

            let filter = Filter::new()
                .address(contract_address)
                .from_block(from_block)
                .to_block(to_block);

            let logs = provider.get_logs(&filter).await?;
            let mut events: Vec<(H5::H5Events, Log)> = logs
            .into_iter()
            .filter_map(|log| {
                H5::H5Events::decode_log(&log.inner)
                    .ok()
                    .map(|decoded| (decoded.data, log))
            }).collect();

            events.sort_by_key(|(ev, _)| event_name(ev));

            let mut all_events: Vec<EventLog> = Vec::new();

            for (ev, log) in &events {
                // let event_name_id = event_name(ev);
                let block_number = log.block_number.unwrap_or_else(|| { 0 }) as i64;
                let log_index = log.log_index.unwrap_or_default() as i64;
                let block_timestamp = log.block_timestamp.unwrap_or_else(||{ 0 }) as i64;
                let tx_hash = log.transaction_hash.map(|h| h.to_string()).unwrap_or_else(||{ String::from("e") });
                match ev {
                    H5::H5Events::e1(e) => {
                        all_events.push(EventLog {
                            p1: e.p1.to_string(),
                            p2: e.p2.to_string(),
                            p3: e.p3.to_string(),
                            p4: e.p4.to_string(),
                            p5: e.p5.to_string(),
                            p6: e.p6.to_string(),
                            p7: e.p7.to_string(),
                            p8: e.p8.to_string(),
                            p9: e.p9.to_string(),
                            p10: e.p10.to_string(),

                            p11: String::new(),
                            block_number: block_number,
                            block_timestamp: block_timestamp,
                            event_name: String::from("e1"),
                            contract_name: String::from("H5"),
                            addresses: vec![String::new()],
                            e5: String::from(&e5_info.e5),
                            tx_hash,
                            log_index,
                        });
                    },
                    H5::H5Events::e2(e) => {
                        all_events.push(EventLog {
                            p1: e.p1.to_string(),
                            p2: e.p2.to_string(),
                            p3: e.p3.to_string(),
                            p4: e.p4.to_string(),
                            p5: e.p5.to_string(),

                            p6: String::new(),
                            p7: String::new(),
                            p8: String::new(),
                            p9: String::new(),
                            p10: String::new(),
                            p11: String::new(),
                            block_number: block_number,
                            block_timestamp: block_timestamp,
                            event_name: String::from("e2"),
                            contract_name: String::from("H5"),
                            addresses: vec![String::new()],
                            e5: String::from(&e5_info.e5),
                            tx_hash,
                            log_index,
                        });
                    },
                    H5::H5Events::e3(e) => {
                        all_events.push(EventLog {
                            p1: e.p1.to_string(),
                            p2: e.p2.to_string(),
                            p3: e.p3.to_string(),
                            p4: e.p4.to_string(),
                            p5: e.p5.to_string(),
                            p6: e.p6.to_string(),
                            p7: e.p7.to_string(),

                            p8: String::new(),
                            p9: String::new(),
                            p10: String::new(),
                            p11: String::new(),
                            block_number: block_number,
                            block_timestamp: block_timestamp,
                            event_name: String::from("e3"),
                            contract_name: String::from("H5"),
                            addresses: vec![String::new()],
                            e5: String::from(&e5_info.e5),
                            tx_hash,
                            log_index,
                        });
                        updated_objects.push(e.p1);
                    },
                }
            }

            insert_logs_into_db(&state, &all_events).await?;
            sleep(Duration::from_millis(2000)).await;

            from_block = to_block + 1;
        }

        let contract = H5::new(
            contract_address,
            &provider,
        );

        let mut e5_objects_to_update: Vec<E5Object> = Vec::new();
        if updated_objects.len() > 0 {
            let exchange_objects = contract.f86(updated_objects.clone()).call().await?;
            let exchange_spend_balances = H52s::fetch_account_spend_balances(rpc, h52_address, updated_objects.clone()).await?;

            let exchange_objects_as_strings: Vec<Vec<Vec<String>>> = exchange_objects.iter()
                .map(|a| {
                    a.iter()
                        .map(|b| b.iter().map(|v| v.to_string()).collect())
                        .collect()
                }).collect();
            
            let exchange_spend_balances_as_strings: Vec<String> = exchange_spend_balances.iter().map(|v| v.to_string()).collect();
            
            for (i, object_vector, ) in exchange_objects_as_strings.into_iter().enumerate() {
                let mut item_id = updated_objects[i].to_string();
                item_id.push_str(&e5_info.e5);
                let mut is_e_token = false;
                if object_vector[3].len() == 1 && 
                    object_vector[3][0] == "5" && 
                    object_vector[4][0] == "1" && 
                    object_vector[5][0] == "0" 
                {
                    is_e_token = true
                }
                let udpated_object = E5Object{
                    data: object_vector,
                    object_id: i64::try_from(updated_objects[i])?,
                    object_e5_id: item_id,
                    e5: String::from(&e5_info.e5),
                    is_e_token,
                    spend_balance: String::from(&exchange_spend_balances_as_strings[i]),
                    object_type: 31_i64,
                };
                e5_objects_to_update.push(udpated_object)
            }
            insert_e5_objects(&state, &e5_objects_to_update).await?;
        }

        Ok(())
    }

    fn event_name(ev: &H5::H5Events) -> &'static str {
        match ev {
            H5::H5Events::e1(_) => "e1",
            H5::H5Events::e2(_) => "e2",
            H5::H5Events::e3(_) => "e3",
        }
    }
}

pub mod H52s {
    use crate::AppState;
    use alloy::{
        // eips::BlockNumberOrTag,
        primitives::{U256, Address},
        providers::{Provider, ProviderBuilder},
        // transports::http::reqwest,
        rpc::types::{Filter, Log},
        sol_types::SolEventInterface,
        sol,
    };
    use crate::blockchain_work::{
        E5SequencingInfo,
        E5RPC,
        AddressRow,
        EventLog,
        insert_logs_into_db,
        BootEntry,
        insert_boot_entry,
        EcidObject,
        get_ecid_obj
    };
    use std::{ 
        sync::Arc, 
        // time::Duration
    };
    use std::{
        error::Error,
        str::FromStr
    };
    use tokio::time::{
        sleep, 
        Duration
    };
    type Shared = Arc<AppState>;

    sol!(
        #[allow(missing_docs)]
        #[sol(rpc)]
        H52,
        "abis/H52_new.json"
    );

    pub async fn fetch_account_spend_balances(
        rpc: &E5RPC,
        h52_address: &AddressRow,
        accounts: Vec<U256>
    ) -> Result<Vec<U256>, Box<dyn Error>> {
        let rpc_url: alloy::transports::http::reqwest::Url = rpc.link.parse()?;
        let provider = ProviderBuilder::new().connect_http(rpc_url);
        let contract_address = Address::from_str(&h52_address.address)?;

        let contract = H52::new(
            contract_address,
            &provider,
        );

        let balances = contract.f270(
            vec![U256::from(5)], 
            vec![accounts], 
            vec![U256::from(5)], 
            U256::from(1), 
            U256::from(0)
        ).call().await?;

        Ok(balances[0].clone())
    }

    pub async fn load_newer_event_data(
        state: &Shared,
        e5_info: &E5SequencingInfo,
        rpc: &E5RPC,
        address_row: &AddressRow,
        block_height: &u64,
        all_new_hashes: &mut Vec<EcidObject>,
    ) -> Result<(), Box<dyn Error>> {
        let rpc_url: alloy::transports::http::reqwest::Url = rpc.link.parse()?;
        let provider = ProviderBuilder::new().connect_http(rpc_url);
        let contract_address = Address::from_str(&address_row.address)?;

        let mut from_block = match e5_info.current_block {
            0 => e5_info.first_block,
            _ => e5_info.current_block,
        };

        loop{
            let mut to_block = from_block + e5_info.iteration;
            if to_block > *block_height {
                to_block = *block_height;
            }

            if from_block == to_block {
                break;
            }

            let filter = Filter::new()
                .address(contract_address)
                .from_block(from_block)
                .to_block(to_block);

            let logs = provider.get_logs(&filter).await?;
            let mut events: Vec<(H52::H52Events, Log)> = logs
            .into_iter()
            .filter_map(|log| {
                H52::H52Events::decode_log(&log.inner)
                    .ok()
                    .map(|decoded| (decoded.data, log))
            }).collect();

            events.sort_by_key(|(ev, _)| event_name(ev));

            let mut all_events: Vec<EventLog> = Vec::new();

            for (ev, log) in &events {
                // let event_name_id = event_name(ev);
                let block_number = log.block_number.unwrap_or_else(|| { 0 }) as i64;
                let log_index = log.log_index.unwrap_or_default() as i64;
                let block_timestamp = log.block_timestamp.unwrap_or_else(||{ 0 }) as i64;
                let tx_hash = log.transaction_hash.map(|h| h.to_string()).unwrap_or_else(||{ String::from("e") });
                match ev {
                    H52::H52Events::e1(e) => {
                        all_events.push(EventLog {
                            p1: e.p1.to_string(),
                            p2: e.p2.to_string(),
                            p3: e.p3.to_string(),
                            p4: e.p4.to_string(),
                            p5: e.p5.to_string(),
                            p6: e.p6.to_string(),
                            p7: e.p7.to_string(),

                            p8: String::new(),
                            p9: String::new(),
                            p10: String::new(),
                            p11: String::new(),
                            block_number: block_number,
                            block_timestamp: block_timestamp,
                            event_name: String::from("e1"),
                            contract_name: String::from("H52"),
                            addresses: vec![String::new()],
                            e5: String::from(&e5_info.e5),
                            tx_hash,
                            log_index,
                        });
                    },
                    H52::H52Events::e2(e) => {
                        all_events.push(EventLog {
                            p1: e.p1.to_string(),
                            p2: e.p2.to_string(),
                            p3: e.p3.to_string(),
                            p4: e.p4.to_string(),
                            p5: e.p5.to_string(),
                            p6: e.p6.to_string(),

                            p7: String::new(),
                            p8: String::new(),
                            p9: String::new(),
                            p10: String::new(),
                            p11: String::new(),
                            block_number: block_number,
                            block_timestamp: block_timestamp,
                            event_name: String::from("e2"),
                            contract_name: String::from("H52"),
                            addresses: vec![String::new()],
                            e5: String::from(&e5_info.e5),
                            tx_hash,
                            log_index,
                        });
                    },
                    H52::H52Events::e3(e) => {
                        all_events.push(EventLog {
                            p1: e.p1.to_string(),
                            p2: e.p2.to_string(),
                            p3: e.p3.to_string(),
                            p4: e.p4.to_string(),
                            p5: e.p5.to_string(),
                            p6: e.p6.to_string(),
                            p7: e.p7.to_string(),
                            p8: e.p8.to_string(),

                            p9: String::new(),
                            p10: String::new(),
                            p11: String::new(),
                            block_number: block_number,
                            block_timestamp: block_timestamp,
                            event_name: String::from("e3"),
                            contract_name: String::from("H52"),
                            addresses: vec![String::new()],
                            e5: String::from(&e5_info.e5),
                            tx_hash,
                            log_index,
                        });
                    },
                    H52::H52Events::e5(e) => {
                        all_events.push(EventLog {
                            p1: e.p1.to_string(),
                            p2: e.p2.to_string(),
                            p3: e.p3.to_string(),
                            p4: e.p4.to_string(),
                            p5: e.p5.to_string(),
                            p6: e.p6.to_string(),
                            p7: e.p7.to_string(),

                            p8: String::new(),
                            p9: String::new(),
                            p10: String::new(),
                            p11: String::new(),
                            block_number: block_number,
                            block_timestamp: block_timestamp,
                            event_name: String::from("e5"),
                            contract_name: String::from("H52"),
                            addresses: vec![String::new()],
                            e5: String::from(&e5_info.e5),
                            tx_hash,
                            log_index,
                        });
                        match get_ecid_obj(&e.p4) {
                            Ok(obj) => {
                                all_new_hashes.push(obj);
                            },
                            Err(e) => {
                                println!("Invalid ECID: {}", e);
                            }
                        };
                    },
                    H52::H52Events::power(e) => {
                        all_events.push(EventLog {
                            p1: e.p1.to_string(),
                            p2: e.p2.to_string(),
                            p3: e.p3.to_string(),
                            p4: e.p4.to_string(),
                            p5: e.p5.to_string(),
                            p6: e.p6.to_string(),
                            p7: e.p7.to_string(),
                            p8: e.p8.to_string(),

                            p9: String::new(),
                            p10: String::new(),
                            p11: String::new(),
                            block_number: block_number,
                            block_timestamp: block_timestamp,
                            event_name: String::from("power"),
                            contract_name: String::from("H52"),
                            addresses: vec![String::new()],
                            e5: String::from(&e5_info.e5),
                            tx_hash,
                            log_index,
                        });
                    },
                }
            }

            insert_logs_into_db(&state, &all_events).await?;
            sleep(Duration::from_millis(2000)).await;

            from_block = to_block + 1;
        }

        let contract = H52::new(
            contract_address,
            &provider,
        );

        let exchange_ids: Vec<U256> = vec![U256::from(3), U256::from(5), U256::from(3)];
        let e5_account_ids: Vec<U256> = vec![U256::from(2), U256::from(2), U256::from(0)];
        let depths: Vec<U256> = vec![U256::from(0), U256::from(0), U256::from(0)];

        let token_balances = contract.f140(exchange_ids, e5_account_ids, depths, U256::from(1/* e5_balance */)).call().await?;

        let mut boot_entry_items: Vec<BootEntry> = Vec::new();
        boot_entry_items.push(BootEntry{
            e5: String::from(&e5_info.e5),
            entry_id: String::from("end_balance_of_E5"),
            entry_value: token_balances[0].to_string(),
        });
        boot_entry_items.push(BootEntry{
            e5: String::from(&e5_info.e5),
            entry_id: String::from("spend_balance_of_E5"),
            entry_value: token_balances[1].to_string(),
        });
        boot_entry_items.push(BootEntry{
            e5: String::from(&e5_info.e5),
            entry_id: String::from("end_balance_of_burn_account"),
            entry_value: token_balances[2].to_string(),
        });

        insert_boot_entry(&state, &boot_entry_items).await?;

        Ok(())
    }

    fn event_name(ev: &H52::H52Events) -> &'static str {
        match ev {
            H52::H52Events::e1(_) => "e1",
            H52::H52Events::e2(_) => "e2",
            H52::H52Events::e3(_) => "e3",
            H52::H52Events::e5(_) => "e5",
            H52::H52Events::power(_) => "power"
        }
    }
}

pub mod Old_H52s {
    use crate::AppState;
    use alloy::{
        // eips::BlockNumberOrTag,
        primitives::{U256, Address},
        providers::{Provider, ProviderBuilder},
        // transports::http::reqwest,
        rpc::types::{Filter, Log},
        sol_types::SolEventInterface,
        sol,
    };
    use crate::blockchain_work::{
        E5SequencingInfo,
        E5RPC,
        AddressRow,
        EventLog,
        insert_logs_into_db,
        BootEntry,
        insert_boot_entry,
        EcidObject,
        get_ecid_obj
    };
    use std::{ 
        sync::Arc, 
        // time::Duration
    };
    use std::{
        error::Error,
        str::FromStr
    };
    use tokio::time::{
        sleep, 
        Duration
    };
    type Shared = Arc<AppState>;

    sol!(
        #[allow(missing_docs)]
        #[sol(rpc)]
        H52_OLD,
        "abis/H52.json"
    );


    pub async fn load_newer_event_data(
        state: &Shared,
        e5_info: &E5SequencingInfo,
        rpc: &E5RPC,
        address_row: &AddressRow,
        block_height: &u64,
        all_new_hashes: &mut Vec<EcidObject>,
    ) -> Result<(), Box<dyn Error>> {
        let rpc_url: alloy::transports::http::reqwest::Url = rpc.link.parse()?;
        let provider = ProviderBuilder::new().connect_http(rpc_url);
        let contract_address = Address::from_str(&address_row.address)?;

        let mut from_block = match e5_info.current_block {
            0 => e5_info.first_block,
            _ => e5_info.current_block,
        };

        loop{
            let mut to_block = from_block + e5_info.iteration;
            if to_block > *block_height {
                to_block = *block_height;
            }

            if from_block == to_block {
                break;
            }

            let filter = Filter::new()
                .address(contract_address)
                .from_block(from_block)
                .to_block(to_block);

            let logs = provider.get_logs(&filter).await?;
            let mut events: Vec<(H52_OLD::H52_OLDEvents, Log)> = logs
            .into_iter()
            .filter_map(|log| {
                H52_OLD::H52_OLDEvents::decode_log(&log.inner)
                    .ok()
                    .map(|decoded| (decoded.data, log))
            }).collect();

            events.sort_by_key(|(ev, _)| event_name(ev));

            let mut all_events: Vec<EventLog> = Vec::new();

            for (ev, log) in &events {
                // let event_name_id = event_name(ev);
                let block_number = log.block_number.unwrap_or_else(|| { 0 }) as i64;
                let log_index = log.log_index.unwrap_or_default() as i64;
                let block_timestamp = log.block_timestamp.unwrap_or_else(||{ 0 }) as i64;
                let tx_hash = log.transaction_hash.map(|h| h.to_string()).unwrap_or_else(||{ String::from("e") });
                match ev {
                    H52_OLD::H52_OLDEvents::e1(e) => {
                        all_events.push(EventLog {
                            p1: e.p1.to_string(),
                            p2: e.p2.to_string(),
                            p3: e.p3.to_string(),
                            p4: e.p4.to_string(),
                            p5: e.p5.to_string(),
                            p6: e.p6.to_string(),
                            p7: e.p7.to_string(),

                            p8: String::new(),
                            p9: String::new(),
                            p10: String::new(),
                            p11: String::new(),
                            block_number: block_number,
                            block_timestamp: block_timestamp,
                            event_name: String::from("e1"),
                            contract_name: String::from("H52"),
                            addresses: vec![String::new()],
                            e5: String::from(&e5_info.e5),
                            tx_hash,
                            log_index,
                        });
                    },
                    H52_OLD::H52_OLDEvents::e2(e) => {
                        all_events.push(EventLog {
                            p1: e.p1.to_string(),
                            p2: e.p2.to_string(),
                            p3: e.p3.to_string(),
                            p4: e.p4.to_string(),
                            p5: e.p5.to_string(),
                            p6: String::new(),

                            p7: String::new(),
                            p8: String::new(),
                            p9: String::new(),
                            p10: String::new(),
                            p11: String::new(),
                            block_number: block_number,
                            block_timestamp: block_timestamp,
                            event_name: String::from("e2"),
                            contract_name: String::from("H52"),
                            addresses: vec![String::new()],
                            e5: String::from(&e5_info.e5),
                            tx_hash,
                            log_index,
                        });
                    },
                    H52_OLD::H52_OLDEvents::e3(e) => {
                        all_events.push(EventLog {
                            p1: e.p1.to_string(),
                            p2: e.p2.to_string(),
                            p3: e.p3.to_string(),
                            p4: e.p4.to_string(),
                            p5: e.p5.to_string(),
                            p6: e.p6.to_string(),
                            p7: e.p7.to_string(),
                            p8: e.p8.to_string(),

                            p9: String::new(),
                            p10: String::new(),
                            p11: String::new(),
                            block_number: block_number,
                            block_timestamp: block_timestamp,
                            event_name: String::from("e3"),
                            contract_name: String::from("H52"),
                            addresses: vec![String::new()],
                            e5: String::from(&e5_info.e5),
                            tx_hash,
                            log_index,
                        });
                    },
                    H52_OLD::H52_OLDEvents::e5(e) => {
                        all_events.push(EventLog {
                            p1: e.p1.to_string(),
                            p2: e.p2.to_string(),
                            p3: e.p3.to_string(),
                            p4: e.p4.to_string(),
                            p5: e.p5.to_string(),
                            p6: e.p6.to_string(),
                            p7: String::new(),

                            p8: String::new(),
                            p9: String::new(),
                            p10: String::new(),
                            p11: String::new(),
                            block_number: block_number,
                            block_timestamp: block_timestamp,
                            event_name: String::from("e5"),
                            contract_name: String::from("H52"),
                            addresses: vec![String::new()],
                            e5: String::from(&e5_info.e5),
                            tx_hash,
                            log_index,
                        });
                        match get_ecid_obj(&e.p4) {
                            Ok(obj) => {
                                all_new_hashes.push(obj);
                            },
                            Err(e) => {
                                println!("Invalid ECID: {}", e);
                            }
                        };
                    },
                    H52_OLD::H52_OLDEvents::power(e) => {
                        all_events.push(EventLog {
                            p1: e.p1.to_string(),
                            p2: e.p2.to_string(),
                            p3: e.p3.to_string(),
                            p4: e.p4.to_string(),
                            p5: e.p5.to_string(),
                            p6: e.p6.to_string(),
                            p7: e.p7.to_string(),
                            p8: e.p8.to_string(),
                            
                            p9: String::new(),
                            p10: String::new(),
                            p11: String::new(),
                            block_number: block_number,
                            block_timestamp: block_timestamp,
                            event_name: String::from("power"),
                            contract_name: String::from("H52"),
                            addresses: vec![String::new()],
                            e5: String::from(&e5_info.e5),
                            tx_hash,
                            log_index,
                        });
                    },
                }
            }

            insert_logs_into_db(&state, &all_events).await?;
            sleep(Duration::from_millis(2000)).await;

            from_block = to_block + 1;
        }

        let contract = H52_OLD::new(
            contract_address,
            &provider,
        );

        let exchange_ids: Vec<U256> = vec![U256::from(3), U256::from(5), U256::from(3)];
        let e5_account_ids: Vec<U256> = vec![U256::from(2), U256::from(2), U256::from(0)];
        let depths: Vec<U256> = vec![U256::from(0), U256::from(0), U256::from(0)];

        let token_balances = contract.f140(exchange_ids, e5_account_ids, depths, U256::from(1/* e5_balance */)).call().await?;

        let mut boot_entry_items: Vec<BootEntry> = Vec::new();
        boot_entry_items.push(BootEntry{
            e5: String::from(&e5_info.e5),
            entry_id: String::from("end_balance_of_E5"),
            entry_value: token_balances[0].to_string(),
        });
        boot_entry_items.push(BootEntry{
            e5: String::from(&e5_info.e5),
            entry_id: String::from("spend_balance_of_E5"),
            entry_value: token_balances[1].to_string(),
        });
        boot_entry_items.push(BootEntry{
            e5: String::from(&e5_info.e5),
            entry_id: String::from("end_balance_of_burn_account"),
            entry_value: token_balances[2].to_string(),
        });

        insert_boot_entry(&state, &boot_entry_items).await?;

        Ok(())
    }

    fn event_name(ev: &H52_OLD::H52_OLDEvents) -> &'static str {
        match ev {
            H52_OLD::H52_OLDEvents::e1(_) => "e1",
            H52_OLD::H52_OLDEvents::e2(_) => "e2",
            H52_OLD::H52_OLDEvents::e3(_) => "e3",
            H52_OLD::H52_OLDEvents::e5(_) => "e5",
            H52_OLD::H52_OLDEvents::power(_) => "power"
        }
    }
}









