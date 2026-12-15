use crate::AppState;

use crate::blockchain_work::{
    get_all_e5s_sequencing_info,
    filter_events,
    get_ecid_obj,
    fetch_cid_data_from_hash,
    get_accounts_address,
    EventLog
};
use alloy::primitives::{
    Address, 
    Signature, 
    U256
};
use std::{ 
    sync::Arc, 
    collections::{HashMap, HashSet},
    error::Error,
    str::FromStr,
};
use sqlx::{types::Json, QueryBuilder, Sqlite};
use serde::{de, Deserialize, Deserializer, Serialize};
use serde_json::{json, Value};
use futures::future::join_all;
type Shared = Arc<AppState>;



const BUCKET_MS: i64 = 12 * 60 * 1000;
const TAG_INDEX_KEY: &str = "E52e4";

pub async fn update_user_obligation_data(state: &Shared) 
-> Result<(), Box<dyn Error>>{
    let available_e5s_sequencing_info = get_all_e5s_sequencing_info(state).await?;
    let tasks = available_e5s_sequencing_info.iter().map(|e5_info| async move {
        if let Err(e) = update_user_obligation_data_for_e5(state, &e5_info.e5).await {
            let e5 = &e5_info.e5;
            eprintln!("{e5}: event loading update failed: {e}");
        }
    });
    join_all(tasks).await;
    Ok(())
}

async fn update_user_obligation_data_for_e5(state: &Shared, e5: &str)
-> Result<(), Box<dyn Error>> {
    let sync_cursor: Option<u64> = state
        .sync.read().await
        .get(e5)
        .and_then(|s| s.current_block.get(TAG_INDEX_KEY))
        .copied();

    let from_block = state
        .user_obligation_block_number.read().await
        .get(e5).copied().unwrap_or_default();

    let filter = HashMap::from([
        ("p1".to_string(), "32".to_string()), // 32(obligation_transaction_record)
        ("p3".to_string(), "35".to_string()),
    ]);
    let from_filter = HashMap::from([
        ("p".to_string(), "p7".to_string()),
        ("value".to_string(), from_block.to_string()),
    ]);
    let indexer_events = filter_events(state, e5, "E52", "e4", &filter, &from_filter).await?;

    let filter = HashMap::new();
    let from_filter = HashMap::from([
        ("p".to_string(), "p6".to_string()),
        ("value".to_string(), from_block.to_string()),
    ]);
    let transfer_events = filter_events(state, e5, "H52", "e1", &filter, &from_filter).await?;
    let swap_events = filter_events(state, e5, "H5", "e1", &filter, &from_filter).await?;

    let ctx = VerifyCtx::new(&transfer_events, &swap_events);

    // one entry per unique cid, keeping the first event (JS: hashes + added_events)
    let mut seen = HashSet::new();
    let mut unique: Vec<(String, &EventLog)> = Vec::new();
    for event in &indexer_events {
        let Some(hash) = event_cid(event) else { continue };
        if seen.insert(hash.clone()) {
            unique.push((hash, event));
        }
    }

    let mut rows = Vec::new();
    let mut address_cache = HashMap::new();
    for (hash, event) in &unique {
        let Some(raw) = fetch_cid_data_from_hash(state, hash).await? else {
            continue; // JS: hash_data[cid] == null
        };
        match process_container(state, e5, &raw, &event.p2, &ctx, &mut address_cache).await {
            Ok(found) => rows.extend(found),
            Err(e) => eprintln!("{e5}: skipping obligation container {hash}: {e}"),
        }
    }

    upsert_user_obligation_rows(state, &rows).await?;

    // advance only after the write succeeded
    if let Some(block) = sync_cursor {
        state
            .user_obligation_block_number.write().await
            .insert(e5.to_string(), block as i64);
    }
    Ok(())
}


fn event_cid(event: &EventLog) -> Option<String> {
    let ecid = get_ecid_obj(&event.p4).ok()?;
    Some(if ecid.option == "ni" { ecid.nitro_cid } else { ecid.cid })
}


/// A value that may arrive as "5" or 5; stored as a string.
#[derive(Debug, Clone, Serialize)]
#[serde(transparent)]
pub struct NumStr(pub String);

impl<'de> Deserialize<'de> for NumStr {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        match Value::deserialize(d)? {
            Value::String(s) => Ok(NumStr(s)),
            Value::Number(n) => Ok(NumStr(n.to_string())),
            other => Err(de::Error::custom(format!("expected string or number, got {other}"))),
        }
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
struct SwapTokensUsed {
    amounts: Vec<NumStr>,
    #[serde(flatten)]
    extra: HashMap<String, Value>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
struct Transfer {
    exchange: NumStr,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    amount: Option<NumStr>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    swap_tokens_used: Option<SwapTokensUsed>,
    #[serde(flatten)]
    extra: HashMap<String, Value>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
struct Promise {
    #[serde(default)]
    proportions: Value,
    #[serde(default)]
    transfers: Vec<Transfer>,
    #[serde(flatten)]
    extra: HashMap<String, Value>, // progressive_proportions etc.
}

#[derive(Debug, Clone, Deserialize)]
struct ObligationItem {
    id: NumStr,
    hard_id: String,
    city: String,
    region: String,
    identifier: NumStr,
    #[serde(default)]
    confirm_transfers: bool,
    obligation_fulfiller: NumStr,
    obligation_fulfiller_address: String,
    promises: HashMap<String, Promise>,
}

struct SignedObligation {
    data: Value, // kept raw: it is what the hash was computed over
    data_to_be_signed: String,
    accounts_signature: String,
    app_signature: String,
}


fn parse_signed_obligation(raw: &str) -> Result<Option<SignedObligation>, Box<dyn Error>> {
    let root: Value = serde_json::from_str(raw)?;
    let Some(od) = root
        .get("tags")
        .and_then(|t| t.get("obligation_data"))
        .filter(|v| !v.is_null())
    else {
        return Ok(None); // JS: container_data['tags']['obligation_data'] is falsy
    };

    let text = |v: &Value, key: &str| -> Result<String, Box<dyn Error>> {
        Ok(v.get(key)
            .and_then(Value::as_str)
            .ok_or_else(|| format!("missing {key}"))?
            .to_string())
    };
    let sig = od.get("signature_object").ok_or("missing signature_object")?;

    Ok(Some(SignedObligation {
        data: od.get("data").ok_or("missing data")?.clone(),
        data_to_be_signed: text(od, "data_to_be_signed")?,
        accounts_signature: text(sig, "accounts_signature")?,
        app_signature: text(sig, "app_signature")?,
    }))
}


const CHUNK_DIGITS: usize = 72;

fn parse_u256(s: &str) -> Option<U256> {
    s.trim().parse().ok()
}

/// (value, depth) for every non-zero 72-digit chunk. None if the amount isn't a plain decimal.
fn exchange_transfer_actions(amount: &str) -> Option<Vec<(U256, u64)>> {
    let amount = amount.trim();
    if amount.is_empty() || !amount.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let mut actions = Vec::new();
    let mut end = amount.len();
    let mut depth = 0u64;
    while end > 0 {
        let start = end.saturating_sub(CHUNK_DIGITS);
        let value: U256 = amount[start..end].parse().ok()?;
        if !value.is_zero() {
            actions.push((value, depth));
        }
        end = start;
        depth += 1;
    }
    Some(actions)
}

struct SwapEvent {
    exchange: U256,
    account: U256,
    timestamp: u64,
    amount: U256,
}

struct VerifyCtx {
    /// H52 e1: (p1 exchange, p4 amount, p7 depth)
    transfers: HashSet<(U256, U256, U256)>,
    /// H5 e1: p1 exchange, p3 sender account, p8 amount, p9 timestamp
    swaps: Vec<SwapEvent>,
}

impl VerifyCtx {
    fn new(transfer_events: &[EventLog], swap_events: &[EventLog]) -> Self {
        let transfers = transfer_events
            .iter()
            .filter_map(|e| Some((parse_u256(&e.p1)?, parse_u256(&e.p4)?, parse_u256(&e.p7)?)))
            .collect();
        let swaps = swap_events
            .iter()
            .filter_map(|e| {
                Some(SwapEvent {
                    exchange: parse_u256(&e.p1)?,
                    account: parse_u256(&e.p3)?,
                    timestamp: e.p9.trim().parse().ok()?,
                    amount: parse_u256(&e.p8)?,
                })
            })
            .collect();
        Self { transfers, swaps }
    }

    fn all_transfers_exist(&self, transfers: &[Transfer]) -> bool {
        transfers.iter().all(|t| {
            let Some(exchange) = parse_u256(&t.exchange.0) else { return false };
            let Some(amount) = &t.amount else { return false };
            let Some(actions) = exchange_transfer_actions(&amount.0) else { return false };
            actions
                .iter()
                .all(|(value, depth)| self.transfers.contains(&(exchange, *value, U256::from(*depth))))
        })
    }

    /// The earliest swap by this account on this exchange at or after the signed time.
    fn swap_amount_received(&self, exchange: U256, account: U256, time_ms: i64) -> Option<U256> {
        self.swaps
            .iter()
            // p9 >= time/1000, in integers: p9 * 1000 >= time
            .filter(|s| {
                s.exchange == exchange
                    && s.account == account
                    && (s.timestamp as i128) * 1000 >= time_ms as i128
            })
            .min_by_key(|s| s.timestamp) // first minimum wins, like the JS reduce
            .map(|s| s.amount)
            .filter(|a| !a.is_zero()) // JS: amount_received != 0
    }
}

/// Returns the promises to record, or None if any transfer is unverified.
fn verified_promises(
    item: &ObligationItem,
    author_id: U256,
    time_ms: i64,
    ctx: &VerifyCtx,
) -> Option<HashMap<String, Promise>> {
    if !item.confirm_transfers {
        return Some(item.promises.clone());
    }

    if item.hard_id == "buy-sell-token" || item.hard_id == "mint-certificate" {
        // each contract's transfer is rebuilt from the swap that actually happened
        let mut rebuilt = HashMap::new();
        for (contract, promise) in &item.promises {
            let transfer = promise.transfers.first()?;
            let exchange = parse_u256(&transfer.exchange.0)?;
            let received = ctx.swap_amount_received(exchange, author_id, time_ms)?;
            let amounts = &transfer.swap_tokens_used.as_ref()?.amounts;

            let transfers = amounts
                .iter()
                .map(|a| {
                    let product = received.checked_mul(parse_u256(&a.0)?)?;
                    Some(Transfer {
                        exchange: transfer.exchange.clone(),
                        amount: Some(NumStr(product.to_string())),
                        swap_tokens_used: None,
                        extra: HashMap::new(),
                    })
                })
                .collect::<Option<Vec<_>>>()?;

            rebuilt.insert(
                contract.clone(),
                Promise { proportions: promise.proportions.clone(), transfers, extra: HashMap::new() },
            );
        }
        Some(rebuilt)
    } else {
        item.promises
            .values()
            .all(|p| ctx.all_transfers_exist(&p.transfers))
            .then(|| item.promises.clone())
    }
}


fn hash_my_data(s: &str) -> String {
    alloy::primitives::keccak256(s.as_bytes()).to_string()
}

#[derive(Debug, Clone)]
pub struct ObligationRecordRow {
    pub bucket: i64,
    pub e5: String,
    pub contract: String,
    pub obligation_fulfiller_address: String,
    pub identifier: String,
    pub id: String,
    pub hard_id: String,
    pub obligation_fulfiller: String,
    pub promises: Promise, // JS: contracts_promises
    pub time: i64,
    pub city: String,
    pub region: String,
}

async fn process_container(
    state: &Shared,
    e5: &str,
    raw: &str,
    author_id: &str, // p2 of the event that pointed at this cid
    ctx: &VerifyCtx,
    address_cache: &mut HashMap<String, Option<Address>>,
) -> Result<Vec<ObligationRecordRow>, Box<dyn Error>> {
    let Some(signed) = parse_signed_obligation(raw)? else {
        return Ok(vec![]);
    };

    // "time:hash:address"
    let mut parts = signed.data_to_be_signed.split(':');
    let (Some(time_str), Some(data_hash), Some(senders_address)) =
        (parts.next(), parts.next(), parts.next())
    else {
        return Err("malformed data_to_be_signed".into());
    };
    let time: i64 = time_str.trim().parse()?;

    // 1. the data must match the hash that was signed
    let expected = hash_my_data(&serde_json::to_string(&json!({ "o": &signed.data }))?);
    if !expected.eq_ignore_ascii_case(data_hash.trim()) {
        println!("hash mismatch, data was tampered with.");
        return Ok(vec![]);
    }

    // 2. signatures (EIP-191 personal_sign, same as web3.eth.accounts.recover on a string)
    let msg = signed.data_to_be_signed.as_bytes();
    let derived_app = Signature::from_str(signed.app_signature.trim())?.recover_address_from_msg(msg)?;
    let derived_user = Signature::from_str(signed.accounts_signature.trim())?.recover_address_from_msg(msg)?;

    if derived_app != state.privacy_address {
        println!("invalid privacy address");
        return Ok(vec![]);
    }

    // 3. the event author, the signer and the declared sender must all be the same address
    let author_address = match address_cache.get(author_id) {
        Some(a) => *a,
        None => {
            let a = get_accounts_address(state, author_id, e5).await?;
            address_cache.insert(author_id.to_string(), a);
            a
        }
    };
    let senders = Address::from_str(senders_address.trim()).ok();
    if author_address != Some(derived_user) || senders != Some(derived_user) {
        println!("author of event and derived address do not match");
        return Ok(vec![]);
    }

    // 4. verified, so now look at the obligations themselves
    let items: Vec<ObligationItem> = serde_json::from_value(signed.data)?;
    let author_u256 = parse_u256(author_id).ok_or("author id is not a number")?;
    let bucket = time.div_euclid(BUCKET_MS) * BUCKET_MS;

    let mut rows = Vec::new();
    for item in &items {
        let Some(promises) = verified_promises(item, author_u256, time, ctx) else {
            println!("transfers have not been verified. One of the transfers is missing on the blockchain.");
            continue;
        };
        for (contract, promise) in promises {
            rows.push(ObligationRecordRow {
                bucket,
                e5: e5.to_string(),
                contract,
                obligation_fulfiller_address: item.obligation_fulfiller_address.clone(),
                identifier: item.identifier.0.clone(),
                id: item.id.0.clone(),
                hard_id: item.hard_id.clone(),
                obligation_fulfiller: item.obligation_fulfiller.0.clone(),
                promises: promise,
                time,
                city: item.city.clone(),
                region: item.region.clone(),
            });
        }
    }
    Ok(rows)
}


pub async fn upsert_user_obligation_rows(
    state: &Shared,
    rows: &[ObligationRecordRow],
) -> Result<u64, sqlx::Error> {
    if rows.is_empty() {
        return Ok(0);
    }
    let mut tx = state.db.begin().await?;
    let mut changed = 0u64;

    // 12 binds per row, so 2,000 rows = 24,000 binds (limit is 32,766)
    for chunk in rows.chunks(2_000) {
        let mut qb: QueryBuilder<Sqlite> = QueryBuilder::new(
            "INSERT INTO user_obligation_records (
                bucket, e5, contract, obligation_fulfiller_address, identifier,
                id, hard_id, obligation_fulfiller, promises, time, city, region
            ) ",
        );
        qb.push_values(chunk, |mut b, r| {
            b.push_bind(r.bucket)
                .push_bind(&r.e5)
                .push_bind(&r.contract)
                .push_bind(&r.obligation_fulfiller_address)
                .push_bind(&r.identifier)
                .push_bind(&r.id)
                .push_bind(&r.hard_id)
                .push_bind(&r.obligation_fulfiller)
                .push_bind(Json(&r.promises))
                .push_bind(r.time)
                .push_bind(&r.city)
                .push_bind(&r.region);
        });
        qb.push(
            " ON CONFLICT(bucket, e5, contract, obligation_fulfiller_address, identifier) DO UPDATE SET
                id = excluded.id,
                hard_id = excluded.hard_id,
                obligation_fulfiller = excluded.obligation_fulfiller,
                promises = excluded.promises,
                time = excluded.time,
                city = excluded.city,
                region = excluded.region",
        );
        changed += qb.build().execute(&mut *tx).await?.rows_affected();
    }

    tx.commit().await?;
    Ok(changed)
}











