use crate::AppState;
use crate::LiveData;
use crate::Fees;
use crate::ExchangeRatesResponse;
use crate::EtherUsage;


use std::{
    sync::Arc,
    collections::{BTreeMap, HashMap},
    sync::LazyLock,
    time::{Duration, SystemTime, UNIX_EPOCH},
    error::Error,
};

use alloy::{
    eips::BlockNumberOrTag,
    providers::{Provider, ProviderBuilder},
};
use futures::future::join_all;
use serde::{Deserialize, Serialize};
use tokio::{
    sync::RwLock,
    time::{sleep, timeout},
};

type Url = alloy::transports::http::reqwest::Url;
type BoxErr = Box<dyn std::error::Error + Send + Sync>;



#[derive(Deserialize)]
struct DataFile<T> {
    data: T,
}

#[derive(Debug, Deserialize)]
pub struct CoinInfo {
    pub id: String,
    pub symbol: String,
    pub name: String,
}

#[derive(Debug, Deserialize)]
pub struct E5Chain {
    pub web3: Vec<String>,
    pub token: String,
}


static COINS: LazyLock<Vec<CoinInfo>> = LazyLock::new(|| {
    serde_json::from_str::<DataFile<Vec<CoinInfo>>>(include_str!("../resources/coins.json"))
        .expect("resources/coins.json is invalid")
        .data
});

static E5S: LazyLock<HashMap<String, E5Chain>> = LazyLock::new(|| {
    serde_json::from_str::<DataFile<HashMap<String, E5Chain>>>(include_str!("../resources/e5s.json"))
        .expect("resources/e5s.json is invalid")
        .data
});

type Shared = Arc<AppState>;





#[derive(Deserialize)]
struct BlockcypherChain {
    medium_fee_per_kb: f64,
}

async fn get_blockcypher_fee(
    state: &Shared, 
    chain: &str, 
    fallback: f64
) -> f64 {
    let url = format!("https://api.blockcypher.com/v1/{chain}/main");

    let result: Result<f64, reqwest::Error> = async {
        let body: BlockcypherChain = state
            .http
            .get(&url)
            .send()
            .await?
            .error_for_status()? // non-2xx -> Err -> fallback
            .json()
            .await?;
        Ok(body.medium_fee_per_kb / 1024.0)
    }
    .await;

    result.unwrap_or_else(|e| {
        eprintln!("coin {chain}: {e}");
        fallback
    })
}

async fn get_exchange_rates(state: &Shared) -> Option<HashMap<String, f64>> {
    let key = std::env::var("EXCHANGE_RATES_KEY").ok().filter(|k| !k.is_empty())?;
    let url = format!("https://v6.exchangerate-api.com/v6/{key}/latest/USD");

    let result: Result<ExchangeRatesResponse, reqwest::Error> = async {
        state.http.get(&url).send().await?.json().await
    }
    .await;

    match result {
        Ok(r) if r.result == "success" => r.conversion_rates,
        Ok(_) => None,
        Err(e) => {
            // without_url(): the URL contains the API key, so keep it out of the logs
            eprintln!("exchange rates: {}", e.without_url());
            None
        }
    }
}

pub async fn update_coin_transaction_fees(state: &Shared) {
    sleep(Duration::from_secs(10)).await;

    // sequential, as in the JS (BlockCypher's free tier is strictly rate limited)
    let fees = Fees {
        bitcoin: get_blockcypher_fee(state, "btc", 14.37).await,
        litecoin: get_blockcypher_fee(state, "ltc", 32.5).await,
        dogecoin: get_blockcypher_fee(state, "doge", 1_600_000.0).await,
        dash: get_blockcypher_fee(state, "dash", 100.0).await,
    };
    let exchange_rates = get_exchange_rates(state).await;

    // lock only after all network calls are done
    let mut live = state.live.write().await;
    live.fees_object = Some(fees);
    if exchange_rates.is_some() {
        live.exchange_rates = exchange_rates;
    }
}


#[derive(Deserialize)]
struct MarketChart {
    prices: Vec<[f64; 2]>,
}

async fn get_chart_info(
    state: &Shared, 
    key: &str, 
    id: &str
) -> Option<Vec<[f64; 2]>> {
    let url = format!("https://api.coingecko.com/api/v3/coins/{id}/market_chart");

    let result: Result<MarketChart, reqwest::Error> = async {
        state.http
            .get(&url)
            .query(&[("vs_currency", "usd"), ("days", "365")])
            .header("x-cg-demo-api-key", key)
            .send()
            .await?
            .json()
            .await
    }
    .await;

    match result {
        Ok(chart) => Some(chart.prices),
        Err(e) => {
            eprintln!("chart info {id}: {e}");
            None
        }
    }
}

async fn get_coin_ether_chart_info(state: &Shared) -> HashMap<String, Vec<[f64; 2]>> {
    let mut out = HashMap::new();

    let Some(key) = std::env::var("COINGECKO_API_KEY").ok().filter(|k| !k.is_empty()) else {
        return out; // no key, nothing to fetch
    };

    for coin in COINS.iter() {
        if let Some(prices) = get_chart_info(state, &key, &coin.id).await {
            out.insert(coin.symbol.to_uppercase(), prices);
        }
        sleep(Duration::from_millis(1200)).await;
    }
    out
}

pub async fn update_coin_ether_chart_info(state: &Shared) {
    sleep(Duration::from_secs(10)).await;

    let info = get_coin_ether_chart_info(state).await;
    if info.is_empty() {
        return;
    }
    state.live.write().await.coin_chart_info = info;
}






const BLOCK_DELAY: Duration = Duration::from_secs(1);
const BUCKET_SECS: f64 = 6.0 * 60.0;
const CHECKPOINT_MS: u64 = 6 * 60 * 1000;
const KEEP_SECS: f64 = 60.0 * 60.0 * 24.0 * 3.5;

impl EtherUsage {
    fn new(checkpoint: u64) -> Self {
        Self { height: 0, data: vec![], final_data: vec![], final_data_checkpoint: checkpoint }
    }

    fn record(&mut self, point: [f64; 4], height: u64, checkpoint: u64, now_secs: f64) {
        self.data.push(point);
        self.height = height;

        // once per 6 minute window, fold the raw points into 6 minute averages
        if self.final_data_checkpoint != checkpoint {
            self.final_data_checkpoint = checkpoint;

            let mut buckets: BTreeMap<i64, ([f64; 4], f64)> = BTreeMap::new();
            for p in &self.data {
                let key = (p[0] / BUCKET_SECS).floor() as i64;
                let (sums, count) = buckets.entry(key).or_insert(([0.0; 4], 0.0));
                for (s, v) in sums.iter_mut().zip(p) {
                    *s += v;
                }
                *count += 1.0;
            }
            for (s, c) in buckets.into_values() {
                self.final_data.push([s[0] / c, s[1] / c, s[2] / c, s[3] / c]);
            }
            self.data.clear();
        }

        // keep the last 3.5 days
        self.final_data.retain(|p| p[0] > now_secs - KEEP_SECS);
    }
}



/// Returns the first RPC that responds, plus its current block height.
async fn check_for_available_rpc(urls: &[String]) -> Option<(Url, u64)> {
    for link in urls {
        let Ok(url) = link.parse::<Url>() else { continue };
        let provider = ProviderBuilder::new().connect_http(url.clone());
        if let Ok(Ok(height)) = timeout(Duration::from_secs(5), provider.get_block_number()).await {
            return Some((url, height));
        }
    }
    None
}

async fn load_and_set_e5_ether_block_usage_info(
    state: &Shared,
    e5: &str,
    chain: &E5Chain,
) -> Result<(), BoxErr> {
    let Some((url, block)) = check_for_available_rpc(&chain.web3).await else {
        eprintln!("{e5}: no working rpc");
        return Ok(());
    };
    let provider = ProviderBuilder::new().connect_http(url);
    let symbol = &chain.token;

    let current_height = state
        .live
        .read()
        .await
        .ether_usage_chart_info
        .get(symbol)
        .map(|u| u.height);

    // signed math: the RPC can lag behind our stored height, which must not underflow
    let count: i64 = match current_height {
        Some(h) if (block as i64 - h as i64) < 10 => block as i64 - h as i64,
        _ => 10,
    };
    if count < 5 || block == 0 {
        return Ok(()); // not enough new blocks to justify an update
    }
    let start = block.saturating_sub(count as u64);

    let mut total_gas = 0.0_f64;
    let mut total_proportion = 0.0_f64;
    let mut total_time = 0.0_f64;
    let mut total_gas_price = 0.0_f64;
    let mut denom = 0.0_f64;

    sleep(BLOCK_DELAY).await;
    for i in start..=block {
        let block_data = provider.get_block_by_number(BlockNumberOrTag::Number(i)).await?;
        sleep(BLOCK_DELAY).await;
        let gas_price = provider.get_gas_price().await?;

        if let Some(b) = block_data {
            let gas_used = b.header.gas_used as f64;
            let gas_limit = b.header.gas_limit as f64;

            total_gas += gas_used;
            total_proportion += if gas_limit > 0.0 { gas_used * 100.0 / gas_limit } else { 0.0 };
            total_time += b.header.timestamp as f64;
            total_gas_price += gas_price as f64;
            denom += 1.0;

            if i < block {
                sleep(BLOCK_DELAY).await;
            }
        }
    }

    if denom == 0.0 {
        return Ok(()); // no blocks came back, the JS would have stored NaN here
    }

    let point = [
        total_time / denom,
        total_gas / denom,
        total_proportion / denom,
        total_gas_price / denom,
    ];

    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default();
    let checkpoint = now.as_millis() as u64 / CHECKPOINT_MS;

    let mut live = state.live.write().await;
    live.ether_usage_chart_info
        .entry(symbol.clone())
        .or_insert_with(|| EtherUsage::new(checkpoint))
        .record(point, block, checkpoint, now.as_secs_f64());

    Ok(())
}


pub async fn update_chart_info_for_evm_traffic(state: &Shared) {
    sleep(Duration::from_secs(10)).await;

    // all chains run concurrently, like the un-awaited calls in the JS loop
    let tasks = E5S.iter().map(|(e5, chain)| async move {
        if let Err(e) = load_and_set_e5_ether_block_usage_info(state, e5, chain).await {
            eprintln!("{e5}: block usage update failed: {e}");
        }
    });
    join_all(tasks).await;
}





