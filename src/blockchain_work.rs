use crate::AppState;

// use alloy::{
//     primitives::{U256, address},
//     providers::ProviderBuilder,
//     sol,
// };
use std::{ 
    sync::Arc, 
    // time::Duration
};
use std::error::Error;
// use sqlx::sqlite::{
//     SqliteConnectOptions, 
//     SqliteJournalMode, 
//     SqlitePoolOptions
// };
use sqlx::{QueryBuilder, Sqlite};
use sqlx::types::Json;
// use sqlx::SqlitePool;



const COLS_PER_ROW: usize = 19;
const MAX_BINDS: usize = 30_000;
const ROWS_PER_CHUNK: usize = MAX_BINDS / COLS_PER_ROW;



type Shared = Arc<AppState>;
pub async fn load_all_e5_events(state: &Shared) -> Result<(), Box<dyn Error>> {
    let available_e5s_sequencing_info = get_all_e5s_sequencing_info(state).await?;
    
    for e5_info in available_e5s_sequencing_info {
        let e5_rpcs = get_e5_rpcs(state, &e5_info.e5).await?;
        let e5_addresses = get_e5_addresses(&state, &e5_info.e5).await?;
        let rpc_to_use = get_working_e5_rpc_to_use(&e5_rpcs).await;
        E5s::load_newer_event_data(&state, &e5_info, &rpc_to_use, &e5_addresses[0]).await?;
    }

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


#[derive(sqlx::FromRow)]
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

#[derive(sqlx::FromRow)]
pub struct E5RPC {
    e5: String,
    position: i64,
    link: String,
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


#[derive(sqlx::FromRow)]
pub struct E5SequencingInfo {
    e5: String,
    first_block: u64,
    current_block: u64,
    iteration: u64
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


async fn get_all_e5s_sequencing_info(
    state: &Shared, 
) -> Result<Vec<E5SequencingInfo>, sqlx::Error> {
    let mut tx = state.db.begin().await?;

    let rows: Vec<E5SequencingInfo> = sqlx::query_as("SELECT * FROM e5_sequencing_info")
        .fetch_all(&mut *tx)
        .await?;

    Ok(rows)
}


async fn get_working_e5_rpc_to_use(
    rpcs: &Vec<E5RPC>
) -> &E5RPC {
    //should check which one works before performing work
    &rpcs[0]
}

#[derive(Debug, Clone)]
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
    pub block_number: u64,
    pub block_timestamp: u64,
    pub event_name: String,
    pub contract_name: String,
    pub addresses: Vec<String>,
    pub e5: String,
    pub tx_hash: String,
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

    for chunk in rows.chunks(1000) {
        let mut qb: QueryBuilder<Sqlite> = QueryBuilder::new(
            "INSERT INTO event_logs (
                p1, p2, p3, p4, p5, p6, p7, p8, p9, p10, p11,
                block_number, block_timestamp, event_name, contract_name
                addresses, e5, tx_hash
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
                .push_bind(r.block_number as i64)
                .push_bind(r.block_timestamp as i64)
                .push_bind(&r.event_name)
                .push_bind(&r.contract_name)
                .push_bind(Json(&r.addresses))
                .push_bind(&r.e5)
                .push_bind(&r.tx_hash);
        });

        qb.push(" ON CONFLICT (tx_hash) DO NOTHING");
        inserted += qb.build().execute(&mut *tx).await?.rows_affected();
    }

    tx.commit().await?;
    Ok(inserted)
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
    type Shared = Arc<AppState>;

    sol!(
        #[allow(missing_docs)]
        #[sol(rpc)]
        E5,
        "abis/E5_new.json"
    );


    pub async fn load_newer_event_data(
        state: &Shared,
        e5_info: &E5SequencingInfo,
        rpc: &E5RPC,
        address_row: &AddressRow,
    ) -> Result<(), Box<dyn Error>> {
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
        loop{
            let mut to_block = from_block + e5_info.iteration;
            if U256::from(to_block) > block_height {
                to_block = u64::try_from(block_height)?;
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
                let block_number = log.block_number.unwrap_or_else(|| { 0 });
                let block_timestamp = log.block_timestamp.unwrap_or_else(||{ 0 });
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
                        });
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
                        });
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
                        });
                    },
                }
            }

            insert_logs_into_db(&state, &all_events).await?;

            from_block = to_block + 1;
        }

        

        

        

        

        Ok(())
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
    use alloy::{
        primitives::{U256, address},
        providers::ProviderBuilder,
        transports::http::reqwest,
        sol,
    };

    sol!(
        #[allow(missing_docs)]
        #[sol(rpc)]
        E5_OLD,
        "abis/E5.json"
    );
}

pub mod E52s {
    use alloy::{
        primitives::{U256, address},
        providers::ProviderBuilder,
        transports::http::reqwest,
        sol,
    };

    sol!(
        #[allow(missing_docs)]
        #[sol(rpc)]
        E52,
        "abis/E52.json"
    );
}

pub mod F5s {
    use alloy::{
        primitives::{U256, address},
        providers::ProviderBuilder,
        transports::http::reqwest,
        sol,
    };

    sol!(
        #[allow(missing_docs)]
        #[sol(rpc)]
        F5,
        "abis/F5.json"
    );
}

pub mod G5s {
    use alloy::{
        primitives::{U256, address},
        providers::ProviderBuilder,
        transports::http::reqwest,
        sol,
    };

    sol!(
        #[allow(missing_docs)]
        #[sol(rpc)]
        G5,
        "abis/G5.json"
    );
}

pub mod G52s {
    use alloy::{
        primitives::{U256, address},
        providers::ProviderBuilder,
        transports::http::reqwest,
        sol,
    };

    sol!(
        #[allow(missing_docs)]
        #[sol(rpc)]
        G52,
        "abis/G52.json"
    );
}

pub mod H5s {
    use alloy::{
        primitives::{U256, address},
        providers::ProviderBuilder,
        transports::http::reqwest,
        sol,
    };

    sol!(
        #[allow(missing_docs)]
        #[sol(rpc)]
        H5,
        "abis/H5.json"
    );
}

pub mod H52s {
    use alloy::{
        primitives::{U256, address},
        providers::ProviderBuilder,
        transports::http::reqwest,
        sol,
    };

    sol!(
        #[allow(missing_docs)]
        #[sol(rpc)]
        H52,
        "abis/H52_new.json"
    );
}

pub mod Old_H52s {
    use alloy::{
        primitives::{U256, address},
        providers::ProviderBuilder,
        transports::http::reqwest,
        sol,
    };

    sol!(
        #[allow(missing_docs)]
        #[sol(rpc)]
        H52_OLD,
        "abis/H52.json"
    );
}
