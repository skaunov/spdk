use std::collections::HashSet;
use std::ops::RangeInclusive;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Result, anyhow, bail};
use async_trait::async_trait;
use bitcoin::absolute::Height;
use bitcoin::secp256k1::PublicKey;
use bitcoin::{Amount, BlockHash, OutPoint, Txid};
use futures::{Stream, StreamExt as _, stream, TryStreamExt};
use reqwest::Url;
use spdk_core::chain::{BoxedBlockData, ChainBackend, SpentIndexData, UtxoData};
// use tokio::time::Instant;
// use tokio::time::Duration;

use crate::BackendInfo;
use crate::api_structs::FilterResponse;
use crate::structs::BlindbitV1BlockData;
use crate::utils::input_hashes_map;

const CONCURRENT_FILTER_REQUESTS: usize = 200 / 3; // cut due to each height spikes 3 concurrent requests itself
const FLAGS_TTL: Duration = Duration::from_secs(90);

/// Note it does not clone `flags` when `.clone()` (so it would be cheap).
#[derive(Debug)]
pub struct BlindbitBackend {
    theblindbit: Arc<Url>,
    info: Option<(Instant, BackendInfo)>,
    pub reqwest: reqwest::Client,
}
impl Clone for BlindbitBackend {
    fn clone(&self) -> Self {
        Self { theblindbit: self.theblindbit.clone(), info: None, reqwest: self.reqwest.clone() }
    }
}

// #[derive(Debug)]
// pub struct Flags{
//     updated: Instant,
//     tweaks_full_basic: bool,
//     tweaks_full_with_dust_filter: bool,
//     tweaks_cut_through_with_dust_filter: bool,
//     tweaks_only: bool
// }
// impl Default for Flags {
//     fn default() -> Self {
//         Self { updated: Instant::now().check - FLAGS_UPDATE_DURATION, tweaks_full_basic: Default::default(), tweaks_full_with_dust_filter: Default::default(), tweaks_cut_through_with_dust_filter: Default::default() }
//     }
// }

impl BlindbitBackend {
    /// instantiates with `reqwest::Client::default()`, just replace it if you need a tuned
    pub fn new(host_url: &str) -> Result<Self> {
        Ok(Self {
            theblindbit: Arc::new({
                let mut host_url = Url::parse(host_url)?;

                // we need a trailing slash, if not present we append it
                if !host_url.path().ends_with('/') {
                    host_url.set_path(&format!("{}/", host_url.path()));
                }

                host_url
            }),
            info: Default::default(), reqwest: reqwest::Client::default(),
        })
    }
    /// by the way updates [`Self::info`] hence takes mutable reference
    pub async fn info(&mut self) -> Result<BackendInfo> {
        let url = self.theblindbit.join("info")?;

        let res: BackendInfo = serde_json::from_str(&self.reqwest.get(url).send().await?.text().await?)?;
        
        self.info = Some((Instant::now(), res.clone()));
        
        Ok(res)

        // Ok(self.info = Some(serde_json::from_str(&self.client.get(self.host_url.join("info")?).send().await?.text().await?)?))
        // // Ok(self.info.expect("errors early if absent"))
    }
    pub async fn block_height(&self) -> Result<Height> {
        let url = self.theblindbit.join("block-height")?;

        let res = self.reqwest
            .get(url)
            .timeout(Duration::from_secs(5))
            .send()
            .await?;
        let blkheight: crate::api_structs::BlockHeightResponse = serde_json::from_str(&res.text().await?)?;
        Ok(blkheight.block_height)
    }
    pub async fn forward_tx(&self, tx_hex: String) -> Result<Txid> {
        let url = self.theblindbit.join("forward-tx")?;

        let body = crate::api_structs::ForwardTxRequest::new(tx_hex);

        let res = self.reqwest.post(url).json(&body).send().await?;

        Ok(serde_json::from_str(&res.text().await?)?)
    }

    async fn tweaks(&self, block_height: Height, index: bool, dust_limit: Amount) -> Result<Vec<PublicKey>> {
        let url = self.theblindbit.join(&if index {format!("tweaks-index/")} else {format!("tweaks/")})?.join(&format!("tweaks/{block_height}"))?;

        let res = self.reqwest
            .get(url)
            .query(&[("dustLimit", format!("{}", dust_limit.to_sat()))])
            .send()
            .await?;
        Ok(serde_json::from_str(&res.text().await?)?)
    }
    async fn utxos(&self, block_height: Height) -> Result<Vec<crate::api_structs::UtxoResponse>> {
        let url = self.theblindbit.join(&format!("utxos/{block_height}"))?;
        let res = self.reqwest.get(url).send().await?;

        Ok(serde_json::from_str(&res.text().await?)?)
    }
    async fn spent_index(&self, block_height: Height) -> Result<crate::api_structs::SpentIndexResponse> {
        let url = self.theblindbit.join(&format!("spent-index/{block_height}"))?;
        let res = self.reqwest.get(url).send().await?;

        Ok(serde_json::from_str(&res.text().await?)?)
    }
    async fn filter_new_utxos(&self, block_height: Height) -> Result<crate::api_structs::FilterResponse> {
        let url = self
            .theblindbit
            .join(&format!("filter/new-utxos/{block_height}"))?;

        let res = self.reqwest.get(url).send().await?;

        Ok(serde_json::from_str(&res.text().await?)?)
    }
    async fn filter_spent(&self, block_height: Height) -> Result<FilterResponse> {
        let url = self
            .theblindbit
            .join(&format!("filter/spent/{block_height}"))?;

        let res = self.reqwest.get(url).send().await?;

        Ok(serde_json::from_str(&res.text().await?)?)
    }
}

#[async_trait]
impl ChainBackend for BlindbitBackend {
    /// High-level function to get block data for a range of blocks.
    /// Block data includes all the information needed to determine if a block is 
    /// relevant for scanning, but does not include utxos, or spent index.
    /// These need to be fetched separately afterwards, if it is determined this 
    /// block is relevant.
    /// 
    /// Output `Stream` can be shorter than requested range: e. g. just network or config error.
    async fn get_block_data_for_range(
        &mut self,
        range: RangeInclusive<Height>,
        dust_limit: Amount,
        with_cutthrough: bool,
    ) -> Pin<Box<dyn Stream<Item = Result<BoxedBlockData>> + Send>> {
        if range.is_empty() {Box::pin(stream::empty())} 
        else if let Some(err) = {
            /* it makes sense to retry since 1) the flags could change/restart from last update, 
            2) the `info` request could fail due to network issues */
            const RETRIES: u8 = 1;
            let mut retry = RETRIES;
            loop {
                let mut err = None;
                
                // request/update if TTL passed or if it's a retry
                if retry < RETRIES || Some(Instant::now()) > self.info.as_ref().map(|fl| fl.0 + FLAGS_TTL) {
                    err = self.info().await.err();
                    // no need to retry if the info request have been done & succeeded already
                    if err.is_none() {retry = 0}
                    // if let Err(e) = self.info().await {
                    //     err = Some(e) // ~~can't clone `anyhow::Error` & the trait needs to return it for each item of the stream~~
                    // }
                }
                if let Some((_, flags)) = self.info.as_ref() {
                    if with_cutthrough 
                    && (!flags.tweaks_cut_through_with_dust_filter || flags.tweaks_only) {err = Some(anyhow!("cut-through requested but tweaks_cut_through_with_dust_filter not set. Cut‑through data is lossy (missing spent outputs); cannot silently fall back."))}
                    // if dust_limit != Amount::ZERO {
                        // if !(flags.tweaks_full_with_dust_filter || flags.tweaks_cut_through_with_dust_filter) {err = Some(anyhow!("dust limit specified but no suitable filter available."))}
                    else if !(flags.tweaks_full_with_dust_filter || 
                    flags.tweaks_full_basic) {err = Some(anyhow!("no full tweak index available (need tweaks_full_with_dust_filter or tweaks_full_basic)"))}
                }

                if err.is_none() || retry.eq(&0) {break err}
                retry -= 1;
            }
        } {
            // Box::pin(stream::repeat(err).take(range.count()).map(|err| anyhow::anyhow!(err)))
            stream::once(futures::future::err(err)).boxed() 

            // if !bitcoin::is_block_height(range.end()) {err = Some(Height::from_consensus(n).into())}
            
            // let err = std::sync::Arc::new(err);

            // let range = (range.start().to_consensus_u32()..=range.end().to_consensus_u32())
            // // .filter_map(|n| {
            // //     let r = Height::from_consensus(n);
            // //     match r {
            // //         Err(e) => {
            // //             err = Some(e.into());
            // //             None
            // //         }
            // //         Ok(n) => Some(n),
            // //     }
            // // });
            // // .collect::<Vec<_>>();
            // .map(|n| Height::from_consensus(n));
            // if let e @ Some(_) = range.clone().find(|n| n.is_err()) {
            //     err = e.map(|r| r.expect_err("checked in the condition").into())
            // // if let Some(e) = range.clone().find(|n| n.is_err()) {
            // //     err = e.err().map(Into::into)
            // }

            // ~~as `either` isn't imported into the workspace, @skaunov uses `Result` for same purpose~~
            // let mut 
            // let tweaksmode = if with_cutthrough || (dust_limit != Amount::ZERO) {Some(
            //     tokio::spawn(async {crate::api_structs::TweakMode::try_from(&self.client.info().await?)})
            // )} else {None};
        } else {
            // taking advantage of cheap cloning for each concurrent context
            let client = self.clone();

            // if range.any(|height| height.is_err()) {}
            // let range_oks = range.partition(predicate).take_while(|h| h.is_ok()).map_while(predicate); 
            // let range = range.map(|n| n.expect("no `Err` is guaranteed during `err` populating"));
            Box::pin(
                stream::iter(
                    // convert range to `u32` since Height does not implement `Step`
                    (range.start().to_consensus_u32()..=range.end().to_consensus_u32()).into_iter().map(|h| Height::from_consensus(h).expect(todo![]))
                )
                // stream::unfold(*range.start(), |runner| {if runner <= *range.end() {
                //     Some((runner, runner. + 1))
                // } else {None}})
                .map(move |blkheight| {
                    let client = client.clone();
                    // let with_cutthrough = with_cutthrough.clone();
                    // let dust_limit = dust_limit.clone(); 
                    
                    async move {
                        let new_utxo_filter = client.filter_new_utxos(blkheight);
                        let spent_filter = client.filter_spent(blkheight);

                        // let blkheight_cloned = blkheight.clone();
                        let r = 
                            futures::future::try_join3(
                                // futures::future::ok(blkheight_cloned), //join3(
                                client.tweaks(blkheight, !with_cutthrough, dust_limit), new_utxo_filter, spent_filter
                            ).await?;
                        Ok((blkheight, r))
                    }
                }).buffered(CONCURRENT_FILTER_REQUESTS)//.map(|res| {
                    // let  = res?;
                .map_ok(|(blkheight, (tweaks, new_utxo_filter, spent_filter))| {
                Box::new(BlindbitV1BlockData {
                    blkheight,
                    blkhash: new_utxo_filter.block_hash,
                    tweaks: tweaks,
                    new_utxo_filter: new_utxo_filter.into(),
                    spent_filter: spent_filter.into(),
                }) as BoxedBlockData
            })
                // .into_stream()
                // .boxed()
            )
        }
    }

    async fn detect_spent_outpoints(
        &self,
        block_height: Height,
        block_hash: BlockHash,
        outpoints: HashSet<OutPoint>,
    ) -> Result<HashSet<OutPoint>> {
        let response = self.spent_index(block_height).await?;
        if block_hash != response.block_hash {
            bail!("Mismatched block hash");
        }

        let index_data: SpentIndexData = response.into();

        let input_hashes_map = input_hashes_map(&outpoints, block_hash)?;

        let mut res = HashSet::new();

        for spent in index_data.data {
            let hex: &[u8] = spent.as_ref();
            if let Some(outpoint) = input_hashes_map.get(hex) {
                res.insert(*outpoint);
            }
        }

        Ok(res)
    }

    async fn utxos(&self, block_height: Height) -> Result<Vec<UtxoData>> {
        self.utxos(block_height).await?
            .into_iter()
            .map(TryInto::try_into)
            .collect()
    }
}
