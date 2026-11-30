#![allow(dead_code)]
use anyhow::bail;
use bitcoin::absolute::Height;
use bitcoin::{Amount, BlockHash, Network, ScriptBuf, Txid, XOnlyPublicKey};
use serde::{Deserialize, Deserializer, Serialize};
use spdk_core::chain::{SpentIndexData, UtxoData};

#[derive(Debug, Deserialize)]
pub struct BlockHeightResponse {
    pub block_height: Height,
}

#[derive(Debug, Deserialize)]
pub struct UtxoResponse {
    pub txid: Txid,
    pub vout: u32,
    pub value: Amount,
    pub scriptpubkey: ScriptBuf,
    pub block_height: Height,
    pub block_hash: BlockHash,
    pub timestamp: i32,
    pub spent: bool,
}

impl TryFrom<UtxoResponse> for UtxoData {
    type Error = anyhow::Error;

    fn try_from(value: UtxoResponse) -> Result<Self, Self::Error> {
        if value.scriptpubkey.is_p2tr() {
            let output_key = XOnlyPublicKey::from_slice(&value.scriptpubkey.to_bytes()[2..])?;
            Ok(Self {
                txid: value.txid,
                vout: value.vout,
                value: value.value,
                output_key,
                spent: value.spent,
            })
        } else {
            bail!("Non-taproot scriptpubkey: {}", value.scriptpubkey)
        }
    }
}

#[derive(Debug, Deserialize)]
pub struct SpentIndexResponse {
    pub block_hash: BlockHash,
    pub data: Vec<Hex>,
}

impl From<SpentIndexResponse> for SpentIndexData {
    fn from(value: SpentIndexResponse) -> Self {
        Self {
            data: value.data.into_iter().map(|x| x.0).collect(),
        }
    }
}

#[derive(Deserialize, Debug)]
pub struct Hex(#[serde(with = "hex::serde")] pub Vec<u8>);

#[derive(Debug, Deserialize)]
pub struct FilterResponse {
    pub block_hash: BlockHash,
    pub block_height: Height,
    pub data: Hex,
    pub filter_type: i32,
}

#[derive(Debug, Serialize)]
pub struct ForwardTxRequest {
    data: String,
}

impl ForwardTxRequest {
    pub const fn new(tx_hex: String) -> Self {
        Self { data: tx_hex }
    }
}

#[expect(clippy::struct_excessive_bools)]
#[derive(Debug, Deserialize, Clone, Copy)]
pub struct InfoResponse {
    #[serde(deserialize_with = "deserialize_network")]
    pub network: Network,
    pub height: Height,
    pub tweaks_only: bool,
    pub tweaks_full_basic: bool,
    pub tweaks_full_with_dust_filter: bool,
    pub tweaks_cut_through_with_dust_filter: bool,
}

fn deserialize_network<'de, D>(deserializer: D) -> Result<Network, D::Error>
where
    D: Deserializer<'de>,
{
    let buf = String::deserialize(deserializer)?;

    Network::from_core_arg(&buf).map_err(serde::de::Error::custom)
}

/// <https://github.com/setavenger/blindbit-oracle/blob/master/README.md#feature-modes> expressed
/// as ordered enumerator from original bits/flags captured by [`InfoResponse`]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)] // TODO check that it doesn't need explicit discriminants for `PartialOrd`
pub enum TweakMode {
    CutThrough(Amount),
    DustFilter(Amount),
    Basic,
    // Only
}

impl TryFrom<&InfoResponse> for TweakMode {
    type Error = anyhow::Error;
    // anyhow::anyhow!("The flags are not compatible. TODO list the flags. See <https://github.com/setavenger/blindbit-oracle/blob/master/README.md#feature-modes>.");

    fn try_from(value: &InfoResponse) -> Result<Self, Self::Error> {
        anyhow::ensure!(
            value.tweaks_full_basic || value.tweaks_full_with_dust_filter || value.tweaks_cut_through_with_dust_filter
        );

        if value.tweaks_cut_through_with_dust_filter {
            Ok(TweakMode::CutThrough(Amount::ZERO))
        } else if value.tweaks_full_with_dust_filter {
            Ok(TweakMode::DustFilter(Amount::ZERO))
        } else {
            Ok(TweakMode::Basic)
        }
    }
}
