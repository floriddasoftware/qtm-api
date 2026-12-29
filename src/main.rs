mod payload;
use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::{
body::Incoming,
header::{self, HeaderValue},
server::conn::http1,
service::service_fn,
Method, Request, Response, StatusCode,
};
use hyper_util::rt::TokioIo;
use payload::EventPayload;
use qp_hd::{
    commands::{self, persist_heritage},
    economic_gate::QuantumTransaction,
    pathsregistry::{CoinType, PathsRegistry, HARDENED_OFFSET},
    purpose::{BIP39Handler, BIP39Language},
    qp44::{Flow, TotalMass},
};
use qtm_graph::graph::{frame::Depth, Scale};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    collections::HashMap,
    convert::Infallible,
    io::ErrorKind,
    path::{Path as FsPath, PathBuf},
    sync::{Arc, Mutex, OnceLock},
    time::{SystemTime, UNIX_EPOCH},
};
use tokio::{
    net::TcpListener,
    sync::Mutex as AsyncMutex,
    task::JoinHandle,
};


#[cfg(feature = "bit-miner")]
use bitcoin::{
    consensus::serialize,
    bip32::{DerivationPath, Fingerprint, Xpriv, Xpub},
    psbt::Psbt,
    secp256k1::SecretKey,
    Address as BitcoinAddress,
    NetworkKind,
    PublicKey,
    ScriptBuf,
    TxOut,
    WPubkeyHash,
    Witness,
};


#[cfg(feature = "bit-miner")]
use bit_miner::{
    bit_block::{self, QtmMasterKeys},
    bitcoinpayload::PayloadType,
    bitcoinevent_block::BitcoinEventBlock,
    broadcast::WirePacket,
    miner::Miner,
    observestream::{
        decode_wirepackets,
        BitcoinObservationSource,
        MempoolSpaceStream,
        MempoolStreamMode,
    },
    spend::{
        SIGHASH_DEFAULT,
        SIGHASH_ALL,
        SIGHASH_NONE,
        SIGHASH_SINGLE,
        SIGHASH_ANYONECANPAY,
    },
    BitcoinObservationPipeline,
    Authorization,
    AuthorizationState,
    SettlementState,
};

#[cfg(feature = "bit-miner")]
use qp_hd::{
    protocol_id::LockedStructure,
    PersistedEvent,
};


const DOMAIN_SIZE: u16 = 2048;
const NUM_INDICES: usize = 12;
const MAX_SUBSTRATE_NAME_LENGTH: usize = 64;
const WIREPACKETS_MAX_BYTES: u64 = 32 * 1024 * 1024;
const BITMINER_LOG_MAX_BYTES: usize = 1024 * 1024;
const SUBSTRATE_FILES: [&str; 8] = [
"perm.indices",
"perm.entropy",
"perm.dimension",
"activation",
"qtm.commitment",
"qtm.coordinate",
"qtm.sigma",
"qtm.network",
];
type HttpResponse = Response<Full<Bytes>>;
type ApiResult<T> = Result<T, HttpResponse>;
#[derive(Serialize)]
struct ApiError {
error: String,
}
#[derive(Deserialize)]
struct CreateRequest {
name: String,
#[serde(default)]
indices: Option<String>,
#[serde(default)]
entropy: Option<String>,
#[serde(default)]
seed_source: Option<String>,
#[serde(default)]
phrase: Option<String>,
#[serde(default)]
language: Option<String>,
#[serde(default)]
passphrase: Option<String>,
}
#[derive(Serialize, Clone)]
struct QtmResponse {
    commitment: String,
    coordinate: String,
    sigma: String,
    network: String,
}
#[derive(Serialize)]
struct QtmFrameResponse {
identifier: String,
qtm: QtmResponse,
}
#[derive(Serialize)]
struct DirectionResponse {
frame: DirectionFrameResponse,
#[serde(skip_serializing_if = "Option::is_none")]
selection: Option<TransitSelection>,
}
#[derive(Serialize)]
struct DirectionFrameResponse {
qtm: QtmFrameResponse,
event: EventMapResponse,
}
#[derive(Serialize)]
struct EventMapResponse {
    scale: String,
    runtime: RuntimeResponse,
    heritage: EventHeritageView,
    qtm: QtmFrameResponse,
    depth: DepthResponse,
}
#[derive(Serialize, Clone)]
struct DepthResponse {
path: String,
objects: Vec<DepthObjectResponse>,
}
#[derive(Serialize, Clone)]
struct DepthObjectResponse {
position: usize,
identifier: String,
mass: String,
from: String,
}
#[derive(Serialize, Clone)]
struct RuntimeResponse {
unix_seconds: u64,
subsec_nanos: u32,
}
#[derive(Serialize)]
struct ReceiveResponse {
    substrate: String,
    post_activation: u64,
    networks: Vec<String>,
    frame: QuantumTransactionFrame,
    #[serde(skip_serializing_if = "Option::is_none")]
    derivation: Option<Value>,
}
#[derive(Serialize)]
struct QuantumTransactionFrame {
quantum_transaction: QuantumTransactionResponse,
event: EventMapResponse,
}
#[derive(Serialize)]
struct QuantumTransactionResponse {
    amount: u64,
    qtm: QtmFrameResponse,
    constant: String,
    constant_delta: String,
}

#[derive(Serialize)]
struct OpenResponse {
    substrate: SubstrateResponse,
    event: Option<PayloadEventView>,
}

#[derive(Serialize)]
struct SubstrateResponse {
namespace: String,
indices: String,
entropy: String,
dimension: String,
commitment: String,
coordinate: String,
sigma: String,
network: String,
}
#[derive(Serialize)]
struct EventStoreResponse {
substrate: String,
directory: String,
events_directory: String,
events: Vec<PersistedEventSummary>,
runtime: RuntimeResponse,
}

#[derive(Serialize)]
struct PersistedEventSummary {
    kind: String,
    record: String,
    activation: String,
    heritage: EventHeritageView,
    dimension: String,
    structural_value: String,
    depth_objects: usize,
    retained_mass: String,
    delta: String,
    tau: String,
    gross_work: String,
    net_work: String,
    commitment: String,
    coordinate: String,
}

#[derive(Serialize)]
struct PersistedPayloadNetwork {
id: String,
name: String,
registered: bool,
}
#[derive(Serialize)]
struct PersistedPayloadEntry {
record: String,
direction: String,
network: PersistedPayloadNetwork,
path: String,
depth_identifier: String,
objects: Vec<DepthObjectResponse>,
}
#[derive(Serialize)]
struct PersistedPayloadsResponse {
substrate: String,
record: String,
directory: String,
payloads: Vec<PersistedPayloadEntry>,
}
#[derive(Serialize)]
struct SubstrateListResponse {
substrates: Vec<SubstrateEntry>,
}
#[derive(Serialize)]
struct SubstrateEntry {
name: String,
dimension: String,
activations: String,
}
#[derive(Serialize)]
struct NetworkListResponse {
networks: Vec<NetworkOption>,
}
#[derive(Serialize, Clone)]
struct NetworkOption {
id: String,
name: String,
coin: u64,
purpose: u64,
path: String,
}
#[derive(Deserialize)]
struct TransitRequest {
#[serde(default)]
network: Option<String>,
#[serde(default)]
purpose: Option<u64>,
#[serde(default)]
coin: Option<u64>,
#[serde(default)]
account: Option<u64>,
#[serde(default)]
change: Option<u64>,
#[serde(default)]
external: Option<u64>,
#[serde(default)]
path: Option<String>,
#[serde(default)]
activation: u64,
}
#[derive(Serialize)]
struct TransitSelection {
network: Option<String>,
path: Option<String>,
activation: u64,
purpose: u64,
coin: u64,
account: u64,
change: u64,
external: u64,
}
#[derive(Deserialize)]
struct ReceiveRequest {
    amount: u64,
    flow: String,
    ordinal: u64,
}

#[derive(Deserialize)]
struct ObservationStartRequest {
    flow: String,
}

#[derive(Serialize)]
struct SubmissionDerivationResponse {
    substrate: String,
    activation: u64,
    submission: u64,
    qtm_activation: u64,
    network: String,
    derivation_path: String,
    directory: String,
    scriptpubkey: String,
    xpriv: String,
    xpub: String,
    zpub: String,
    address: String,
}

#[derive(Deserialize)]
struct BudgetRequest {
min_events: u64,
max_events: u64,
}
#[derive(Serialize, Clone)]
struct EventBudget {
min_events: u64,
max_events: u64,
}
#[derive(Serialize)]
struct NetworkBudgetEntry {
network: NetworkOption,
activation: u64,
configured: bool,
budget: Option<EventBudget>,
}
#[derive(Serialize)]
struct ActivationBudgetsResponse {
substrate: String,
activation: u64,
directory: String,
budgets: Vec<NetworkBudgetEntry>,
}
#[derive(Serialize, Clone)]
struct ObservationClipStatus {
substrate: String,
active: bool,
direction: Option<String>,
}

#[derive(Serialize, Clone)]
struct WirePacketValueEntry {
    txid: String,
    vout: u32,
    value_sat: u64,
    script_pubkey: String,
    commitment: String,
}

#[derive(Serialize)]
struct WirePacketsResponse {
    substrate: String,
    activation: u64,
    network: String,
    scope: &'static str,
    path: String,
    exists: bool,
    bytes: Option<u64>,
    file_route: Option<String>,

    budget: Option<EventBudget>,
    unit_count: u64,
    submission_count: u64,
    persisted_count: u64,

    submissions: Vec<WirePacketEntry>,
}

#[derive(Serialize)]
struct WirePacketEntry {
    unit: u64,
    submission: u64,
    name: String,
    path: String,
    persisted: bool,
    bytes: u64,
    packet_count: usize,
    packets: Vec<WirePacketValueEntry>,
}

#[derive(Serialize)]
struct PersistedInputResponse {
    input_index: usize,
    previous_output_txid: String,
    previous_output_vout: u32,
    value: u64,
    script_sig: String,
    witness: Vec<String>,
    sequence: u32,
}

#[derive(Serialize)]
struct SubmissionInputsResponse {
    substrate: String,
    activation: u64,
    network: String,
    submission: u64,
    path: String,
    count: usize,
    inputs: Vec<PersistedInputResponse>,
}

#[derive(Serialize, Clone)]
struct AuthorizationView {
commitment: Option<String>,
activation: Option<u64>,
locked_present: bool,
}
#[derive(Serialize, Clone)]
struct SettlementRequestView {
carried: bool,
authorization: Option<AuthorizationView>,
packet_present: bool,
}
#[derive(Serialize, Clone)]
struct AuthorizedPayloadView {
carried: bool,
request: Option<SettlementRequestView>,
authorization_state: Option<String>,
settlement_state: Option<String>,
}
#[derive(Serialize, Clone)]
struct EventStateView {
dimension: String,
structural_value: String,
retained_mass: String,
activations: u64,
}
#[derive(Serialize, Clone)]
struct EventTransitionView {
tau: String,
delta: String,
gross_work: String,
net_work: String,
mirror_bytes: String,
}
#[derive(Serialize, Clone)]
struct EventHeritageView {
state: EventStateView,
transition: EventTransitionView,
}
#[derive(Serialize, Clone)]
struct PayloadEventView {
record: String,
activation: u64,
scale: String,
runtime: RuntimeResponse,
heritage: EventHeritageView,
depth: DepthResponse,
}
#[derive(Serialize, Clone)]
struct PayloadKindEntry {
kind: String,
network: Option<NetworkOption>,
in_scope: bool,
available: bool,
authorized_payload: Option<AuthorizedPayloadView>,
depth_objects: Vec<DepthObjectResponse>,
depth_path: Option<String>,
depth_record: Option<String>,
}
#[derive(Serialize)]
struct ObservationControlPlane {
process_running: bool,
pid: Option<u32>,
bit_minner_feature: bool,
settlement_payload_carried: bool,
}
#[derive(Serialize)]
struct PayloadBoardResponse {
substrate: String,
activation: u64,
network: Option<String>,
observation: ObservationControlPlane,
commitment: Option<String>,
event: Option<PayloadEventView>,
kinds: Vec<PayloadKindEntry>,
runtime: RuntimeResponse,
message: String,
}
#[derive(Serialize)]
struct BitMinerStartResponse {
substrate: String,
activation: u64,
network: String,
pid: Option<u32>,
already_running: bool,
message: String,
}
#[derive(Serialize)]
struct BitMinerStatusResponse {
substrate: String,
activation: u64,
network: String,
running: bool,
pid: Option<u32>,
path: Option<String>,
event_path: Option<String>,
log_path: String,
clips: Vec<ObservationClipStatus>,
runtime: RuntimeResponse,
#[serde(skip_serializing_if = "Option::is_none")]
error: Option<String>,
}
#[derive(Serialize)]
struct BitMinerStopResponse {
substrate: String,
activation: u64,
network: String,
was_running: bool,
stopped: bool,
pid: Option<u32>,
message: String,
}
#[derive(Serialize)]
struct BitMinerProcessEntry {
    substrate: String,
    activation: u64,
    network: String,
    flow: String,
    running: bool,
    pid: Option<u32>,
}

#[derive(Serialize)]
struct BitMinerProcessListResponse {
substrate: String,
activation: u64,
pipelines: Vec<BitMinerProcessEntry>,
}

#[cfg(feature = "bit-miner")]
#[derive(Serialize)]
struct BitcoinMempoolResponse {
    substrate: String,
    activation: u64,
    network: String,
    flow: String,
    source: &'static str,
    count: usize,
    transactions: Vec<Value>,
    runtime: RuntimeResponse,
}

/* ---------- HTTP / Hyper Response & Body Helpers ---------- */

fn attach_cors(res: &mut HttpResponse) {
    let headers = res.headers_mut();
    headers.insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, HeaderValue::from_static("*"));
    headers.insert(header::ACCESS_CONTROL_ALLOW_METHODS, HeaderValue::from_static("GET, HEAD, POST, PUT, DELETE, OPTIONS"));
    headers.insert(header::ACCESS_CONTROL_ALLOW_HEADERS, HeaderValue::from_static("Accept, Content-Type, Authorization, Cache-Control, Pragma"));
    headers.insert(header::ACCESS_CONTROL_MAX_AGE, HeaderValue::from_static("600"));
}

fn bytes_response(status: StatusCode, content_type: &'static str, body: impl Into<Bytes>) -> HttpResponse {
    let mut res = Response::new(Full::new(body.into()));
    *res.status_mut() = status;
    res.headers_mut().insert(header::CONTENT_TYPE, HeaderValue::from_static(content_type));
    attach_cors(&mut res);
    res
}

fn empty_response(status: StatusCode) -> HttpResponse {
let mut res = Response::new(Full::new(Bytes::new()));
*res.status_mut() = status;
attach_cors(&mut res);
res
}
fn json_response<T: Serialize>(status: StatusCode, value: &T) -> HttpResponse {
match serde_json::to_vec(value) {
Ok(vec) => bytes_response(status, "application/json", vec),
Err(e) => error(StatusCode::INTERNAL_SERVER_ERROR, format!("serialization error: {e}")),
}
}
fn error(status: StatusCode, message: impl Into<String>) -> HttpResponse {
json_response(status, &ApiError { error: message.into() })
}
async fn parse_json_body<T: DeserializeOwned>(req: Request<Incoming>) -> ApiResult<T> {
let collected = req
.into_body()
.collect()
.await
.map_err(|e| error(StatusCode::BAD_REQUEST, format!("unable to read request body: {e}")))?;
serde_json::from_slice(&collected.to_bytes())
.map_err(|e| error(StatusCode::BAD_REQUEST, format!("invalid JSON payload: {e}")))
}
fn parse_u64_param(raw: &str, label: &str) -> ApiResult<u64> {
raw.parse::<u64>()
.map_err(|_| error(StatusCode::BAD_REQUEST, format!("invalid {label}: {raw}")))
}
// ---------- Synchronization & Core Substrate Helpers ----------

static SUBSTRATE_REGISTRY: OnceLock<Mutex<HashMap<String, Arc<Mutex<()>>>>> = OnceLock::new();

fn substrate_lock(name: &str) -> Arc<Mutex<()>> {
    let registry = SUBSTRATE_REGISTRY.get_or_init(|| Mutex::new(HashMap::new()));
    let mut registry = registry.lock().unwrap_or_else(|p| p.into_inner());
    Arc::clone(registry.entry(name.to_string()).or_insert_with(|| Arc::new(Mutex::new(()))))
}

fn guarded<T>(label: &str, operation: impl FnOnce() -> T) -> ApiResult<T> {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(operation)).map_err(|payload| {
        let detail = payload
            .downcast_ref::<&str>()
            .map(|message| message.to_string())
            .or_else(|| payload.downcast_ref::<String>().cloned())
            .unwrap_or_else(|| "unknown failure".to_string());

        error(StatusCode::INTERNAL_SERVER_ERROR, format!("{label} failed in qp_hd: {detail}"))
    })
}

fn read_trim(path: &FsPath) -> Option<String> {
    std::fs::read_to_string(path).ok().map(|value| value.trim().to_string())
}

fn required_file(path: &FsPath) -> ApiResult<String> {
    read_trim(path).ok_or_else(|| {
        error(StatusCode::INTERNAL_SERVER_ERROR, format!("unable to read substrate file: {}", path.display()))
    })
}

fn valid_substrate_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= MAX_SUBSTRATE_NAME_LENGTH
        && name != "."
        && name != ".."
        && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

fn valid_observation_network_id(network: &str) -> bool {
    !network.is_empty()
        && network.len() <= 64
        && network != "."
        && network != ".."
        && network.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

fn is_bitcoin_network_id(network: &str) -> bool {
    let lower = network.trim().to_ascii_lowercase();
    matches!(lower.as_str(), "bitcoin-legacy" | "bitcoin-native-segwit" | "bitcoin" | "btc") || lower.contains("bitcoin")
}
fn parse_bip39_language(value: &str) -> Result<BIP39Language, String> {
match value.trim().to_ascii_lowercase().as_str() {
"english" => Ok(BIP39Language::English),
"chinese_simplified" | "chinese-simplified" => Ok(BIP39Language::ChineseSimplified),
"chinese_traditional" | "chinese-traditional" => Ok(BIP39Language::ChineseTraditional),
"french" => Ok(BIP39Language::French),
"italian" => Ok(BIP39Language::Italian),
"japanese" => Ok(BIP39Language::Japanese),
"korean" => Ok(BIP39Language::Korean),
"spanish" => Ok(BIP39Language::Spanish),
"czech" => Ok(BIP39Language::Czech),
"portuguese" => Ok(BIP39Language::Portuguese),
_ => Err("unsupported BIP39 language".to_string()),
}
}
fn parse_indices(raw: &str) -> Result<[u16; NUM_INDICES], String> {
    let parsed = raw
        .split(',')
        .map(|part| {
            let value = part
                .trim()
                .parse::<u16>()
                .map_err(|_| "indices must contain exactly 12 integers from 0 to 2047".to_string())?;

            if value >= DOMAIN_SIZE {
                return Err("each index must be in the range 0..2048".to_string());
            }

            Ok(value)
        })
        .collect::<Result<Vec<u16>, String>>()?;

    if parsed.len() != NUM_INDICES {
        return Err("indices must contain exactly 12 comma-separated integers".to_string());
    }

    parsed
        .try_into()
        .map_err(|_| "indices must contain exactly 12 comma-separated integers".to_string())
}
fn substrate_json(name: &str) -> ApiResult<SubstrateResponse> {
let path = commands::substrate_root().join(name);
Ok(SubstrateResponse {
namespace: path.display().to_string(),
indices: required_file(&path.join("perm.indices"))?,
entropy: required_file(&path.join("perm.entropy"))?,
dimension: required_file(&path.join("perm.dimension"))?,
commitment: required_file(&path.join("qtm.commitment"))?,
coordinate: required_file(&path.join("qtm.coordinate"))?,
sigma: required_file(&path.join("qtm.sigma"))?,
network: required_file(&path.join("qtm.network"))?,
})
}
fn ensure_existing_substrate(name: &str) -> ApiResult<PathBuf> {
if !valid_substrate_name(name) {
return Err(error(StatusCode::BAD_REQUEST, "invalid substrate name"));
}
let path = commands::substrate_root().join(name);
if !path.is_dir() {
return Err(error(StatusCode::NOT_FOUND, format!("substrate does not exist: {name}")));
}
for filename in SUBSTRATE_FILES {
let file = path.join(filename);
if !file.is_file() {
return Err(error(
StatusCode::CONFLICT,
format!("substrate state is incomplete: missing {}", file.display()),
));
}
}
Ok(path)
}

fn ensure_substrate_namespace(name: &str) -> ApiResult<PathBuf> {
    if !valid_substrate_name(name) {
        return Err(error(StatusCode::BAD_REQUEST, "invalid substrate name"));
    }

    let path = commands::substrate_root().join(name);
    if !path.is_dir() {
        return Err(error(StatusCode::NOT_FOUND, format!("substrate does not exist: {name}")));
    }

    Ok(path)
}

fn list_substrates() -> ApiResult<SubstrateListResponse> {
    let root = commands::substrate_root();
    println!("[substrates] list_start root={}", root.display());

    if !root.exists() {
        eprintln!("[substrates] root_missing path={}", root.display());
        return Ok(SubstrateListResponse { substrates: Vec::new() });
    }

    if !root.is_dir() {
        return Err(error(StatusCode::INTERNAL_SERVER_ERROR,
            format!("substrate root is not a directory: {}", root.display())));
    }

    let entries = std::fs::read_dir(&root).map_err(|e| {
        eprintln!("[substrates] root_read_failed path={} error={}", root.display(), e);
        error(StatusCode::INTERNAL_SERVER_ERROR,
            format!("unable to enumerate substrate root {}: {e}", root.display()))
    })?;

    let mut substrates = Vec::new();

    for entry in entries {
        let entry = match entry {
            Ok(entry) => entry,
            Err(e) => {
                eprintln!("[substrates] entry_read_failed root={} error={}", root.display(), e);
                continue;
            }
        };

        let path = entry.path();
        if !entry.file_type().map(|t| t.is_dir()).unwrap_or(false) {
            continue;
        }

        let name = match entry.file_name().into_string() {
            Ok(name) if valid_substrate_name(&name) => name,
            Ok(name) => {
                eprintln!("[substrates] entry_skipped_invalid_name name={:?}", name);
                continue;
            }
            Err(_) => {
                eprintln!("[substrates] entry_skipped_invalid_utf8 path={}", path.display());
                continue;
            }
        };

        // Lock only this substrate; directory discovery stays concurrent.
        let lock = substrate_lock(&name);
        let _guard = lock.lock().unwrap_or_else(|p| p.into_inner());

        if !path.is_dir() {
            continue;
        }

        let mut invalid = false;
        for filename in SUBSTRATE_FILES {
            let file = path.join(filename);
            match std::fs::metadata(&file) {
                Ok(metadata) if metadata.is_file() && metadata.len() > 0 => {}
                Ok(_) => {
                    eprintln!("[substrates] substrate_skipped_invalid_file name={} file={}",
                        name, file.display());
                    invalid = true;
                    break;
                }
                Err(e) => {
                    eprintln!("[substrates] substrate_skipped_file name={} file={} error={}",
                        name, file.display(), e);
                    invalid = true;
                    break;
                }
            }
        }
        if invalid {
            continue;
        }

        let dimension_path = path.join("perm.dimension");
        let dimension = match std::fs::read_to_string(&dimension_path) {
            Ok(value) if !value.trim().is_empty() => value.trim().to_string(),
            Ok(_) => {
                eprintln!("[substrates] substrate_skipped_empty_dimension name={}", name);
                continue;
            }
            Err(e) => {
                eprintln!("[substrates] dimension_read_failed name={} error={}", name, e);
                continue;
            }
        };

        let activation_path = path.join("activation");
        let activations = match std::fs::read_to_string(&activation_path) {
            Ok(value) if !value.trim().is_empty() => value.trim().to_string(),
            Ok(_) => {
                eprintln!("[substrates] activation_empty name={} default=0", name);
                "0".to_string()
            }
            Err(e) if e.kind() == ErrorKind::NotFound => {
                eprintln!("[substrates] activation_missing name={} default=0", name);
                "0".to_string()
            }
            Err(e) => {
                eprintln!("[substrates] activation_read_failed name={} error={} default=0", name, e);
                "0".to_string()
            }
        };

        println!("[substrates] substrate_loaded name={} dimension={} activations={}",
            name, dimension, activations);

        substrates.push(SubstrateEntry { name, dimension, activations });
    }

    substrates.sort_by(|a, b| a.name.cmp(&b.name));
    println!("[substrates] list_complete root={} loaded={}", root.display(), substrates.len());

    Ok(SubstrateListResponse { substrates })
}

fn network_option(id: &str, name: &str, coin: CoinType, purpose: u64, path: &str) -> NetworkOption {
    NetworkOption {
        id: id.to_string(),
        name: name.to_string(),
        coin: coin.retained_mass() as u64,
        purpose,
        path: path.to_string(),
    }
}

fn registered_networks() -> NetworkListResponse {
    let mut networks = CoinType::all()
        .iter()
        .map(|coin| {
            let id = match coin {
                CoinType::Bitcoin => "bitcoin-legacy",
                CoinType::Ethereum => "ethereum",
                CoinType::Solana => "solana",
                CoinType::Tron => "tron",
            };

            network_option(id, coin.name(), *coin, 44, PathsRegistry::get_path(*coin))
        })
        .collect::<Vec<_>>();

    networks.push(network_option(
        "bitcoin-native-segwit",
        "Bitcoin · Native SegWit (BIP 84)",
        CoinType::Bitcoin,
        84,
        "m/84'/0'/0'/0/0",
    ));

    networks.sort_by(|a, b| a.id.cmp(&b.id));
    NetworkListResponse { networks }
}
fn selected_network(id: &str) -> Option<NetworkOption> {
registered_networks().networks.into_iter().find(|n| n.id == id)
}

#[cfg(feature = "bit-miner")]
type BitBlockResult<T> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

// =============================================================================
// BITCOIN BITBLOCK DELEGATION
//
// qtm-api supplies QTM state and network selection.
// bit_block owns Bitcoin key derivation, scripts and addresses.
// =============================================================================

#[cfg(feature = "bit-miner")]
fn bitblock_registered_path(network: &str) -> ApiResult<String> {
    let selected = selected_network(network).ok_or_else(|| {
        error(StatusCode::BAD_REQUEST, format!("network is not registered: {network}"))
    })?;

    if !is_bitcoin_network_id(network) {
        return Err(error(StatusCode::BAD_REQUEST, format!("network is not a Bitcoin network: {network}")));
    }

    Ok(selected.path)
}

// ---------------------------- EXTENDED KEYS ----------------------------

#[cfg(feature = "bit-miner")]
fn bitblock_qtm_xpriv(coordinate: [u8; 32], commitment: [u8; 32], activation: u64, network: NetworkKind) -> BitBlockResult<Xpriv> {
    bit_block::qtm_xpriv(coordinate, commitment, activation, network)
}

#[cfg(feature = "bit-miner")]
fn bitblock_qtm_master_fingerprint(coordinate: [u8; 32], commitment: [u8; 32], activation: u64, network: NetworkKind) -> BitBlockResult<Fingerprint> {
    bit_block::qtm_master_fingerprint(coordinate, commitment, activation, network)
}

#[cfg(feature = "bit-miner")]
fn bitblock_qtm_master_xpub(coordinate: [u8; 32], commitment: [u8; 32], activation: u64, network: NetworkKind) -> BitBlockResult<Xpub> {
    bit_block::qtm_master_xpub(coordinate, commitment, activation, network)
}

#[cfg(feature = "bit-miner")]
fn bitblock_qtm_master_zpub(coordinate: [u8; 32], commitment: [u8; 32], activation: u64, network: NetworkKind) -> BitBlockResult<String> {
    bit_block::qtm_master_zpub(coordinate, commitment, activation, network)
}

#[cfg(feature = "bit-miner")]
fn bitblock_xpub_to_zpub(xpub: &Xpub) -> String {
    bit_block::xpub_to_zpub(xpub)
}

#[cfg(feature = "bit-miner")]
fn bitblock_qtm_master_keys(coordinate: [u8; 32], commitment: [u8; 32], activation: u64, network: NetworkKind) -> BitBlockResult<QtmMasterKeys> {
    bit_block::qtm_master_keys(coordinate, commitment, activation, network)
}

// ------------------------ PATH AND CHILD DERIVATION ------------------------

#[cfg(feature = "bit-miner")]
fn bitblock_bip32_path_depth(path: &DerivationPath) -> usize {
    bit_block::bip32_path_depth(path)
}

#[cfg(feature = "bit-miner")]
fn bitblock_qtm_path_depth(activation: u64, path: &DerivationPath) -> BitBlockResult<u8> {
    bit_block::qtm_path_depth(activation, path)
}

#[cfg(feature = "bit-miner")]
fn bitblock_derive_qtm_child(coordinate: [u8; 32], commitment: [u8; 32], activation: u64, path: &str, network: NetworkKind) -> BitBlockResult<[u8; 32]> {
    bit_block::derive_qtm_child(coordinate, commitment, activation, path, network)
}

// ------------------------------ PUBLIC KEY ------------------------------

#[cfg(feature = "bit-miner")]
fn bitblock_derive_public_key(private_key: [u8; 32]) -> BitBlockResult<(PublicKey, WPubkeyHash)> {
    bit_block::derive_public_key(private_key)
}

// ----------------------------- SCRIPT PUBKEY -----------------------------

#[cfg(feature = "bit-miner")]
fn bitblock_p2pkh_script(private_key: [u8; 32]) -> BitBlockResult<ScriptBuf> {
    bit_block::p2pkh_script(private_key)
}

#[cfg(feature = "bit-miner")]
fn bitblock_p2wpkh_script(private_key: [u8; 32]) -> BitBlockResult<ScriptBuf> {
    bit_block::p2wpkh_script(private_key)
}

#[cfg(feature = "bit-miner")]
fn bitblock_taproot_script(private_key: [u8; 32]) -> BitBlockResult<ScriptBuf> {
    bit_block::taproot_script(private_key)
}

#[cfg(feature = "bit-miner")]
fn bitblock_derive_script_pubkey(private_key: [u8; 32]) -> BitBlockResult<ScriptBuf> {
    bit_block::derive_script_pubkey(private_key)
}

// -------------------------------- WITNESS --------------------------------

#[cfg(feature = "bit-miner")]
fn bitblock_derive_p2wpkh_witness(private_key: [u8; 32]) -> BitBlockResult<Witness> {
    bit_block::derive_p2wpkh_witness(private_key)
}

// ------------------------------- ADDRESSES -------------------------------

#[cfg(feature = "bit-miner")]
fn bitblock_p2pkh_address(private_key: [u8; 32]) -> BitBlockResult<BitcoinAddress> {
    bit_block::p2pkh_address(private_key)
}

#[cfg(feature = "bit-miner")]
fn bitblock_p2wpkh_address(private_key: [u8; 32]) -> BitBlockResult<BitcoinAddress> {
    bit_block::p2wpkh_address(private_key)
}

#[cfg(feature = "bit-miner")]
fn bitblock_qtm_bip44_address(coordinate: [u8; 32], commitment: [u8; 32], activation: u64, path: &str) -> BitBlockResult<BitcoinAddress> {
    bit_block::qtm_bip44_address(coordinate, commitment, activation, path)
}

#[cfg(feature = "bit-miner")]
fn bitblock_qtm_bip84_address(coordinate: [u8; 32], commitment: [u8; 32], activation: u64, path: &str) -> BitBlockResult<BitcoinAddress> {
    bit_block::qtm_bip84_address(coordinate, commitment, activation, path)
}

// =============================================================================
// SUBMISSION-SCOPED DERIVATION
//
// Each ordinal is a submission identifier. Derived values are persisted under
// {substrate}/activations/{activation}/event/{submission}/ and never use the
// current substrate activation or the latest wallet state.
// =============================================================================


#[cfg(feature = "bit-miner")]
fn authorization_state_name(state: AuthorizationState) -> &'static str {
    match state {
        AuthorizationState::Unauthorized => "unauthorized",
        AuthorizationState::Authorized => "authorized",
        AuthorizationState::Spent => "spent",
        AuthorizationState::Invalidated => "invalidated",
    }
}

#[cfg(feature = "bit-miner")]
fn settlement_state_name(state: SettlementState) -> &'static str {
    match state {
        SettlementState::Pending => "pending",
        SettlementState::Success => "success",
        SettlementState::Failed => "failed",
    }
}

#[cfg(feature = "bit-miner")]
fn persist_authorization(
    directory: &FsPath,
    authorization: &Authorization,
    authorization_state: AuthorizationState,
    settlement_state: SettlementState,
) -> ApiResult<()> {
    std::fs::create_dir_all(directory).map_err(|e| {
        error(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("unable to create authorization directory: {e}"),
        )
    })?;

    let values = [
        ("commitment", hex::encode(authorization.commitment)),
        ("activation", authorization.activation.to_string()),
        ("dimension", authorization.locked.dimension.to_string()),
        (
            "structural_value",
            authorization.locked.structural_value.to_string(),
        ),
        (
            "state",
            authorization_state_name(authorization_state).to_string(),
        ),
        (
            "settlement.state",
            settlement_state_name(settlement_state).to_string(),
        ),
    ];

    for (filename, value) in values {
        write_atomic(&directory.join(filename), value.as_bytes())?;
    }
    Ok(())
}





#[cfg(feature = "bit-miner")]
fn authorization_directory(
    name: &str,
    activation: u64,
    network: &str,
) -> PathBuf {
    commands::substrate_root()
        .join(name)
        .join("activations")
        .join(activation.to_string())
        .join(network)
        .join("authorization")
}


#[cfg(feature = "bit-miner")]
fn persisted_transit_networks(
    name: &str,
    activation: u64,
) -> Vec<String> {
    let Some(record_path) =
        commands::event_path_at_activation(name, activation)
    else {
        return Vec::new();
    };

    let registered = registered_networks()
        .networks
        .into_iter()
        .map(|network| network.id)
        .collect::<std::collections::HashSet<_>>();

    let Ok(entries) = std::fs::read_dir(&record_path) else {
        return Vec::new();
    };

    let mut networks = entries
        .filter_map(Result::ok)
        .filter_map(|entry| {
            let path = entry.path();

            if !path.is_dir() {
                return None;
            }

            let network = entry
                .file_name()
                .to_string_lossy()
                .to_string();

            if !valid_observation_network_id(&network)
                || !registered.contains(&network)
            {
                return None;
            }

            // Transit persists the selected network here:
            // event_<activation>_<dimension>/<network>/payload/
            let payload = path.join("payload");

            if !payload.is_dir()
                || !payload.join("depth.path").is_file()
                || !payload.join("depth.objects").is_file()
            {
                return None;
            }

            Some(network)
        })
        .collect::<Vec<_>>();

    networks.sort();
    networks.dedup();
    networks
}


#[cfg(feature = "bit-miner")]
async fn derive_network_data(
    name: &str,
    activation: u64,
) -> ApiResult<(qp_hd::PersistedEvent, Vec<String>)> {
    ensure_substrate_namespace(name)?;

    let event = match guarded(
        "persisted event lookup",
        || commands::load_event_at_activation(name, activation),
    ) {
        Ok(event) => event,
        Err(e) => return Err(e),
    };

    let depth = match &event {
        qp_hd::PersistedEvent::Transit(event) => &event.depth,
        qp_hd::PersistedEvent::Exile(event) => &event.depth,
    };

    let objects = depth
        .objects()
        .map(|(_, identifier, retain)| {
            (identifier.to_string(), retain.mass)
        })
        .collect::<Vec<_>>();

    let mass = |identifier: &str| -> Option<u128> {
        objects
            .iter()
            .find(|(id, _)| id == identifier)
            .map(|(_, mass)| *mass)
    };

    let networks = match &event {
        qp_hd::PersistedEvent::Transit(_) => {
            // Transit network identity is authoritative in the
            // network-specific payload persistence.
            persisted_transit_networks(name, activation)
        }

        qp_hd::PersistedEvent::Exile(_) => {
            // QTM exile removes the original transit record directory.
            // Recovery from retained coordinates is safe only when
            // purpose + coin uniquely identify a registered network.
            match (mass("purpose"), mass("coin")) {
                (Some(purpose_mass), Some(coin_mass)) => {
                    let purpose =
                        purpose_mass.saturating_sub(HARDENED_OFFSET);

                    let coin =
                        coin_mass.saturating_sub(HARDENED_OFFSET);

                    let matches = registered_networks()
                        .networks
                        .into_iter()
                        .filter(|network| {
                            network.purpose as u128 == purpose
                                && network.coin as u128 == coin
                        })
                        .map(|network| network.id)
                        .collect::<Vec<_>>();

                    if matches.len() == 1 {
                        matches
                    } else {
                        Vec::new()
                    }
                }

                _ => Vec::new(),
            }
        }
    };

    Ok((event, networks))
}


#[cfg(feature = "bit-miner")]
async fn handle_get_activation_networks(
    name: String,
    activation: u64,
) -> HttpResponse {
    match derive_network_data(&name, activation).await {
        Ok((event, networks)) => {
            let (dimension, retained_mass, delta) = match &event {
                qp_hd::PersistedEvent::Transit(event) => (
                    event.heritage.state.dimension().to_string(),
                    event.heritage.state.retained_mass().to_string(),
                    event.heritage.transition.delta.to_string(),
                ),
                qp_hd::PersistedEvent::Exile(event) => (
                    event.heritage.state.dimension().to_string(),
                    event.heritage.state.retained_mass().to_string(),
                    event.heritage.transition.delta.to_string(),
                ),
            };

            json_response(
                StatusCode::OK,
                &serde_json::json!({
                    "substrate": name,
                    "activation": activation,
                    "networks": networks,
                    "event": {
                        "dimension": dimension,
                        "retained_mass": retained_mass,
                        "delta": delta,
                    },
                }),
            )
        }
        Err(e) => e,
    }
}

#[cfg(feature = "bit-miner")]
async fn handle_derive_submission(
    name: String,
    network: String,
    event: &qp_hd::PersistedEvent,
) -> HttpResponse {
    const FIELDS: [&str; 6] = [
        "fingerprint",
        "scriptpubkey",
        "xpriv",
        "xpub",
        "zpub",
        "address",
    ];

    if !valid_observation_network_id(&network) {
    return error(
        StatusCode::BAD_REQUEST,
        format!("invalid network identifier: {network:?}"),
    );
   }
    let Some(network_option) = selected_network(&network) else {
        return error(
            StatusCode::BAD_REQUEST,
            format!("network is not registered: {network}"),
        );
    };

    if !is_bitcoin_network_id(&network) {
        return error(
            StatusCode::BAD_REQUEST,
            format!("network is not a Bitcoin network: {network}"),
        );
    }

    if network_option.purpose != 44 && network_option.purpose != 84 {
        return error(
            StatusCode::BAD_REQUEST,
            format!(
                "unsupported Bitcoin script purpose: {}",
                network_option.purpose
            ),
        );
    }

    let (coordinate, commitment, activation) = match event {
        qp_hd::PersistedEvent::Transit(event) => (
            event.qtm.coordinate,
            event.qtm.commitment,
            event.heritage.state.activations(),
        ),
        qp_hd::PersistedEvent::Exile(event) => (
            event.qtm.coordinate,
            event.qtm.commitment,
            event.heritage.state.activations(),
        ),
    };

    let directory = commands::substrate_root()
        .join(&name)
        .join("activations")
        .join(activation.to_string())
        .join(&network);

    if let Err(e) = std::fs::create_dir_all(&directory) {
        return error(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!(
                "unable to prepare activation network directory: {e}"
            ),
        );
    }

    let keys = match bitblock_qtm_master_keys(
        coordinate,
        commitment,
        activation,
        NetworkKind::Main,
    ) {
        Ok(keys) => keys,
        Err(e) => {
            return error(
                StatusCode::UNPROCESSABLE_ENTITY,
                format!("extended-key derivation failed: {e}"),
            );
        }
    };

    let private_key = match bitblock_derive_qtm_child(
        coordinate,
        commitment,
        activation,
        &network_option.path,
        NetworkKind::Main,
    ) {
        Ok(key) => key,
        Err(e) => {
            return error(
                StatusCode::UNPROCESSABLE_ENTITY,
                format!("activation child derivation failed: {e}"),
            );
        }
    };

    let script = match network_option.purpose {
        44 => bitblock_p2pkh_script(private_key),
        84 => bitblock_p2wpkh_script(private_key),
        _ => unreachable!(),
    };

    let script = match script {
        Ok(script) => script,
        Err(e) => {
            return error(
                StatusCode::UNPROCESSABLE_ENTITY,
                format!("scriptPubKey derivation failed: {e}"),
            );
        }
    };

    let address = match network_option.purpose {
        44 => bitblock_qtm_bip44_address(
            coordinate,
            commitment,
            activation,
            &network_option.path,
        ),
        84 => bitblock_qtm_bip84_address(
            coordinate,
            commitment,
            activation,
            &network_option.path,
        ),
        _ => unreachable!(),
    };

    let address = match address {
        Ok(address) => address.to_string(),
        Err(e) => {
            return error(
                StatusCode::UNPROCESSABLE_ENTITY,
                format!("address derivation failed: {e}"),
            );
        }
    };

    let values = [
        ("fingerprint", keys.fingerprint.to_string()),
        ("scriptpubkey", hex::encode(script.as_bytes())),
        ("xpriv", keys.xpriv.clone()),
        ("xpub", keys.xpub.clone()),
        ("zpub", keys.zpub.clone()),
        ("address", address),
    ];

    for (field, value) in &values {
        if let Err(e) = write_atomic(
            &directory.join(field),
            value.as_bytes(),
        ) {
            return e;
        }
    }

    let response = json!({
        "substrate": name,
        "activation": activation,
        "network": network,
        "derivation_path": network_option.path,
        "directory": directory.display().to_string(),
        "fields": FIELDS,
        "fingerprint": values[0].1,
        "scriptpubkey": values[1].1,
        "xpriv": values[2].1,
        "xpub": values[3].1,
        "zpub": values[4].1,
        "address": values[5].1,
    });

    json_response(StatusCode::OK, &response)
}


#[cfg(feature = "bit-miner")]
fn handle_get_submission_value(
    name: String,
    activation: u64,
    network: String,
    field: String,
) -> HttpResponse {
    const FIELDS: [&str; 6] = [
        "fingerprint",
        "scriptpubkey",
        "xpriv",
        "xpub",
        "zpub",
        "address",
    ];

    if activation == 0 {
        return error(
            StatusCode::BAD_REQUEST,
            "activation must be greater than zero",
        );
    }

    if !FIELDS.contains(&field.as_str()) {
        return error(
            StatusCode::BAD_REQUEST,
            format!("unsupported activation network value: {field}"),
        );
    }

    if !valid_observation_network_id(&network) {
        return error(
            StatusCode::BAD_REQUEST,
            "invalid network identifier",
        );
    }

    let network_option = match selected_network(&network) {
        Some(network) => network,
        None => {
            return error(
                StatusCode::BAD_REQUEST,
                format!("network is not registered: {network}"),
            );
        }
    };

    if !is_bitcoin_network_id(&network) {
        return error(
            StatusCode::BAD_REQUEST,
            format!("network is not a Bitcoin network: {network}"),
        );
    }

    if network_option.purpose != 44 && network_option.purpose != 84 {
        return error(
            StatusCode::BAD_REQUEST,
            format!(
                "unsupported Bitcoin script purpose: {}",
                network_option.purpose
            ),
        );
    }

    let lock = substrate_lock(&name);
    let _guard = lock.lock().unwrap_or_else(|p| p.into_inner());

    if let Err(e) = ensure_existing_substrate(&name) {
        return e;
    }

    let directory = commands::substrate_root()
        .join(&name)
        .join("activations")
        .join(activation.to_string())
        .join(&network);

    if !directory.is_dir() {
        return error(
            StatusCode::NOT_FOUND,
            format!(
                "activation network directory does not exist: activation={} network={}",
                activation, network
            ),
        );
    }

    let value = match read_trim(&directory.join(&field)) {
        Some(value) if !value.is_empty() => value,
        _ => {
            return error(
                StatusCode::NOT_FOUND,
                format!(
                    "activation network value has not been derived: {}",
                    field
                ),
            );
        }
    };

    let mut response = bytes_response(
        StatusCode::OK,
        "text/plain; charset=utf-8",
        value,
    );

    response.headers_mut().insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("no-store, no-cache, must-revalidate"),
    );
    response.headers_mut().insert(
        header::PRAGMA,
        HeaderValue::from_static("no-cache"),
    );

    response
}


/// GET /wallets/:name/activations/:act/networks/:net/wirepackets/:submission/inputs
#[cfg(feature = "bit-miner")]
fn handle_get_submission_inputs(
    name: String,
    activation: u64,
    network: String,
    submission: u64,
) -> HttpResponse {
    if !valid_substrate_name(&name) {
        return error(
            StatusCode::BAD_REQUEST,
            "invalid substrate name",
        );
    }

    if !valid_observation_network_id(&network) {
        return error(
            StatusCode::BAD_REQUEST,
            "invalid network identifier",
        );
    }

    if submission == 0 {
        return error(
            StatusCode::BAD_REQUEST,
            "submission must be greater than zero",
        );
    }

    let lock = substrate_lock(&name);
    let _guard = lock.lock().unwrap_or_else(|p| p.into_inner());

    if let Err(e) = ensure_existing_substrate(&name) {
        return e;
    }

    // Resolve the authoritative persisted WirePackets submission directory.
    let submission_path = commands::wirepackets_path(
        &name,
        activation,
        &network,
        submission,
    );

    // Resolve the serialized WirePackets file inside the submission.
    let packet_file = commands::wirepackets_file_path(
        &name,
        activation,
        &network,
        submission,
    );

    if !submission_path.is_dir() || !packet_file.is_file() {
        return error(
            StatusCode::NOT_FOUND,
            format!(
                "WirePackets submission does not exist: activation={} network={} submission={}",
                activation,
                network,
                submission,
            ),
        );
    }

    // Load input records from the canonical QP-HD filesystem store.
    let persisted_inputs = match commands::load_input(
        &name,
        activation,
        &network,
        submission,
    ) {
        Ok(inputs) => inputs,
        Err(e) => {
            return error(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!(
                    "unable to load persisted submission inputs: \
                     activation={} network={} submission={}: {}",
                    activation,
                    network,
                    submission,
                    e,
                ),
            );
        }
    };

    let inputs = persisted_inputs
        .into_iter()
        .map(|input| PersistedInputResponse {
            input_index: input.input_index,
            previous_output_txid: input.previous_output_txid,
            previous_output_vout: input.previous_output_vout,
            value: input.value,
            script_sig: hex::encode(input.script_sig),
            witness: input
                .witness
                .into_iter()
                .map(hex::encode)
                .collect(),
            sequence: input.sequence,
        })
        .collect::<Vec<_>>();

    let count = inputs.len();

    json_response(
        StatusCode::OK,
        &SubmissionInputsResponse {
            substrate: name,
            activation,
            network,
            submission,
            path: submission_path
                .join("inputs")
                .display()
                .to_string(),
            count,
            inputs,
        },
    )
}


/// GET /wallets/:name/activations/:act/networks/:net/wirepackets/:submission/psbt
#[cfg(feature = "bit-miner")]
fn handle_get_submission_psbt(
    name: String,
    activation: u64,
    network: String,
    submission: u64,
) -> HttpResponse {
    if !valid_substrate_name(&name) {
        return error(StatusCode::BAD_REQUEST, "invalid substrate name");
    }

    if !valid_observation_network_id(&network) {
        return error(StatusCode::BAD_REQUEST, "invalid network identifier");
    }

    let lock = substrate_lock(&name);
    let _guard = lock.lock().unwrap_or_else(|p| p.into_inner());

    if let Err(e) = ensure_existing_substrate(&name) {
        return e;
    }

    let submission_path =
        commands::wirepackets_path(&name, activation, &network, submission);
    let psbt_path =
        commands::psbt_file_path(&name, activation, &network, submission);

    if !submission_path.is_dir() || !psbt_path.is_file() {
        return error(
            StatusCode::NOT_FOUND,
            format!(
                "PSBT submission does not exist: activation={} network={} submission={}",
                activation, network, submission,
            ),
        );
    }

    let psbt = match commands::load_psbt(
        &name,
        activation,
        &network,
        submission,
    ) {
        Ok(bytes) => bytes,
        Err(e) => {
            return error(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!(
                    "unable to load persisted PSBT: activation={} network={} submission={}: {}",
                    activation, network, submission, e,
                ),
            );
        }
    };

    let mut response = bytes_response(
        StatusCode::OK,
        "application/octet-stream",
        psbt,
    );

    response.headers_mut().insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("no-store, no-cache, must-revalidate"),
    );
    response.headers_mut().insert(
        header::PRAGMA,
        HeaderValue::from_static("no-cache"),
    );

    response
}

#[cfg(feature = "bit-miner")]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[repr(u32)]
#[serde(rename_all = "snake_case")]
pub enum SighashType {
    Default = SIGHASH_DEFAULT,
    All = SIGHASH_ALL,
    None = SIGHASH_NONE,
    Single = SIGHASH_SINGLE,

    AllAnyoneCanPay = SIGHASH_ALL | SIGHASH_ANYONECANPAY,
    NoneAnyoneCanPay = SIGHASH_NONE | SIGHASH_ANYONECANPAY,
    SingleAnyoneCanPay = SIGHASH_SINGLE | SIGHASH_ANYONECANPAY,
}

#[cfg(feature = "bit-miner")]
impl SighashType {
    pub const fn value(self) -> u32 {
        self as u32
    }

    pub const fn options() -> [SighashTypeOption; 7] {
        [
            SighashTypeOption {
                name: "SIGHASH_DEFAULT",
                value: SIGHASH_DEFAULT,
                label: "Default",
                description: "Taproot only. Equivalent to SIGHASH_ALL.",
                taproot_only: true,
            },
            SighashTypeOption {
                name: "SIGHASH_ALL",
                value: SIGHASH_ALL,
                label: "All",
                description: "Signs all inputs and all outputs.",
                taproot_only: false,
            },
            SighashTypeOption {
                name: "SIGHASH_NONE",
                value: SIGHASH_NONE,
                label: "None",
                description: "Signs all inputs but no outputs.",
                taproot_only: false,
            },
            SighashTypeOption {
                name: "SIGHASH_SINGLE",
                value: SIGHASH_SINGLE,
                label: "Single",
                description: "Signs the corresponding output.",
                taproot_only: false,
            },
            SighashTypeOption {
                name: "SIGHASH_ALL|SIGHASH_ANYONECANPAY",
                value: SIGHASH_ALL | SIGHASH_ANYONECANPAY,
                label: "All + Anyone Can Pay",
                description: "Signs all outputs and only the current input.",
                taproot_only: false,
            },
            SighashTypeOption {
                name: "SIGHASH_NONE|SIGHASH_ANYONECANPAY",
                value: SIGHASH_NONE | SIGHASH_ANYONECANPAY,
                label: "None + Anyone Can Pay",
                description: "Signs only the current input and no outputs.",
                taproot_only: false,
            },
            SighashTypeOption {
                name: "SIGHASH_SINGLE|SIGHASH_ANYONECANPAY",
                value: SIGHASH_SINGLE | SIGHASH_ANYONECANPAY,
                label: "Single + Anyone Can Pay",
                description: "Signs only the current input and its corresponding output.",
                taproot_only: false,
            },
        ]
    }
}

#[cfg(feature = "bit-miner")]
#[derive(Debug, Clone, Copy, Serialize)]
pub struct SighashTypeOption {
    pub name: &'static str,
    pub value: u32,
    pub label: &'static str,
    pub description: &'static str,
    pub taproot_only: bool,
}


#[cfg(feature = "bit-miner")]
async fn handle_get_sighash_types(
    name: String,
    activation: u64,
    network: String,
    flow: String,
    submission: u64,
) -> HttpResponse {
    if let Err(response) = validate_bitminer_scope(&name, &network) {
        return response;
    }

    if activation == 0 || activation > u8::MAX as u64 {
        return error(StatusCode::BAD_REQUEST, "invalid activation");
    }

    if submission == 0 {
        return error(
            StatusCode::BAD_REQUEST,
            "submission must be greater than zero",
        );
    }

    if let Err(response) = ensure_existing_substrate(&name) {
        return response;
    }

    // 1. Resolve the authoritative runtime flow.

    let lookup_flow = match parse_bit_miner_flow(&flow) {
        Ok(flow) => flow,
        Err(message) => {
            return error(StatusCode::BAD_REQUEST, message);
        }
    };

    let lookup_flow_key = match lookup_flow {
        Flow::Receive => "receive".to_owned(),
        Flow::Change(delta) => format!("change:{delta}"),
    };

    let runtime_key = bitminer_key(
        &name,
        activation,
        &network,
        &lookup_flow_key,
    );

    let captured_flow = {
        let runtimes = bit_miner_processes().lock().await;

        match runtimes.get(&runtime_key) {
            Some(runtime) => runtime.captured_flow,
            None => {
                return error(
                    StatusCode::NOT_FOUND,
                    format!(
                        "Bitcoin runtime not found: substrate={} activation={} network={} flow={}",
                        name,
                        activation,
                        network,
                        flow,
                    ),
                );
            }
        }
    };

    let canonical_flow = match captured_flow.into_flow() {
        Flow::Receive => "receive".to_owned(),
        Flow::Change(delta) => format!("change:{delta}"),
    };

    // 2. Load the persisted PSBT from the selected submission.
    //
    // Release the synchronous substrate lock before awaiting
    // the EventBlock mutex.

    let psbt_bytes = {
        let lock = substrate_lock(&name);
        let _guard = lock.lock().unwrap_or_else(|p| p.into_inner());

        match commands::load_psbt(
            &name,
            activation,
            &network,
            submission,
        ) {
            Ok(bytes) => bytes,
            Err(e) => {
                return error(
                    StatusCode::NOT_FOUND,
                    format!("persisted PSBT not found: {e}"),
                );
            }
        }
    };

    let psbt = match Psbt::deserialize(&psbt_bytes) {
        Ok(psbt) => psbt,
        Err(e) => {
            return error(
                StatusCode::BAD_REQUEST,
                format!("invalid persisted PSBT: {e}"),
            );
        }
    };

    let txid = psbt.unsigned_tx.compute_txid();

    // 3. Resolve the selected runtime's EventBlock.
    //
    // The miner mempool belongs to this EventBlock. Do not use
    // the independently retained payload mempool snapshot.

    let event_block = match get_bitcoin_event_block(
        &name,
        activation,
        &network,
        &canonical_flow,
    )
    .await
    {
        Some(event_block) => event_block,
        None => {
            return error(
                StatusCode::NOT_FOUND,
                format!(
                    "Bitcoin EventBlock not found: substrate={} activation={} network={} flow={}",
                    name,
                    activation,
                    network,
                    canonical_flow,
                ),
            );
        }
    };

    // 4. Find the PSBT transaction in the live EventBlock mempool.

    let entry = {
        let event_block = event_block.lock().await;
        let pipeline = event_block.pipeline();

        if pipeline.activation() != activation
            || pipeline.network() != network
        {
            return error(
                StatusCode::CONFLICT,
                "selected Bitcoin EventBlock scope does not match the request",
            );
        }

        match payload::find_bitcoin_transaction(
            pipeline.miner().mempool(),
            &txid.to_string(),
        ) {
            Some(entry) => entry,
            None => {
                return error(
                    StatusCode::NOT_FOUND,
                    format!(
                        "transaction not found in Bitcoin EventBlock mempool: txid={} flow={}",
                        txid,
                        canonical_flow,
                    ),
                );
            }
        }
    };

    // 5. Validate the PSBT against the authoritative mempool entry.

    let input_count = entry.transaction.input.len();

    if input_count == 0
        || input_count != psbt.inputs.len()
        || input_count != entry.payload.input_count()
        || entry.transaction.compute_txid() != txid
    {
        return error(
            StatusCode::BAD_REQUEST,
            "transaction, PSBT, and BitcoinPayload input counts or transaction IDs do not match",
        );
    }

    // 6. Build SIGHASH options independently for every BitcoinInput.

    let mut inputs = Vec::with_capacity(input_count);

    for index in 0..input_count {
        let bitcoin_input = match entry.payload.input_at(index) {
            Some(input) => input,
            None => {
                return error(
                    StatusCode::BAD_REQUEST,
                    format!("BitcoinPayload is missing input {}", index),
                );
            }
        };

        let input_index = bitcoin_input.persisted.input_index;

        if input_index != index {
            return error(
                StatusCode::BAD_REQUEST,
                format!(
                    "BitcoinPayload input index mismatch: expected={} actual={}",
                    index,
                    input_index,
                ),
            );
        }

        // The previous-output script is authoritative.
        let taproot = bitcoin_input
            .previous_output_script_pubkey
            .is_p2tr();

        // SIGHASH_DEFAULT is only available for Taproot.
        let options: Vec<SighashTypeOption> =
            SighashType::options()
                .into_iter()
                .filter(|option| {
                    !option.taproot_only || taproot
                })
                .collect();

        // Recommended script-aware default.
        let suggested_value = if taproot {
            SIGHASH_DEFAULT
        } else {
            SIGHASH_ALL
        };

        let suggested = options
            .iter()
            .find(|option| option.value == suggested_value)
            .copied();

        inputs.push(json!({
            "input_index": input_index,
            "taproot": taproot,
            "suggested": suggested,
            "options": options,
        }));
    }

    json_response(
        StatusCode::OK,
        &json!({
            "substrate": name,
            "activation": activation,
            "network": network,
            "submission": submission,
            "flow": canonical_flow,
            "inputs": inputs,
        }),
    )
}


#[derive(Debug, Clone, Deserialize)]
pub struct SigStructPerInputKey {
    pub input_index: usize,
    /// Explicit 32-byte raw secret key; QTM coordinates are never used.
    pub private_key: [u8; 32],
    /// Optional per-input sighash override.
    /// Defaults to SIGHASH_ALL (ideal for the 1-input ↔ 1-key unit).
    pub sighash_type: Option<u32>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct SignTransactionRequest {
    pub keys: Vec<SigStructPerInputKey>,
}


/// GET /wallets/:name/activations/:act/networks/:net/wirepackets/:submission/transaction
#[cfg(feature = "bit-miner")]
fn handle_get_signed_bitcoin_transaction(
    name: String,
    activation: u64,
    network: String,
    submission: u64,
) -> HttpResponse {
    if !valid_substrate_name(&name) {
        return error(StatusCode::BAD_REQUEST, "invalid substrate name");
    }

    if !valid_observation_network_id(&network)
        || !is_bitcoin_network_id(&network)
    {
        return error(StatusCode::BAD_REQUEST, "invalid Bitcoin network");
    }

    let lock = substrate_lock(&name);
    let _guard = lock.lock().unwrap_or_else(|p| p.into_inner());

    if let Err(e) = ensure_existing_substrate(&name) {
        return e;
    }

    let transaction = match commands::load_signed_bitcoin_transaction(
        &name,
        activation,
        &network,
        submission,
    ) {
        Ok(bytes) => bytes,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            return error(
                StatusCode::NOT_FOUND,
                format!(
                    "signed Bitcoin transaction not found: activation={} network={} submission={}",
                    activation, network, submission,
                ),
            );
        }
        Err(e) => {
            return error(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("unable to load signed Bitcoin transaction: {e}"),
            );
        }
    };

    let mut response = bytes_response(
        StatusCode::OK,
        "application/octet-stream",
        transaction,
    );

    response.headers_mut().insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("no-store, no-cache, must-revalidate"),
    );
    response.headers_mut().insert(
        header::PRAGMA,
        HeaderValue::from_static("no-cache"),
    );

    response
}



#[cfg(feature = "bit-miner")]
fn handle_transaction_input_sign(
    transaction: &mut bitcoin::Transaction,
    input_index: usize,
    prevouts: &[TxOut],
    prevout: &TxOut,
    private_key: &SecretKey,
    sighash_type: u32,
) -> Result<(), String> {
    use bit_miner::spend::{
        sign_input,
        InputSignContext,
    };

    if input_index >= transaction.input.len() {
        return Err(format!(
            "input index {} is out of range",
            input_index,
        ));
    }

    if prevouts.len() != transaction.input.len() {
        return Err(format!(
            "prevout count mismatch: expected {}, received {}",
            transaction.input.len(),
            prevouts.len(),
        ));
    }

    // Delegate all script dispatch and signing to bit-miner.
    let signed = {
        let mut context = InputSignContext {
            transaction,
            input_index,
            prevout,
            prevouts: Some(prevouts),
            private_key,
            sighash_type,
            redeem_script: None,
            witness_script: None,
            taproot_merkle_root: None,
        };

        sign_input(&mut context)
    }
    .map_err(|e| {
        format!(
            "input {} signing failed: {}",
            input_index,
            e,
        )
    })?;

    let txin = &mut transaction.input[input_index];

    txin.script_sig = signed.script_sig;
    txin.witness = signed.witness;

    Ok(())
}

#[cfg(feature = "bit-miner")]
async fn handle_transaction_sign(
    name: String,
    activation: u64,
    network: String,
    flow: String,
    submission: u64,
    request: SignTransactionRequest,
) -> HttpResponse {
    // 0. Validate scope.

    if let Err(response) = validate_bitminer_scope(&name, &network) {
        return response;
    }

    if activation == 0 || activation > u8::MAX as u64 {
        return error(StatusCode::BAD_REQUEST, "invalid activation");
    }

    if let Err(response) = ensure_existing_substrate(&name) {
        return response;
    }

    // 1. Resolve the authoritative runtime flow.

    let lookup_flow = match parse_bit_miner_flow(&flow) {
        Ok(flow) => flow,
        Err(message) => {
            return error(StatusCode::BAD_REQUEST, message);
        }
    };

    let lookup_flow_key = match lookup_flow {
        Flow::Receive => "receive".to_owned(),
        Flow::Change(delta) => format!("change:{delta}"),
    };

    let runtime_key = bitminer_key(
        &name,
        activation,
        &network,
        &lookup_flow_key,
    );

    let captured_flow = {
        let runtimes = bit_miner_processes().lock().await;

        match runtimes.get(&runtime_key) {
            Some(runtime) => runtime.captured_flow,
            None => {
                return error(
                    StatusCode::NOT_FOUND,
                    format!(
                        "Bitcoin runtime not found: substrate={} activation={} network={} flow={}",
                        name,
                        activation,
                        network,
                        flow,
                    ),
                );
            }
        }
    };

    let canonical_flow = match captured_flow.into_flow() {
        Flow::Receive => "receive".to_owned(),
        Flow::Change(delta) => format!("change:{delta}"),
    };

    // 2. Serialize substrate persistence operations.
    //
    // No await is performed while this synchronous lock is held.

    let lock = substrate_lock(&name);
    let _guard = lock.lock().unwrap_or_else(|p| p.into_inner());

    // 3. Load persisted PSBT.

    let psbt_bytes = match commands::load_psbt(
        &name,
        activation,
        &network,
        submission,
    ) {
        Ok(bytes) => bytes,
        Err(e) => {
            return error(
                StatusCode::NOT_FOUND,
                format!("persisted PSBT not found: {e}"),
            );
        }
    };

    let mut psbt = match Psbt::deserialize(&psbt_bytes) {
        Ok(psbt) => psbt,
        Err(e) => {
            return error(
                StatusCode::BAD_REQUEST,
                format!("invalid persisted PSBT: {e}"),
            );
        }
    };

    let txid = psbt.unsigned_tx.compute_txid();

    // 4. Resolve the transaction using the captured flow.

    let entry = match payload::load_bitcoin_transaction(
        &name,
        activation,
        &network,
        &canonical_flow,
        &txid.to_string(),
    ) {
        Some(entry) => entry,
        None => {
            return error(
                StatusCode::NOT_FOUND,
                format!(
                    "transaction not found in Bitcoin mempool: txid={} flow={}",
                    txid,
                    canonical_flow,
                ),
            );
        }
    };

    let mut transaction = entry.transaction;

    let input_count = transaction.input.len();

    if input_count == 0
        || input_count != psbt.inputs.len()
        || input_count != entry.payload.input_count()
    {
        return error(
            StatusCode::BAD_REQUEST,
            "transaction, PSBT, and BitcoinPayload input counts do not match",
        );
    }

    if transaction.compute_txid() != txid {
        return error(
            StatusCode::BAD_REQUEST,
            "mempool transaction does not match persisted PSBT",
        );
    }

    // 5. Load persisted inputs once.
    //
    // Submission 0 uses finalized BitcoinPayload inputs directly.

    let persisted_inputs = if submission == 0 {
        Vec::new()
    } else {
        match commands::load_input(
            &name,
            activation,
            &network,
            submission,
        ) {
            Ok(inputs) => inputs,
            Err(e) => {
                return error(
                    StatusCode::BAD_REQUEST,
                    format!("unable to load persisted inputs: {e}"),
                );
            }
        }
    };

    // 6. Index private keys by their particular input index.

    let mut key_map: HashMap<usize, (SecretKey, Option<u32>)> =
        HashMap::with_capacity(request.keys.len());

    for item in request.keys {
        if item.input_index >= input_count {
            return error(
                StatusCode::BAD_REQUEST,
                format!(
                    "key input_index {} out of range",
                    item.input_index,
                ),
            );
        }

        let secret_key = match SecretKey::from_slice(&item.private_key) {
            Ok(key) => key,
            Err(e) => {
                return error(
                    StatusCode::BAD_REQUEST,
                    format!(
                        "invalid private key for input {}: {}",
                        item.input_index,
                        e,
                    ),
                );
            }
        };

        if key_map
            .insert(
                item.input_index,
                (secret_key, item.sighash_type),
            )
            .is_some()
        {
            return error(
                StatusCode::BAD_REQUEST,
                format!(
                    "duplicate private key for input {}",
                    item.input_index,
                ),
            );
        }
    }

    if key_map.len() != input_count {
        return error(
            StatusCode::BAD_REQUEST,
            "missing private key for one or more inputs",
        );
    }

    // 7. Resolve and validate every input before signing.

    let mut prevouts: Vec<TxOut> =
        Vec::with_capacity(input_count);

    let mut private_keys: Vec<SecretKey> =
        Vec::with_capacity(input_count);

    let mut sighash_types: Vec<u32> =
        Vec::with_capacity(input_count);

    for index in 0..input_count {
        let txin = &transaction.input[index];

        let bitcoin_input = match entry.payload.input_at(index) {
            Some(input) => input,
            None => {
                return error(
                    StatusCode::BAD_REQUEST,
                    format!(
                        "BitcoinPayload is missing input {}",
                        index,
                    ),
                );
            }
        };

        let persisted = &bitcoin_input.persisted;

        // Cross-check persisted materialized inputs.

        if submission != 0 {
            let record = match persisted_inputs
                .iter()
                .find(|record| record.input_index == index)
            {
                Some(record) => record,
                None => {
                    return error(
                        StatusCode::BAD_REQUEST,
                        format!("persisted input {} is missing", index),
                    );
                }
            };

            if record.input_index != persisted.input_index
                || record.previous_output_txid
                    != persisted.previous_output_txid
                || record.previous_output_vout
                    != persisted.previous_output_vout
                || record.value != persisted.value
                || record.script_sig != persisted.script_sig
                || record.witness != persisted.witness
                || record.sequence != persisted.sequence
            {
                return error(
                    StatusCode::BAD_REQUEST,
                    format!(
                        "persisted input {} does not match BitcoinPayload",
                        index,
                    ),
                );
            }
        }

        // Use BitcoinPayload's existing outpoint resolver.

        let outpoint = match bitcoin_input.outpoint() {
            Ok(outpoint) => outpoint,
            Err(e) => {
                return error(
                    StatusCode::BAD_REQUEST,
                    format!(
                        "invalid BitcoinPayload outpoint at input {}: {}",
                        index,
                        e,
                    ),
                );
            }
        };

        if txin.previous_output != outpoint {
            return error(
                StatusCode::BAD_REQUEST,
                format!(
                    "transaction outpoint does not match BitcoinPayload at input {}",
                    index,
                ),
            );
        }

        if txin.sequence.0 != persisted.sequence {
            return error(
                StatusCode::BAD_REQUEST,
                format!(
                    "transaction sequence does not match BitcoinPayload at input {}",
                    index,
                ),
            );
        }

        // Retrieve the key belonging to this input.

        let (secret_key, sighash_override) =
            match key_map.remove(&index) {
                Some(key) => key,
                None => {
                    return error(
                        StatusCode::BAD_REQUEST,
                        format!(
                            "private key missing for input {}",
                            index,
                        ),
                    );
                }
            };

        // Resolve the previous output using BitcoinPayload.

        let prevout = TxOut {
            value: bitcoin::Amount::from_sat(persisted.value),
            script_pubkey: bitcoin_input
                .previous_output_script_pubkey
                .clone(),
        };

        let psbt_input = &mut psbt.inputs[index];

        // Select the per-input sighash.
        //
        // An explicit request takes precedence. Otherwise use the
        // PSBT sighash when present, then the standard default.
        // The signing helper validates whether it is supported.

        let default_sighash =
            if prevout.script_pubkey.is_p2tr() {
                bit_miner::spend::SIGHASH_DEFAULT
            } else {
                bit_miner::spend::SIGHASH_ALL
            };

        let sighash_type = sighash_override
            .or_else(|| {
                psbt_input.sighash_type.map(|value| value.to_u32())
            })
            .unwrap_or(default_sighash);

        // Validate existing witness UTXO consistency.

        if let Some(witness_utxo) = &psbt_input.witness_utxo {
            if witness_utxo != &prevout {
                return error(
                    StatusCode::BAD_REQUEST,
                    format!(
                        "PSBT witness UTXO conflicts with BitcoinPayload at input {}",
                        index,
                    ),
                );
            }
        }

        // Preserve the resolved previous output in the PSBT.
        // No script-type decision or rejection is made here.

        psbt_input.witness_utxo = Some(prevout.clone());

        prevouts.push(prevout);
        private_keys.push(secret_key);
        sighash_types.push(sighash_type);
    }

    if !key_map.is_empty() {
        return error(
            StatusCode::BAD_REQUEST,
            "unused private keys remain after input mapping",
        );
    }

    // 8. Sign each particular input.
    //
    // All prevouts are available before signing begins.
    // Every script type is delegated to bit_miner::spend::sign_input().
    // Script, key and sighash errors are propagated from that helper.

    for index in 0..input_count {
        if let Err(e) = handle_transaction_input_sign(
            &mut transaction,
            index,
            &prevouts,
            &prevouts[index],
            &private_keys[index],
            sighash_types[index],
        ) {
            return error(
                StatusCode::BAD_REQUEST,
                format!(
                    "transaction input {} signing failed: {}",
                    index,
                    e,
                ),
            );
        }
    }

    // 9. Mirror final unlocking data into the PSBT.

    for (index, (txin, psbt_input)) in transaction
        .input
        .iter()
        .zip(psbt.inputs.iter_mut())
        .enumerate()
    {
        if txin.script_sig.is_empty() && txin.witness.is_empty() {
            return error(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!(
                    "input {} produced empty unlocking data",
                    index,
                ),
            );
        }

        psbt_input.partial_sigs.clear();

        psbt_input.final_script_sig =
            if txin.script_sig.is_empty() {
                None
            } else {
                Some(txin.script_sig.clone())
            };

        psbt_input.final_script_witness =
            if txin.witness.is_empty() {
                None
            } else {
                Some(txin.witness.clone())
            };
    }

    // 10. Serialize the signed transaction.

    let raw_transaction = serialize(&transaction);

    // 11. Persist signed transaction.

    if let Err(e) = commands::persist_signed_bitcoin_transaction(
        &name,
        activation,
        &network,
        submission,
        &raw_transaction,
    ) {
        return error(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!(
                "unable to persist signed transaction: {}",
                e,
            ),
        );
    }

    // 12. Persist updated PSBT.

    if let Err(e) = commands::persist_psbt(
        &name,
        activation,
        &network,
        submission,
        &psbt.serialize(),
    ) {
        return error(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!(
                "unable to persist signed PSBT: {}",
                e,
            ),
        );
    }

    // 13. Return signing results.

    json_response(
        StatusCode::OK,
        &json!({
            "txid": transaction.compute_txid().to_string(),
            "wtxid": transaction.compute_wtxid().to_string(),
            "raw_transaction": hex::encode(&raw_transaction),
            "input_count": input_count,
            "flow": canonical_flow,
            "signed_inputs": (0..input_count)
                .map(|index| {
                    json!({
                        "index": index,
                        "sighash_type": sighash_types[index],
                    })
                })
                .collect::<Vec<_>>(),
        }),
    )
}



#[cfg(feature = "bit-miner")]
async fn handle_get_bitcoin_mempool(
    name: String,
    activation: u64,
    network: String,
    flow: String,
) -> HttpResponse {
    if let Err(response) = validate_bitminer_scope(&name, &network) {
        return response;
    }

    if let Err(response) = ensure_existing_substrate(&name) {
        return response;
    }

    let parsed_flow = match parse_bit_miner_flow(&flow) {
        Ok(flow) => flow,
        Err(message) => {
            return error(StatusCode::BAD_REQUEST, message);
        }
    };

    let canonical_flow = match parsed_flow {
        qp_hd::qp44::Flow::Receive => "receive".to_string(),
        qp_hd::qp44::Flow::Change(delta) => {
            format!("change:{delta}")
        }
    };

    // Prefer a live runtime when available, refreshing the retained
    // snapshot. A stopped runtime is served directly from the snapshot.
    let (runtime_running, mempool) = if let Some(event_block) =
        get_bitcoin_event_block(&name, activation, &network, &canonical_flow)
            .await
    {
        let mempool = {
            let event_block = event_block.lock().await;
            let pipeline = event_block.pipeline();

            if pipeline.activation() != activation
                || pipeline.network() != network
            {
                return error(
                    StatusCode::CONFLICT,
                    "selected Bitcoin event block scope does not match the request",
                );
            }

            pipeline.miner().mempool().clone()
        };

        payload::store_bitcoin_mempool(
            &name,
            activation,
            &network,
            &canonical_flow,
            mempool.clone(),
        );

        (true, mempool)
    } else {
        let Some(mempool) = payload::load_bitcoin_mempool(
            &name,
            activation,
            &network,
            &canonical_flow,
        ) else {
            return error(
                StatusCode::NOT_FOUND,
                format!(
                    "no Bitcoin mempool is available: substrate={name} activation={activation} network={network} flow={canonical_flow}"
                ),
            );
        };

        (false, mempool)
    };

    let mut transactions = mempool
        .transactions
        .iter()
        .map(|(txid, entry)| {
            let payload_type = match entry.payload.payload_type {
                bit_miner::PayloadType::Payload => ("payload", 0u8),
                bit_miner::PayloadType::Address => ("address", 1u8),
                bit_miner::PayloadType::Wallet => ("wallet", 2u8),
                bit_miner::PayloadType::Mempool => ("mempool", 3u8),
            };

            let inputs = entry
                .payload
                .inputs
                .iter()
                .map(|input| {
                    let persisted = &input.persisted;

                    json!({
                        "input_index": persisted.input_index,
                        "previous_output_txid": persisted.previous_output_txid,
                        "previous_output_vout": persisted.previous_output_vout,
                        "value_sat": persisted.value,
                        "sequence": persisted.sequence,
                        "script_sig": hex::encode(&persisted.script_sig),
                        "witness": persisted.witness
                            .iter()
                            .map(|item| hex::encode(item))
                            .collect::<Vec<_>>(),
                        "previous_output_script_pubkey": hex::encode(
                            input.previous_output_script_pubkey.as_bytes()
                        ),
                    })
                })
                .collect::<Vec<_>>();

            let outputs = entry
                .payload
                .outputs
                .iter()
                .map(|output| {
                    json!({
                        "vout": output.vout,
                        "value_sat": output.value,
                        "script_pubkey": hex::encode(
                            output.script_pubkey.as_bytes()
                        ),
                    })
                })
                .collect::<Vec<_>>();

            json!({
                "txid": txid.to_string(),
                "raw_transaction": hex::encode(
                    entry.raw_transaction_bytes()
                ),
                "version": format!("{:?}", entry.version()),
                "lock_time": format!("{:?}", entry.lock_time()),
                "has_witness": entry.has_witness(),
                "input_count": entry.input_count(),
                "output_count": entry.output_count(),
                "payload_type": {
                    "name": payload_type.0,
                    "priority": payload_type.1,
                    "code": payload_type.1,
                },
                "fee_mass": entry.fee_mass.to_string(),
                "inputs": inputs,
                "outputs": outputs,
            })
        })
        .collect::<Vec<_>>();

    transactions.sort_by(|left, right| {
        left["txid"]
            .as_str()
            .cmp(&right["txid"].as_str())
    });

    let count = transactions.len();

    json_response(
        StatusCode::OK,
        &json!({
            "substrate": name,
            "activation": activation,
            "network": network,
            "flow": canonical_flow,
            "source": "bitcoin-miner-mempool",
            "runtime": if runtime_running { "running" } else { "stopped" },
            "count": count,
            "transactions": transactions,
        }),
    )
}

fn scale_name(scale: Scale) -> &'static str {
match scale {
Scale::Minimal => "Minimal",
Scale::Local => "Local",
Scale::Recursive => "Recursive",
Scale::Global => "Global",
}
}
fn serialize_runtime(runtime: SystemTime) -> RuntimeResponse {
let d = runtime.duration_since(UNIX_EPOCH).unwrap_or_default();
RuntimeResponse { unix_seconds: d.as_secs(), subsec_nanos: d.subsec_nanos() }
}
fn qtm_frame(qtm: QtmResponse) -> QtmFrameResponse {
QtmFrameResponse { identifier: qtm.commitment.clone(), qtm }
}
fn depth_response(depth: &Depth) -> DepthResponse {
DepthResponse {
path: depth.path().to_string(),
objects: depth
.objects()
.map(|(position, identifier, retain)| DepthObjectResponse {
position,
identifier: identifier.to_string(),
mass: retain.mass.to_string(),
from: retain.from.to_string(),
})
.collect(),
}
}
fn write_depth_payload(record_path: &FsPath, network: &str, depth: &Depth) -> ApiResult<()> {
if !valid_observation_network_id(network) {
return Err(error(StatusCode::BAD_REQUEST, "invalid network identifier for depth persistence"));
}
let payload_path = record_path.join(network).join("payload");
std::fs::create_dir_all(&payload_path).map_err(|e| {
error(StatusCode::INTERNAL_SERVER_ERROR, format!("unable to create depth directory {}: {e}", payload_path.display()))
})?;
let response = depth_response(depth);
let mut objects = String::new();
for obj in &response.objects {
objects.push_str(&format!(
"{}\t{}\t{}\t{}\n",
obj.position,
hex::encode(obj.identifier.as_bytes()),
obj.mass,
obj.from
));
}
write_atomic(&payload_path.join("depth.path"), response.path.as_bytes())?;
write_atomic(&payload_path.join("depth.objects"), objects.as_bytes())
}
fn write_atomic(path: &FsPath, contents: &[u8]) -> ApiResult<()> {
let parent = path
.parent()
.ok_or_else(|| error(StatusCode::INTERNAL_SERVER_ERROR, "persistence path has no parent directory"))?;
let file_name = path.file_name().and_then(|n| n.to_str()).unwrap_or("depth");
let temporary = parent.join(format!("{file_name}.tmp"));
std::fs::write(&temporary, contents)
.map_err(|e| error(StatusCode::INTERNAL_SERVER_ERROR, format!("unable to write {}: {e}", temporary.display())))?;
std::fs::rename(&temporary, path)
.map_err(|e| error(StatusCode::INTERNAL_SERVER_ERROR, format!("unable to persist {}: {e}", path.display())))
}
fn latest_record_path(substrate_path: &FsPath, prefix: &str) -> ApiResult<PathBuf> {
    let events_path = substrate_path.join("events");
    let entries = std::fs::read_dir(&events_path).map_err(|e| {
        error(StatusCode::NOT_FOUND, format!("event store is unavailable at {}: {e}", events_path.display()))
    })?;

    let mut records = Vec::new();

    for entry in entries {
        let entry = entry.map_err(|e| error(StatusCode::INTERNAL_SERVER_ERROR, format!("unable to read entry: {e}")))?;

        let path = entry.path();
        let name = entry.file_name().to_string_lossy().to_string();

        if path.is_dir() && name.starts_with(prefix) {
            let modified = entry.metadata().and_then(|metadata| metadata.modified()).unwrap_or(UNIX_EPOCH);
            records.push((modified, path));
        }
    }

    records.sort_by(|a, b| b.0.cmp(&a.0));

    records
        .into_iter()
        .map(|(_, path)| path)
        .next()
        .ok_or_else(|| error(StatusCode::NOT_FOUND, format!("no {prefix} record exists in the event store")))
}
fn parse_record_identity(record: &str) -> Option<(u64, u128)> {
    let rest = record.strip_prefix("event_").or_else(|| record.strip_prefix("exile_"))?;
    let (activation, dimension) = rest.split_once('_')?;
    Some((activation.parse().ok()?, dimension.parse().ok()?))
}
fn canonical_record_path(substrate_path: &FsPath, kind: &str, activation: u64, dimension: u128) -> ApiResult<PathBuf> {
    let prefix = match kind {
        "transit" => "event",
        "exile" => "exile",
        _ => {
            return Err(error(StatusCode::BAD_REQUEST, "record kind must be transit or exile"));
        }
    };

    let path = substrate_path.join("events").join(format!("{prefix}_{activation}_{dimension}"));

    if !path.is_dir() {
        return Err(error(
            StatusCode::NOT_FOUND,
            format!("canonical {kind} record does not exist: {}", path.display()),
        ));
    }

    Ok(path)
}
fn valid_record_name(record: &str) -> bool {
    (record.starts_with("event_") || record.starts_with("exile_"))
        && record.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
        && parse_record_identity(record).is_some()
}

fn read_persisted_depth(payload_path: &FsPath) -> ApiResult<DepthResponse> {
    let path_file = payload_path.join("depth.path");
    let objects_file = payload_path.join("depth.objects");

    let path = std::fs::read_to_string(&path_file).map_err(|e| {
        error(StatusCode::NOT_FOUND, format!("persisted depth path unavailable at {}: {e}", path_file.display()))
    })?;

    let contents = std::fs::read_to_string(&objects_file).map_err(|e| {
        error(StatusCode::NOT_FOUND, format!("persisted depth objects unavailable at {}: {e}", objects_file.display()))
    })?;

    let mut objects = Vec::new();

    for (idx, line) in contents.lines().enumerate() {
        if line.trim().is_empty() {
            continue;
        }

        let fields: Vec<&str> = line.splitn(4, '\t').collect();
        if fields.len() != 4 {
            return Err(error(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("invalid depth object at {}:{}", objects_file.display(), idx + 1),
            ));
        }

        let position = fields[0].parse::<usize>().map_err(|_| {
            error(StatusCode::INTERNAL_SERVER_ERROR, format!("invalid depth position at line {}", idx + 1))
        })?;

        let identifier_bytes = hex::decode(fields[1]).map_err(|_| {
            error(StatusCode::INTERNAL_SERVER_ERROR, format!("invalid depth identifier at line {}", idx + 1))
        })?;

        let identifier = String::from_utf8(identifier_bytes).map_err(|_| {
            error(StatusCode::INTERNAL_SERVER_ERROR, format!("depth identifier not UTF-8 at line {}", idx + 1))
        })?;

        objects.push(DepthObjectResponse {
            position,
            identifier,
            mass: fields[2].to_string(),
            from: fields[3].to_string(),
        });
    }

    Ok(DepthResponse { path: path.trim().to_string(), objects })
}

fn event_map_response(payload: EventPayload, qtm: QtmResponse) -> EventMapResponse {
    let event = payload.direction.into_event();
    let heritage = event.heritage();
    let state = &heritage.state;
    let transition = &heritage.transition;
    EventMapResponse {
        scale: scale_name(event.scale).to_string(),
        runtime: serialize_runtime(event.runtime),
        heritage: EventHeritageView {
            state: EventStateView {
                dimension: state.dimension().to_string(),
                structural_value: state.structural_value().to_string(),
                retained_mass: state.retained_mass().to_string(),
                activations: state.activations(),
            },
            transition: EventTransitionView {
                tau: transition.tau.to_string(),
                delta: transition.delta.to_string(),
                gross_work: transition.gross_work.to_string(),
                net_work: transition.net_work.to_string(),
                mirror_bytes: hex::encode(&transition.mirror_bytes),
            },
        },
        qtm: qtm_frame(qtm),
        depth: depth_response(&payload.depth),
    }
}

fn direction_response(payload: EventPayload, selection: Option<TransitSelection>, qtm: QtmResponse) -> DirectionResponse {
    DirectionResponse {
        frame: DirectionFrameResponse {
            qtm: qtm_frame(qtm.clone()),
            event: event_map_response(payload, qtm),
        },
        selection,
    }
}
// ---------- Activation/Network Budget Persistence ---------- /
fn budget_directory(substrate_path: &FsPath, activation: u64, network: &str) -> PathBuf {
substrate_path.join("event").join(activation.to_string()).join(network)
}
fn validate_budget(body: &BudgetRequest) -> Result<(), String> {
if body.max_events == 0 {
return Err("max_events must be greater than zero".to_string());
}
if body.min_events > body.max_events {
return Err("min_events must be less than or equal to max_events".to_string());
}
Ok(())
}

fn parse_budget(contents: &str, path: &FsPath) -> ApiResult<EventBudget> {
    let mut min_events = None;
    let mut max_events = None;

    for line in contents.lines() {
        let Some((key, value)) = line.split_once('=') else {
            continue;
        };

        match key.trim() {
            "min_events" => {
                min_events = Some(value.trim().parse::<u64>().map_err(|_| {
                    error(StatusCode::INTERNAL_SERVER_ERROR, format!("invalid min_events in {}", path.display()))
                })?);
            }
            "max_events" => {
                max_events = Some(value.trim().parse::<u64>().map_err(|_| {
                    error(StatusCode::INTERNAL_SERVER_ERROR, format!("invalid max_events in {}", path.display()))
                })?);
            }
            _ => {}
        }
    }

    let budget = EventBudget {
        min_events: min_events.ok_or_else(|| {
            error(StatusCode::INTERNAL_SERVER_ERROR, format!("missing min_events in {}", path.display()))
        })?,
        max_events: max_events.ok_or_else(|| {
            error(StatusCode::INTERNAL_SERVER_ERROR, format!("missing max_events in {}", path.display()))
        })?,
    };

    if budget.max_events == 0 || budget.min_events > budget.max_events {
        return Err(error(StatusCode::INTERNAL_SERVER_ERROR, format!("invalid budget values in {}", path.display())));
    }

    Ok(budget)
}

fn load_network_budget(substrate_path: &FsPath, activation: u64, network: &str) -> ApiResult<Option<EventBudget>> {
let path = budget_directory(substrate_path, activation, network).join("budget");
if !path.exists() {
return Ok(None);
}
let contents = std::fs::read_to_string(&path)
.map_err(|e| error(StatusCode::INTERNAL_SERVER_ERROR, format!("unable to read budget {}: {e}", path.display())))?;
Ok(Some(parse_budget(&contents, &path)?))
}
fn persist_network_budget(substrate_path: &FsPath, activation: u64, network: &str, body: &BudgetRequest) -> ApiResult<EventBudget> {
validate_budget(body).map_err(|msg| error(StatusCode::BAD_REQUEST, msg))?;
let directory = budget_directory(substrate_path, activation, network);
std::fs::create_dir_all(&directory)
.map_err(|e| error(StatusCode::INTERNAL_SERVER_ERROR, format!("unable to create budget dir {}: {e}", directory.display())))?;
let path = directory.join("budget");
let temporary_path = directory.join("budget.tmp");
let contents = format!("min_events={}\nmax_events={}\n", body.min_events, body.max_events);
std::fs::write(&temporary_path, contents)
.map_err(|e| error(StatusCode::INTERNAL_SERVER_ERROR, format!("unable to write {}: {e}", temporary_path.display())))?;
std::fs::rename(&temporary_path, &path)
.map_err(|e| error(StatusCode::INTERNAL_SERVER_ERROR, format!("unable to persist {}: {e}", path.display())))?;
Ok(EventBudget { min_events: body.min_events, max_events: body.max_events })
}
// ---------- WirePackets & Bit-Miner Integration ----------

fn validate_wirepackets_scope(name: &str, network: &str) -> ApiResult<()> {
    if !valid_substrate_name(name) {
        return Err(error(StatusCode::BAD_REQUEST, "invalid substrate name"));
    }
    if !valid_observation_network_id(network) {
        return Err(error(StatusCode::BAD_REQUEST, "invalid network identifier"));
    }
    if !is_bitcoin_network_id(network) {
        return Err(error(StatusCode::BAD_REQUEST, "wire packets are persisted for Bitcoin settlement only"));
    }
    Ok(())
}

#[cfg(feature = "bit-miner")]
fn wire_packet_value_entries(packets: &[WirePacket]) -> Vec<WirePacketValueEntry> {
    packets
        .iter()
        .map(|p| WirePacketValueEntry {
            txid: p.txid().to_string(),
            vout: p.vout(),
            value_sat: p.value,
            script_pubkey: hex::encode(p.script_pubkey.as_bytes()),
            commitment: hex::encode(p.commitment),
        })
        .collect()
}




fn electrum_port() -> u16 {
    std::env::var("ELECTRUM_PORT")
        .ok()
        .and_then(|value| value.parse::<u16>().ok())
        .filter(|port| *port != 0)
        .unwrap_or(50001)
}



#[derive(Default)]
struct ElectrumSession {
    client_name: Option<String>,
    protocol_version: Option<String>,
}

fn route_electrum_method(
    method: &str,
    params: &Value,
    session: &mut ElectrumSession,
) -> Result<Value, Value> {
    const PROTOCOL_MIN: &str = "1.4";
    const PROTOCOL_MAX: &str = "1.6";

    let error = |code, message: &str| json!({"code": code, "message": message});
    let parse = |v: &str| {
        let parts = v.split('.').map(str::parse::<u32>)
            .collect::<Result<Vec<_>, _>>().ok()?;
        (2..=3).contains(&parts.len()).then_some(parts)
    };
    let compare = |a: &[u32], b: &[u32]| {
        (0..a.len().max(b.len()))
            .map(|i| (a.get(i).copied().unwrap_or(0), b.get(i).copied().unwrap_or(0)))
            .find_map(|(a, b)| (a != b).then_some(a.cmp(&b)))
            .unwrap_or(std::cmp::Ordering::Equal)
    };

    if session.protocol_version.is_none() && method != "server.version" {
        return Err(error(-1, "server.version must be the first request"));
    }
    if session.protocol_version.is_some() && method == "server.version" {
        return Err(error(-1, "server.version may only be called once"));
    }

    match method {
        "server.version" => {
            let args = params.as_array()
                .filter(|args| args.len() >= 2)
                .ok_or_else(|| error(-32602, "expected [client_name, protocol_version]"))?;

            let client = args[0].as_str()
                .filter(|name| !name.is_empty())
                .ok_or_else(|| error(-32602, "invalid client name"))?;

            let (min, max) = match &args[1] {
                Value::String(v) => (v.as_str(), v.as_str()),
                Value::Array(v) if v.len() == 2 => (
                    v[0].as_str().ok_or_else(|| error(-32602, "invalid minimum protocol version"))?,
                    v[1].as_str().ok_or_else(|| error(-32602, "invalid maximum protocol version"))?,
                ),
                _ => return Err(error(-32602, "invalid protocol version range")),
            };

            let min = parse(min).ok_or_else(|| error(-32602, "invalid minimum protocol version"))?;
            let max = parse(max).ok_or_else(|| error(-32602, "invalid maximum protocol version"))?;
            let server_min = parse(PROTOCOL_MIN).unwrap();
            let server_max = parse(PROTOCOL_MAX).unwrap();

            if compare(&min, &max).is_gt() {
                return Err(error(-32602, "minimum protocol version exceeds maximum"));
            }
            if compare(&min, &server_max).is_gt() || compare(&max, &server_min).is_lt() {
                return Err(error(-1, "no compatible Electrum protocol version"));
            }

            let negotiated = if compare(&max, &server_max).is_lt() { max } else { server_max };
            let negotiated = negotiated.iter().map(u32::to_string).collect::<Vec<_>>().join(".");

            session.client_name = Some(client.to_owned());
            session.protocol_version = Some(negotiated.clone());

            Ok(json!(["QTM-API", negotiated]))
        }

        "server.features" => {
            if !params.as_array().is_some_and(Vec::is_empty) {
                return Err(error(-32602, "expected []"));
            }

            Ok(json!({
                "server_version": "QTM-API",
                "protocol_min": PROTOCOL_MIN,
                "protocol_max": PROTOCOL_MAX,
                "genesis_hash": "000000000019d6689c085ae165831e934ff763ae46a2c172b3f1b60a8ce26f",
                "hash_function": "sha256",
                "hosts": {},
                "pruning": null
            }))
        }

        "server.banner" => Ok(json!("QTM-API Electrum interface.")),
        "server.ping" => Ok(Value::Null),
        _ => Err(error(-32601, "method not supported by Electrum handshake")),
    }
}


async fn handle_electrum_connection<S>(stream: S)
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    let (reader, mut writer) = tokio::io::split(stream);
    let mut lines = BufReader::new(reader).lines();
    let mut session = ElectrumSession::default();

    loop {
        let line = match lines.next_line().await {
            Ok(Some(line)) => line,
            Ok(None) => break,
            Err(e) => {
                eprintln!("electrum read error: {e}");
                break;
            }
        };

        if line.trim().is_empty() {
            continue;
        }

        let mut close = false;

        let response = match serde_json::from_str::<Value>(&line) {
            Ok(request) => {
                let id = request.get("id").cloned().unwrap_or(Value::Null);
                let method = request.get("method").and_then(Value::as_str).unwrap_or("");
                let params = request.get("params").cloned().unwrap_or_else(|| json!([]));

                let initial_handshake = session.protocol_version.is_none();
                let result = route_electrum_method(method, &params, &mut session);

                if initial_handshake && result.is_err() {
                    close = true;
                }

                match result {
                    Ok(value) => json!({"jsonrpc": "2.0", "id": id, "result": value}),
                    Err(error) => json!({"jsonrpc": "2.0", "id": id, "error": error}),
                }
            }
            Err(e) => {
                close = session.protocol_version.is_none();
                json!({
                    "jsonrpc": "2.0",
                    "id": null,
                    "error": {"code": -32700, "message": format!("parse error: {e}")}
                })
            }
        };

        let mut output = match serde_json::to_vec(&response) {
            Ok(bytes) => bytes,
            Err(e) => {
                eprintln!("electrum serialization error: {e}");
                break;
            }
        };

        output.push(b'\n');

        if let Err(e) = writer.write_all(&output).await {
            eprintln!("electrum write error: {e}");
            break;
        }

        if close {
            break;
        }
    }
}

async fn serve_electrum(listener: TcpListener) -> std::io::Result<()> {
    println!("qtm-api Electrum TCP listener bound at {}", listener.local_addr()?);

    loop {
        let (stream, peer) = listener.accept().await?;

        tokio::spawn(async move {
            handle_electrum_connection(stream).await;
            eprintln!("electrum session closed peer={peer}");
        });
    }
}

async fn handle_electrum_websocket(mut req: Request<Incoming>) -> HttpResponse {
    use futures_util::{SinkExt, StreamExt};
    use tokio_tungstenite::{
        tungstenite::{
            handshake::derive_accept_key,
            protocol::{Message, Role},
        },
        WebSocketStream,
    };

    let is_upgrade = req.headers().get(header::UPGRADE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.eq_ignore_ascii_case("websocket"));

    let has_connection_upgrade = req.headers().get(header::CONNECTION)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.split(',').any(|token| token.trim().eq_ignore_ascii_case("upgrade")));

    let key = req.headers().get("sec-websocket-key")
        .and_then(|v| v.to_str().ok());

    let version = req.headers().get("sec-websocket-version")
        .and_then(|v| v.to_str().ok());

    let Some(key) = key else {
        return error(StatusCode::BAD_REQUEST, "missing Sec-WebSocket-Key");
    };

    if !is_upgrade || !has_connection_upgrade || version != Some("13") {
        return error(StatusCode::BAD_REQUEST, "invalid WebSocket upgrade request");
    }

    let accept_key = derive_accept_key(key.as_bytes());
    let mut response = Response::new(Full::new(Bytes::new()));
    *response.status_mut() = StatusCode::SWITCHING_PROTOCOLS;

    response.headers_mut().insert(header::UPGRADE, HeaderValue::from_static("websocket"));
    response.headers_mut().insert(header::CONNECTION, HeaderValue::from_static("Upgrade"));

    let accept_header = match HeaderValue::from_str(&accept_key) {
        Ok(value) => value,
        Err(e) => return error(StatusCode::INTERNAL_SERVER_ERROR, format!("invalid WebSocket accept key: {e}")),
    };

    response.headers_mut().insert("sec-websocket-accept", accept_header);

    let on_upgrade = hyper::upgrade::on(&mut req);

    tokio::spawn(async move {
        let upgraded = match on_upgrade.await {
            Ok(upgraded) => upgraded,
            Err(e) => {
                eprintln!("electrum WebSocket upgrade failed: {e}");
                return;
            }
        };

        let io = TokioIo::new(upgraded);
        let mut socket = WebSocketStream::from_raw_socket(io, Role::Server, None).await;
        let mut session = ElectrumSession::default();

        println!("electrum WebSocket client connected");

        while let Some(message) = socket.next().await {
            let text = match message {
                Ok(Message::Text(text)) => text.to_string(),
                Ok(Message::Close(_)) => break,
                Ok(_) => continue,
                Err(e) => {
                    eprintln!("electrum WebSocket read error: {e}");
                    break;
                }
            };

            let mut close = false;

            let response = match serde_json::from_str::<Value>(&text) {
                Ok(request) => {
                    let id = request.get("id").cloned().unwrap_or(Value::Null);
                    let method = request.get("method").and_then(Value::as_str).unwrap_or("");
                    let params = request.get("params").cloned().unwrap_or_else(|| json!([]));

                    let initial_handshake = session.protocol_version.is_none();
                    let result = route_electrum_method(method, &params, &mut session);

                    if initial_handshake && result.is_err() {
                        close = true;
                    }

                    match result {
                        Ok(value) => json!({"jsonrpc": "2.0", "id": id, "result": value}),
                        Err(error) => json!({"jsonrpc": "2.0", "id": id, "error": error}),
                    }
                }
                Err(e) => {
                    close = session.protocol_version.is_none();
                    json!({
                        "jsonrpc": "2.0",
                        "id": null,
                        "error": {"code": -32700, "message": format!("parse error: {e}")}
                    })
                }
            };

            let output = match serde_json::to_string(&response) {
                Ok(output) => output,
                Err(e) => {
                    eprintln!("electrum WebSocket serialization error: {e}");
                    break;
                }
            };

            if let Err(e) = socket.send(Message::Text(output.into())).await {
                eprintln!("electrum WebSocket write error: {e}");
                break;
            }

            if close {
                let _ = socket.close(None).await;
                break;
            }
        }

        println!("electrum WebSocket client disconnected");
    });

    response
}



fn substrate_active_activation(substrate_path: &FsPath) -> Option<u64> {
    read_trim(&substrate_path.join("activation")).and_then(|v| v.trim().parse::<u64>().ok())
}

fn active_clips(activation: u64) -> Vec<ObservationClipStatus> {
    let mut names: Vec<String> = std::fs::read_dir(commands::substrate_root())
        .into_iter()
        .flatten()
        .flatten()
        .filter(|e| e.path().is_dir() && substrate_active_activation(&e.path()) == Some(activation))
        .filter_map(|e| e.file_name().into_string().ok())
        .collect();

    names.sort();

    names
        .into_iter()
        .map(|substrate| ObservationClipStatus { substrate, active: true, direction: None })
        .collect()
}

fn payload_kind_id_for_network(network_id: &str) -> Option<&'static str> {
    let lower = network_id.trim().to_ascii_lowercase();

    if lower.contains("bitcoin") || lower == "btc" {
        Some("bitcoin")
    } else if lower.contains("ethereum") || lower == "eth" {
        Some("ethereum")
    } else if lower.contains("solana") || lower == "sol" {
        Some("solana")
    } else if lower.contains("tron") || lower == "trx" {
        Some("tron")
    } else {
        None
    }
}
fn load_payload_event(name: &str, activation: u64) -> ApiResult<Option<(String, EventPayload)>> {
let Some(record_path) = commands::event_path_at_activation(name, activation) else {
return Ok(None);
};
let record = record_path.file_name().and_then(|n| n.to_str()).unwrap_or_default().to_string();
let event = guarded("payload event load", || commands::load_event_at_activation(name, activation))?;
let (heritage, depth) = match event {
qp_hd::PersistedEvent::Transit(ev) => (ev.heritage, ev.depth),
qp_hd::PersistedEvent::Exile(ev) => (ev.heritage, ev.depth),
};
Ok(Some((record, EventPayload::from_heritage(heritage, depth, Scale::Local))))
}
fn payload_event_view(record: String, payload: &EventPayload) -> PayloadEventView {
let event = payload.event();
let heritage = event.heritage();
let state = &heritage.state;
let transition = &heritage.transition;
PayloadEventView {
record,
activation: event.activation(),
scale: scale_name(event.scale()).to_string(),
runtime: serialize_runtime(event.runtime()),
heritage: EventHeritageView {
state: EventStateView {
dimension: state.dimension().to_string(),
structural_value: state.structural_value().to_string(),
retained_mass: state.retained_mass().to_string(),
activations: state.activations(),
},
transition: EventTransitionView {
tau: transition.tau.to_string(),
delta: transition.delta.to_string(),
gross_work: transition.gross_work.to_string(),
net_work: transition.net_work.to_string(),
mirror_bytes: hex::encode(&transition.mirror_bytes),
},
},
depth: depth_response(payload.depth()),
}
}




#[cfg(feature = "bit-miner")]
type BitMinerKey = String;

#[cfg(feature = "bit-miner")]
struct BitcoinRuntime {
    event_block: Arc<AsyncMutex<BitcoinEventBlock>>,
    task: JoinHandle<
        bit_miner::observestream::ObservationResult<()>
    >,
    captured_flow: bit_miner::CapturedFlow,
}

#[cfg(feature = "bit-miner")]
static BITCOIN_RUNTIMES:
    OnceLock<AsyncMutex<HashMap<BitMinerKey, BitcoinRuntime>>> =
    OnceLock::new();

#[cfg(feature = "bit-miner")]
fn bit_miner_processes(
) -> &'static AsyncMutex<HashMap<BitMinerKey, BitcoinRuntime>> {
    BITCOIN_RUNTIMES.get_or_init(|| {
        AsyncMutex::new(HashMap::new())
    })
}

#[cfg(feature = "bit-miner")]
fn bitminer_key(
    substrate: &str,
    activation: u64,
    network: &str,
    flow: &str,
) -> BitMinerKey {
    format!("{substrate}:{activation}:{network}:{flow}")
}


/// Removes completed tasks while holding the registry lock,
/// then retains their mempools and awaits their JoinHandles
/// after releasing that lock.
///
/// This collects the actual library runtime result:
/// ObservationResult<()>.
#[cfg(feature = "bit-miner")]
async fn reap_completed_bitminers() {
    let completed = {
        let mut runtimes = bit_miner_processes().lock().await;

        let completed_keys = runtimes
            .iter()
            .filter_map(|(key, runtime)| {
                runtime
                    .task
                    .is_finished()
                    .then_some(key.clone())
            })
            .collect::<Vec<_>>();

        completed_keys
            .into_iter()
            .filter_map(|key| {
                runtimes
                    .remove(&key)
                    .map(|runtime| (key, runtime))
            })
            .collect::<Vec<_>>()
    };

    // The registry lock is released. Retain each mempool before
    // dropping the runtime's EventBlock.
    for (key, runtime) in completed {
        let mut parts = key.splitn(4, ':');

        let substrate = parts.next();
        let activation = parts.next().and_then(|value| value.parse::<u64>().ok());
        let network = parts.next();
        let flow = parts.next();

        match (substrate, activation, network, flow) {
            (Some(substrate), Some(activation), Some(network), Some(flow)) => {
                let mempool = {
                    let event_block = runtime.event_block.lock().await;

                    event_block
                        .pipeline()
                        .miner()
                        .mempool()
                        .clone()
                };

                payload::store_bitcoin_mempool(
                    substrate,
                    activation,
                    network,
                    flow,
                    mempool,
                );
            }
            _ => {
                eprintln!(
                    "Could not retain completed bit-miner mempool: invalid runtime key={key}"
                );
            }
        }

        // Await the actual library runtime result only after
        // the mempool snapshot has been retained.
        match runtime.task.await {
            Ok(Ok(())) => {
                println!(
                    "Bit-miner runtime completed successfully: key={key}"
                );
            }
            Ok(Err(error)) => {
                eprintln!(
                    "Bit-miner runtime returned an error: key={key}, error={error}"
                );
            }
            Err(error) if error.is_cancelled() => {
                eprintln!(
                    "Bit-miner runtime was cancelled: key={key}"
                );
            }
            Err(error) if error.is_panic() => {
                eprintln!(
                    "Bit-miner runtime panicked: key={key}, error={error}"
                );
            }
            Err(error) => {
                eprintln!(
                    "Bit-miner task failed: key={key}, error={error}"
                );
            }
        }
    }
}


/// Checks runtime state only.
/// Completed tasks are collected by reap_completed_bitminers().
#[cfg(feature = "bit-miner")]
fn live_bitminer(
    runtimes: &HashMap<BitMinerKey, BitcoinRuntime>,
    key: &str,
) -> (bool, Option<u32>) {
    let running = runtimes
        .get(key)
        .map(|runtime| !runtime.task.is_finished())
        .unwrap_or(false);

    (running, None)
}

#[cfg(feature = "bit-miner")]
async fn bitminer_process_state(
    name: &str,
    activation: u64,
    network: &str,
    flow: &str,
) -> ApiResult<(bool, Option<u32>)> {
    reap_completed_bitminers().await;

    let runtimes = bit_miner_processes().lock().await;

    Ok(live_bitminer(
        &runtimes,
        &bitminer_key(name, activation, network, flow),
    ))
}

#[cfg(feature = "bit-miner")]
async fn bitminer_process_state_any(
    name: &str,
    activation: u64,
) -> ApiResult<(bool, Option<u32>)> {
    reap_completed_bitminers().await;

    let prefix = format!("{name}:{activation}:");
    let runtimes = bit_miner_processes().lock().await;

    let running = runtimes
        .keys()
        .filter(|key| key.starts_with(&prefix))
        .any(|key| live_bitminer(&runtimes, key).0);

    Ok((running, None))
}

#[cfg(feature = "bit-miner")]
async fn bitminer_process_state_network_any(
    name: &str,
    activation: u64,
    network: &str,
) -> ApiResult<(bool, Option<u32>)> {
    reap_completed_bitminers().await;

    let prefix = format!("{name}:{activation}:{network}:");
    let runtimes = bit_miner_processes().lock().await;

    let running = runtimes
        .keys()
        .filter(|key| key.starts_with(&prefix))
        .any(|key| live_bitminer(&runtimes, key).0);

    Ok((running, None))
}

#[cfg(feature = "bit-miner")]
async fn bitminer_process_list(
    name: &str,
    activation: u64,
) -> ApiResult<Vec<BitMinerProcessEntry>> {
    reap_completed_bitminers().await;

    let prefix = format!("{name}:{activation}:");
    let runtimes = bit_miner_processes().lock().await;

    let mut keys = runtimes
        .keys()
        .filter(|key| key.starts_with(&prefix))
        .cloned()
        .collect::<Vec<_>>();

    keys.sort();

    let mut processes = Vec::new();

    for key in keys {
        let Some(suffix) = key.strip_prefix(&prefix) else {
            continue;
        };

        let Some((network, flow)) = suffix.split_once(':') else {
            continue;
        };

        let (running, pid) = live_bitminer(&runtimes, &key);

        if running {
            processes.push(BitMinerProcessEntry {
                substrate: name.to_owned(),
                activation,
                network: network.to_owned(),
                flow: flow.to_owned(),
                running,
                pid,
            });
        }
    }

    Ok(processes)
}

#[cfg(feature = "bit-miner")]
async fn receive_pipeline_network(
    name: &str,
    activation: u64,
) -> ApiResult<NetworkOption> {
    let pipelines = bitminer_process_list(name, activation).await?;

    let network_id = match pipelines.as_slice() {
        [pipeline] => pipeline.network.as_str(),

        [] => {
            return Err(error(
                StatusCode::CONFLICT,
                format!(
                    "no running observation pipeline: substrate={name} activation={activation}"
                ),
            ));
        }

        _ => {
            let networks = pipelines
                .iter()
                .map(|pipeline| pipeline.network.as_str())
                .collect::<Vec<_>>()
                .join(", ");

            return Err(error(
                StatusCode::CONFLICT,
                format!(
                    "multiple observation pipelines are active; receive requires one pipeline: {networks}"
                ),
            ));
        }
    };

    selected_network(network_id).ok_or_else(|| {
        error(
            StatusCode::BAD_REQUEST,
            format!(
                "pipeline network is not registered: {network_id}"
            ),
        )
    })
}

#[cfg(feature = "bit-miner")]
async fn get_bitcoin_event_block(
    substrate: &str,
    activation: u64,
    network: &str,
    flow: &str,
) -> Option<Arc<AsyncMutex<BitcoinEventBlock>>> {
    let key = bitminer_key(
        substrate,
        activation,
        network,
        flow,
    );

    let runtimes = bit_miner_processes().lock().await;

    runtimes
        .get(&key)
        .filter(|runtime| !runtime.task.is_finished())
        .map(|runtime| Arc::clone(&runtime.event_block))
}

#[cfg(feature = "bit-miner")]
fn bitminer_log_tail(path: &FsPath) -> Option<String> {
    let bytes = std::fs::read(path).ok()?;

    let start = bytes.len().saturating_sub(BITMINER_LOG_MAX_BYTES);

    Some(
        String::from_utf8_lossy(&bytes[start..])
            .into_owned(),
    )
}

fn validate_bitminer_scope(name: &str, network: &str) -> ApiResult<()> {
if !valid_substrate_name(name) {
return Err(error(StatusCode::BAD_REQUEST, "invalid substrate name"));
}
if !valid_observation_network_id(network) || !is_bitcoin_network_id(network) {
return Err(error(StatusCode::BAD_REQUEST, "invalid Bitcoin network identifier"));
}
Ok(())
}
fn bit_minner_enabled() -> bool {
cfg!(feature = "bit-miner")
}
fn has_persisted_wirepackets(
    name: &str,
    activation: u64,
    network: &str,
    max_events: Option<u64>,
) -> ApiResult<bool> {
    let limit = max_events.unwrap_or(u64::MAX);

    for submission in 1..=limit {
        let path = commands::wirepackets_file_path(
            name,
            activation,
            network,
            submission,
        );

        match std::fs::metadata(&path) {
            Ok(metadata) if metadata.is_file() => return Ok(true),
            Ok(_) => {}
            Err(e) if e.kind() == ErrorKind::NotFound => {}
            Err(e) => {
                return Err(error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    format!(
                        "unable to inspect WirePackets: substrate={name} activation={activation} network={network} submission={submission} path={}: {e}",
                        path.display(),
                    ),
                ));
            }
        }
    }

    Ok(false)
}

fn build_payload_board(
name: &str,
activation: u64,
network_filter: Option<&str>,
miner: (bool, Option<u32>),
) -> ApiResult<PayloadBoardResponse> {
let substrate_path = ensure_existing_substrate(name)?;
let commitment = read_trim(&substrate_path.join("qtm.commitment"));
let (process_running, pid) = miner;
let wirepackets_persisted = match network_filter {
Some(network) => {
let max_events = load_network_budget(&substrate_path, activation, network)?
    .map(|budget| budget.max_events);
match max_events {
    Some(limit) => has_persisted_wirepackets(name, activation, network, Some(limit))?,
    None => false,
}
}
None => {
has_persisted_wirepackets_any_network(name, activation, None)?
}
};
let loaded_event = load_payload_event(name, activation)?;
let (event, depth_record, depth) = match loaded_event {
Some((record, payload)) => {
let view = payload_event_view(record.clone(), &payload);
let d = depth_response(payload.depth());
(Some(view), Some(record), Some(d))
}
None => (None, None, None),
};
let registered = registered_networks().networks;
let kind_order = ["bitcoin", "ethereum", "solana", "tron"];
let mut kinds = Vec::with_capacity(kind_order.len());
for kind in kind_order {
let matching: Vec<&NetworkOption> = registered
.iter()
.filter(|n| payload_kind_id_for_network(&n.id) == Some(kind))
.collect();
let in_scope = match network_filter {
Some(net) => payload_kind_id_for_network(net) == Some(kind),
None => true,
};
let primary = matching.first().copied();
let (depth_path, depth_objects, record) = match (&depth, in_scope) {
(Some(d), true) => (Some(d.path.clone()), d.objects.clone(), depth_record.clone()),
_ => (None, Vec::new(), None),
};
kinds.push(PayloadKindEntry {
kind: kind.to_string(),
network: primary.cloned(),
in_scope,
available: primary.is_some(),
authorized_payload: None,
depth_objects,
depth_path,
depth_record: record,
});
}
let observation = ObservationControlPlane {
process_running,
pid,
bit_minner_feature: bit_minner_enabled(),
settlement_payload_carried: wirepackets_persisted,
};
let message = format!(
"substrate={name} activation={activation}: miner process {}; wire packets {}",
if process_running { "running" } else { "not running" },
if wirepackets_persisted { "persisted" } else { "not persisted" }
);
Ok(PayloadBoardResponse {
substrate: name.to_string(),
activation,
network: network_filter.map(str::to_string),
observation,
commitment,
event,
kinds,
runtime: serialize_runtime(SystemTime::now()),
message,
})
}



fn has_persisted_wirepackets_any_network(
    name: &str,
    activation: u64,
    max_events: Option<u64>,
) -> ApiResult<bool> {
    let network_root = commands::substrate_root()
        .join(name)
        .join("activations")
        .join(activation.to_string())
        .join("network");

    let networks = match std::fs::read_dir(&network_root) {
        Ok(entries) => entries,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(false),
        Err(e) => {
            return Err(error(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("unable to inspect activation networks: {e}"),
            ));
        }
    };

    for network_entry in networks {
        let network_entry = network_entry.map_err(|e| {
            error(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("unable to read network entry: {e}"),
            )
        })?;

        if !network_entry
            .file_type()
            .map_err(|e| {
                error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    format!("unable to inspect network entry: {e}"),
                )
            })?
            .is_dir()
        {
            continue;
        }

        let network = network_entry
            .file_name()
            .to_string_lossy()
            .into_owned();

        if !valid_observation_network_id(&network)
            || !is_bitcoin_network_id(&network)
        {
            continue;
        }

        let wirepackets_dir = network_entry
            .path()
            .join("wirepackets");

        let submissions = match std::fs::read_dir(&wirepackets_dir) {
            Ok(entries) => entries,
            Err(e) if e.kind() == ErrorKind::NotFound => continue,
            Err(e) => {
                return Err(error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    format!(
                        "unable to inspect WirePackets: network={network}: {e}"
                    ),
                ));
            }
        };

        for submission_entry in submissions {
            let submission_entry = submission_entry.map_err(|e| {
                error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    format!("unable to read WirePackets submission: {e}"),
                )
            })?;

            let Some(submission) = submission_entry
                .file_name()
                .to_str()
                .and_then(|value| value.parse::<u64>().ok())
            else {
                continue;
            };

            if submission == 0
                || max_events.is_some_and(|limit| submission > limit)
            {
                continue;
            }

            // A submission is a directory.
            let submission_dir = submission_entry.path();

            match submission_entry.file_type() {
                Ok(file_type) if file_type.is_dir() => {}
                Ok(_) => continue,
                Err(e) => {
                    return Err(error(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        format!(
                            "unable to inspect WirePackets submission {submission}: {e}"
                        ),
                    ));
                }
            }

            // The serialized packet data is a file inside that directory.
            let packet_file = submission_dir.join("wirepackets");

            match std::fs::metadata(&packet_file) {
                Ok(metadata) if metadata.is_file() => return Ok(true),
                Ok(_) => {}
                Err(e) if e.kind() == ErrorKind::NotFound => {}
                Err(e) => {
                    return Err(error(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        format!(
                            "unable to inspect WirePackets file: network={network} submission={submission} path={}: {e}",
                            packet_file.display(),
                        ),
                    ));
                }
            }
        }
    }

    Ok(false)
}

// ---------- Endpoint Handlers (Adapted for Hyper) ---------- /
fn handle_health() -> HttpResponse {
bytes_response(StatusCode::OK, "text/plain; charset=utf-8", "ok")
}
fn handle_preflight() -> HttpResponse {
empty_response(StatusCode::NO_CONTENT)
}
fn handle_list_networks() -> HttpResponse {
json_response(StatusCode::OK, &registered_networks())
}

async fn handle_list_wallets() -> HttpResponse {
    let started = std::time::Instant::now();
    println!("[substrates-api] request_start method=GET route=/wallets");

    match tokio::task::spawn_blocking(list_substrates).await {
        Ok(Ok(response)) => {
            let count = response.substrates.len();
            println!(
                "[substrates-api] request_complete status=200 count={} elapsed_ms={}",
                count,
                started.elapsed().as_millis()
            );
            json_response(StatusCode::OK, &response)
        }
        Ok(Err(response)) => {
            eprintln!(
                "[substrates-api] request_failed status={} elapsed_ms={}",
                response.status(),
                started.elapsed().as_millis()
            );
            response
        }
        Err(join_error) => {
            eprintln!(
                "[substrates-api] enumeration_task_failed elapsed_ms={} error={}",
                started.elapsed().as_millis(),
                join_error
            );
            error(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("substrate enumeration task failed: {join_error}"),
            )
        }
    }
}

fn handle_head_wallets() -> HttpResponse {
match list_substrates() {
Ok(_) => empty_response(StatusCode::OK),
Err(err) => err,
}
}

async fn handle_create_wallet(req: Request<Incoming>) -> HttpResponse {
    let body: CreateRequest = match parse_json_body(req).await {
        Ok(body) => body,
        Err(e) => return e,
    };

    let name = body.name.trim();

    if !valid_substrate_name(name) {
        return error(StatusCode::BAD_REQUEST, "name must contain 1-64 ASCII letters, digits, hyphens, or underscores");
    }

    let (indices, entropy) = match body.seed_source.as_deref().unwrap_or("persistent").trim().to_ascii_lowercase().as_str() {
        "persistent" | "custom" => {
            let Some(raw_indices) = body.indices.as_deref() else {
                return error(StatusCode::BAD_REQUEST, "indices are required for persistent creation");
            };

            let parsed = match parse_indices(raw_indices) {
                Ok(indices) => indices,
                Err(message) => return error(StatusCode::BAD_REQUEST, message),
            };

            let Some(entropy) = body.entropy.as_deref().map(str::trim).filter(|value| !value.is_empty()) else {
                return error(StatusCode::BAD_REQUEST, "non-empty entropy is required");
            };

            (
                parsed.iter().map(u16::to_string).collect::<Vec<_>>().join(","),
                entropy.to_string(),
            )
        }
        "bip39" => {
            let Some(phrase) = body.phrase.as_deref().map(str::trim).filter(|value| !value.is_empty()) else {
                return error(StatusCode::BAD_REQUEST, "a BIP39 phrase is required");
            };

            let Some(lang_name) = body.language.as_deref() else {
                return error(StatusCode::BAD_REQUEST, "select a BIP39 language in the UI");
            };

            let language = match parse_bip39_language(lang_name) {
                Ok(language) => language,
                Err(message) => return error(StatusCode::BAD_REQUEST, message),
            };

            let indices = match BIP39Handler::mnemonic_indices(phrase, language) {
                Ok(indices) => indices,
                Err(e) => return error(StatusCode::BAD_REQUEST, format!("invalid BIP39 mnemonic: {e}")),
            };

            let entropy = match BIP39Handler::mnemonic_entropy(phrase, language, body.passphrase.as_deref()) {
                Ok(entropy) => entropy,
                Err(e) => return error(StatusCode::BAD_REQUEST, format!("unable to derive BIP39 entropy: {e}")),
            };

            (
                indices.iter().map(u16::to_string).collect::<Vec<_>>().join(","),
                hex::encode(entropy),
            )
        }
        _ => {
            return error(StatusCode::BAD_REQUEST, "seed_source must be persistent, custom, or bip39");
        }
    };

    let lock = substrate_lock(name);
    let _guard = lock.lock().unwrap_or_else(|p| p.into_inner());

    let root = commands::substrate_root();

    if let Err(e) = std::fs::create_dir_all(&root) {
        return error(StatusCode::INTERNAL_SERVER_ERROR, format!("unable to access substrate root: {e}"));
    }

    if root.join(name).exists() {
        return error(StatusCode::CONFLICT, format!("substrate already exists: {name}"));
    }

    if let Err(e) = guarded("substrate creation", || {
        commands::qtm_create(name.to_string(), Some(indices), Some(entropy))
    }) {
        return e;
    }

    if let Err(e) = ensure_existing_substrate(name) {
        return e;
    }

    match substrate_json(name) {
        Ok(response) => json_response(StatusCode::CREATED, &response),
        Err(e) => e,
    }
}


fn load_wallet_substrate(name: &str) -> ApiResult<SubstrateResponse> {
    ensure_existing_substrate(name)?;
    substrate_json(name)
}

fn handle_get_wallet(name: String) -> HttpResponse {
    let lock = substrate_lock(&name);
    let _guard = lock.lock().unwrap_or_else(|p| p.into_inner());

    match load_wallet_substrate(&name) {
        Ok(substrate) => json_response(StatusCode::OK, &substrate),
        Err(e) => e,
    }
}

fn handle_open_wallet(name: String, activation: u64) -> HttpResponse {
    let lock = substrate_lock(&name);
    let _guard = lock.lock().unwrap_or_else(|p| p.into_inner());

    let substrate = match load_wallet_substrate(&name) {
        Ok(substrate) => substrate,
        Err(e) => return e,
    };

    if activation == 0 {
        return error(
            StatusCode::BAD_REQUEST,
            "open activation ordinal must be greater than zero",
        );
    }

    let record_path = if let Some(path) =
        commands::exile_path_at_activation(&name, activation)
    {
        path
    } else if let Some(path) =
        commands::event_path_at_activation(&name, activation)
    {
        path
    } else {
        return error(
            StatusCode::NOT_FOUND,
            format!(
                "no persisted transit or exile event at selected ordinal {activation}"
            ),
        );
    };

    let record = record_path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or_default()
        .to_string();

    let persisted = match guarded(
        "selected ordinal event load",
        || commands::load_event_at_activation(&name, activation),
    ) {
        Ok(event) => event,
        Err(e) => return e,
    };

    let (heritage, depth) = match persisted {
        qp_hd::PersistedEvent::Transit(event) => {
            (event.heritage, event.depth)
        }
        qp_hd::PersistedEvent::Exile(event) => {
            (event.heritage, event.depth)
        }
    };

    let payload = EventPayload::from_heritage(
        heritage,
        depth,
        Scale::Local,
    );

    let event = Some(payload_event_view(record, &payload));

    json_response(
        StatusCode::OK,
        &OpenResponse {
            substrate,
            event,
        },
    )
}


fn handle_get_event(name: String, activation: u64) -> HttpResponse {
    if !valid_substrate_name(&name) {
        return error(StatusCode::BAD_REQUEST, "invalid substrate name");
    }

    let lock = substrate_lock(&name);
    let _guard = lock.lock().unwrap_or_else(|p| p.into_inner());

    let substrate_path = match ensure_substrate_namespace(&name) {
        Ok(path) => path,
        Err(err) => return err,
    };

    let events_path = substrate_path.join("events");
    let entries = match std::fs::read_dir(&events_path) {
        Ok(entries) => entries,
        Err(_) => {
            return error(
                StatusCode::NOT_FOUND,
                format!("no persisted events for substrate {name}"),
            )
        }
    };

    let mut found: Option<PersistedEventSummary> = None;

    for entry in entries.flatten() {
        let record_path = entry.path();
        if !record_path.is_dir() {
            continue;
        }

        let record = entry.file_name().to_string_lossy().to_string();
        if !valid_record_name(&record) {
            continue;
        }

        let kind = if record.starts_with("exile_") { "exile" } else { "transit" };
        let read = |field: &str| -> Option<String> { read_trim(&record_path.join(field)) };

        let Some(activation_text) = read("manifold.activations") else {
            continue;
        };
        if activation_text.parse::<u64>().ok() != Some(activation) {
            continue;
        }

        let (
            Some(dimension),
            Some(structural_value),
            Some(retained_mass),
            Some(delta),
            Some(tau),
            Some(gross_work),
            Some(net_work),
            Some(commitment),
            Some(coordinate),
            Some(depth_contents),
        ) = (
            read("manifold.dimension"),
            read("manifold.structural_value"),
            read("manifold.retained_mass"),
            read("transition.delta"),
            read("transition.tau"),
            read("transition.gross_work"),
            read("transition.net_work"),
            read("qtm.commitment"),
            read("qtm.coordinate"),
            read("depth.objects"),
        ) else {
            continue;
        };

        let mirror_bytes = read("transition.mirror").unwrap_or_default();
        let depth_objects = depth_contents
            .lines()
            .filter(|line| !line.trim().is_empty())
            .count();

        let heritage = EventHeritageView {
            state: EventStateView {
                dimension: dimension.clone(),
                structural_value: structural_value.clone(),
                retained_mass: retained_mass.clone(),
                activations: activation,
            },
            transition: EventTransitionView {
                tau: tau.clone(),
                delta: delta.clone(),
                gross_work: gross_work.clone(),
                net_work: net_work.clone(),
                mirror_bytes,
            },
        };

        found = Some(PersistedEventSummary {
            kind: kind.to_string(),
            record,
            activation: activation_text,
            heritage,
            dimension,
            structural_value,
            depth_objects,
            retained_mass,
            delta,
            tau,
            gross_work,
            net_work,
            commitment,
            coordinate,
        });
    }

    match found {
        Some(summary) => json_response(StatusCode::OK, &summary),
        None => error(
            StatusCode::NOT_FOUND,
            format!("no persisted event at activation {activation}"),
        ),
    }
}

fn handle_list_events(name: String) -> HttpResponse {
    if !valid_substrate_name(&name) {
        return error(StatusCode::BAD_REQUEST, "invalid substrate name");
    }

    let lock = substrate_lock(&name);
    let _guard = lock.lock().unwrap_or_else(|p| p.into_inner());

    // Event history requires only the persisted substrate namespace.
    let substrate_path = match ensure_substrate_namespace(&name) {
        Ok(path) => path,
        Err(err) => return err,
    };

    let events_path = substrate_path.join("events");
    let mut events = Vec::new();

    if events_path.is_dir() {
        let entries = match std::fs::read_dir(&events_path) {
            Ok(entries) => entries,
            Err(e) => return error(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("unable to list persisted events: {e}"),
            ),
        };

        for entry in entries {
            let entry = match entry {
                Ok(entry) => entry,
                Err(e) => {
                    eprintln!("[event-store] entry_read_failed substrate={} error={}", name, e);
                    continue;
                }
            };

            let record_path = entry.path();
            if !record_path.is_dir() {
                continue;
            }

            let record = entry.file_name().to_string_lossy().to_string();
            if !valid_record_name(&record) {
                continue;
            }

            let kind = if record.starts_with("exile_") {
                "exile"
            } else {
                "transit"
            };

            // An incomplete record must not prevent other persisted events loading.
            let read = |field: &str| -> Option<String> {
                let value = read_trim(&record_path.join(field));
                if value.is_none() {
                    eprintln!(
                        "[event-store] incomplete_record substrate={} record={} missing={}",
                        name, record, field
                    );
                }
                value
            };

            let Some(activation) = read("manifold.activations") else {
                continue;
            };
            let Ok(activation_number) = activation.parse::<u64>() else {
                eprintln!(
                    "[event-store] invalid_activation substrate={} record={} value={}",
                    name, record, activation
                );
                continue;
            };

            let (
                Some(dimension),
                Some(structural_value),
                Some(retained_mass),
                Some(delta),
                Some(tau),
                Some(gross_work),
                Some(net_work),
                Some(commitment),
                Some(coordinate),
                Some(depth_contents),
            ) = (
                read("manifold.dimension"),
                read("manifold.structural_value"),
                read("manifold.retained_mass"),
                read("transition.delta"),
                read("transition.tau"),
                read("transition.gross_work"),
                read("transition.net_work"),
                read("qtm.commitment"),
                read("qtm.coordinate"),
                read("depth.objects"),
            ) else {
                continue;
            };

            // Older records may not contain the persisted mirror.
            let mirror_bytes = read("transition.mirror").unwrap_or_default();

            let depth_objects = depth_contents
                .lines()
                .filter(|line| !line.trim().is_empty())
                .count();

            let heritage = EventHeritageView {
                state: EventStateView {
                    dimension: dimension.clone(),
                    structural_value: structural_value.clone(),
                    retained_mass: retained_mass.clone(),
                    activations: activation_number,
                },
                transition: EventTransitionView {
                    tau: tau.clone(),
                    delta: delta.clone(),
                    gross_work: gross_work.clone(),
                    net_work: net_work.clone(),
                    mirror_bytes,
                },
            };

            events.push((
                activation_number,
                PersistedEventSummary {
                    kind: kind.to_string(),
                    record,
                    activation,
                    heritage,
                    dimension,
                    structural_value,
                    depth_objects,
                    retained_mass,
                    delta,
                    tau,
                    gross_work,
                    net_work,
                    commitment,
                    coordinate,
                },
            ));
        }
    }

    events.sort_by(|a, b| {
        a.0.cmp(&b.0)
            .then_with(|| a.1.record.cmp(&b.1.record))
    });

    let events = events.into_iter().map(|(_, event)| event).collect();

    json_response(
        StatusCode::OK,
        &EventStoreResponse {
            substrate: name,
            directory: substrate_path.display().to_string(),
            events_directory: events_path.display().to_string(),
            events,
            runtime: serialize_runtime(SystemTime::now()),
        },
    )
}

fn handle_list_event_payloads(name: String, record: String) -> HttpResponse {
let lock = substrate_lock(&name);
let _guard = lock.lock().unwrap_or_else(|p| p.into_inner());
let substrate_path = match ensure_existing_substrate(&name) {
Ok(p) => p,
Err(e) => return e,
};
if !valid_record_name(&record) {
return error(StatusCode::BAD_REQUEST, "invalid event record identifier");
}
let record_path = substrate_path.join("events").join(&record);
if !record_path.is_dir() {
return error(StatusCode::NOT_FOUND, format!("event record does not exist: {record}"));
}
let direction = if record.starts_with("event") { "transit_inputs" } else { "exile_outputs" };
let entries = match std::fs::read_dir(&record_path) {
Ok(e) => e,
Err(e) => return error(StatusCode::INTERNAL_SERVER_ERROR, format!("unable to read event record: {e}")),
};
let mut payloads = Vec::new();
for entry in entries {
let entry = match entry {
Ok(e) => e,
Err(e) => return error(StatusCode::INTERNAL_SERVER_ERROR, format!("unable to read payload entry: {e}")),
};
let network_path = entry.path();
if !network_path.is_dir() {
continue;
}
let network_id = entry.file_name().to_string_lossy().to_string();
let payload_path = network_path.join("payload");
if !payload_path.join("depth.path").is_file() || !payload_path.join("depth.objects").is_file() {
continue;
}
let depth = match read_persisted_depth(&payload_path) {
Ok(d) => d,
Err(e) => return e,
};
let selected = selected_network(&network_id);
let registered = selected.is_some();
let network_name = selected.map(|n| n.name).unwrap_or_else(|| network_id.clone());
payloads.push(PersistedPayloadEntry {
record: record.clone(),
direction: direction.to_string(),
network: PersistedPayloadNetwork { id: network_id, name: network_name, registered },
path: payload_path.display().to_string(),
depth_identifier: depth.path,
objects: depth.objects,
});
}
payloads.sort_by(|a, b| a.network.id.cmp(&b.network.id));
json_response(
StatusCode::OK,
&PersistedPayloadsResponse { substrate: name, record, directory: record_path.display().to_string(), payloads },
)
}
fn handle_list_activation_budgets(name: String, activation: u64) -> HttpResponse {
let lock = substrate_lock(&name);
let _guard = lock.lock().unwrap_or_else(|p| p.into_inner());
let substrate_path = match ensure_existing_substrate(&name) {
Ok(p) => p,
Err(e) => return e,
};
let directory = substrate_path.join("event").join(activation.to_string());
let mut budgets = Vec::new();
for network in registered_networks().networks {
let budget = match load_network_budget(&substrate_path, activation, &network.id) {
Ok(b) => b,
Err(e) => return e,
};
budgets.push(NetworkBudgetEntry { configured: budget.is_some(), network, activation, budget });
}
json_response(
StatusCode::OK,
&ActivationBudgetsResponse { substrate: name, activation, directory: directory.display().to_string(), budgets },
)
}
async fn handle_update_activation_network_budget(
name: String,
activation: u64,
network_id: String,
req: Request<Incoming>,
) -> HttpResponse {
let body: BudgetRequest = match parse_json_body(req).await {
Ok(b) => b,
Err(e) => return e,
};
let lock = substrate_lock(&name);
let _guard = lock.lock().unwrap_or_else(|p| p.into_inner());
let substrate_path = match ensure_existing_substrate(&name) {
Ok(p) => p,
Err(e) => return e,
};
let Some(network) = selected_network(&network_id) else {
return error(StatusCode::BAD_REQUEST, format!("unsupported network: {network_id}"));
};
let budget = match persist_network_budget(&substrate_path, activation, &network.id, &body) {
Ok(b) => b,
Err(e) => return e,
};
json_response(StatusCode::OK, &NetworkBudgetEntry { network, activation, configured: true, budget: Some(budget) })
}
/// POST /wallets/:name/transit
async fn handle_transit_wallet(name: String, req: Request<Incoming>) -> HttpResponse {
    let body: TransitRequest = match parse_json_body(req).await {
        Ok(body) => body,
        Err(e) => return e,
    };

    let lock = substrate_lock(&name);
    let _guard = lock.lock().unwrap_or_else(|p| p.into_inner());

    let substrate_path = match ensure_existing_substrate(&name) {
        Ok(path) => path,
        Err(e) => return e,
    };

    let preset = match body.network.as_deref() {
        Some(id) => match selected_network(id) {
            Some(network) => Some(network),
            None => {
                return error(StatusCode::BAD_REQUEST, format!("unsupported network: {id}"));
            }
        },
        None => None,
    };

    let purpose = body.purpose.or_else(|| preset.as_ref().map(|n| n.purpose)).unwrap_or(44);
    let coin = body.coin.or_else(|| preset.as_ref().map(|n| n.coin)).unwrap_or(0);
    let account = body.account.unwrap_or(0);
    let change = body.change.unwrap_or(0);
    let external = body.external.unwrap_or(0);

    let path = match body.path {
        Some(path) => {
            let trimmed = path.trim();
            if trimmed.is_empty() {
                return error(StatusCode::BAD_REQUEST, "path must not be empty");
            }
            Some(trimmed.to_string())
        }
        None => preset.as_ref().map(|n| n.path.clone()),
    };

    let network_id = body
        .network
        .as_deref()
        .or_else(|| preset.as_ref().map(|n| n.id.as_str()))
        .unwrap_or("default")
        .to_string();

    let selection = TransitSelection {
        network: Some(network_id.clone()),
        path,
        activation: body.activation,
        purpose,
        coin,
        account,
        change,
        external,
    };

    let payload = TotalMass::new(
        purpose as u128,
        coin as u128,
        account as u128,
        change as u128,
        external as u128,
    )
    .memorize();

    let event = match guarded("transit", || commands::qtm_transit(&name, payload, body.activation)) {
        Ok(event) => event,
        Err(e) => return e,
    };

    let activation = event.heritage.state.activations();
    let dimension = event.heritage.state.dimension();

    let record_path = match canonical_record_path(&substrate_path, "transit", activation, u128::from(dimension)) {
        Ok(path) => path,
        Err(e) => return e,
    };

    if let Err(e) = write_depth_payload(&record_path, &network_id, &event.depth) {
        return e;
    }

    let qtm = QtmResponse {
        commitment: hex::encode(event.qtm.commitment),
        coordinate: hex::encode(event.qtm.coordinate),
        sigma: event.qtm.sigma.to_string(),
        network: event.qtm.net_work.to_string(),
    };

    let event_payload = EventPayload::from_heritage(event.heritage, event.depth, Scale::Local);

    json_response(StatusCode::OK, &direction_response(event_payload, Some(selection), qtm))
}

#[cfg(feature = "bit-miner")]
fn load_wirepacket_entry(
    name: &str,
    activation: u64,
    network: &str,
    submission: u64,
) -> ApiResult<WirePacketEntry> {
    if submission == 0 {
        return Err(error(
            StatusCode::BAD_REQUEST,
            "submission must be greater than zero",
        ));
    }

    let bytes = commands::load_wirepackets(
        name,
        activation,
        network,
        submission,
    )
    .map_err(|e| {
        let status = match e.kind() {
            ErrorKind::NotFound => StatusCode::NOT_FOUND,
            ErrorKind::InvalidInput => StatusCode::BAD_REQUEST,
            _ => StatusCode::INTERNAL_SERVER_ERROR,
        };

        error(
            status,
            format!(
                "unable to load WirePackets submission {submission}: {e}"
            ),
        )
    })?;

    if bytes.len() as u64 > WIREPACKETS_MAX_BYTES {
        return Err(error(
            StatusCode::PAYLOAD_TOO_LARGE,
            "WirePackets submission exceeds size limit",
        ));
    }

    let packets = decode_wirepackets(&bytes).map_err(|e| {
        error(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("invalid WirePackets submission {submission}: {e}"),
        )
    })?;

    let path = commands::wirepackets_file_path(
        name,
        activation,
        network,
        submission,
    );

    let packet_entries = wire_packet_value_entries(&packets);

    Ok(WirePacketEntry {
        unit: submission,
        submission,
        name: submission.to_string(),
        path: path.display().to_string(),
        persisted: true,
        bytes: bytes.len() as u64,
        packet_count: packet_entries.len(),
        packets: packet_entries,
    })
}

#[cfg(feature = "bit-miner")]
fn load_wirepackets(
    name: &str,
    activation: u64,
    network: &str,
) -> ApiResult<WirePacketsResponse> {
    validate_wirepackets_scope(name, network)?;

    let lock = substrate_lock(name);
    let _guard = lock.lock().unwrap_or_else(|p| p.into_inner());

    let substrate_path = ensure_existing_substrate(name)?;

    let wirepackets_dir = commands::substrate_root()
        .join(name)
        .join("activations")
        .join(activation.to_string())
        .join("network")
        .join(network)
        .join("wirepackets");

    let budget = load_network_budget(
        &substrate_path,
        activation,
        network,
    )?;

    let submission_count = budget
        .as_ref()
        .map(|budget| budget.max_events)
        .unwrap_or(0);

    let capacity = usize::try_from(submission_count).map_err(|_| {
        error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "WirePackets submission count exceeds platform capacity",
        )
    })?;

    let mut submissions = Vec::with_capacity(capacity);

    let mut total_bytes = 0u64;
    let mut persisted_count = 0u64;

    if let Some(budget) = budget.as_ref() {
        // Unit zero remains structural through the precision.
        // Only actual submissions are collected here.
        for submission in 1..=budget.max_events {
            match load_wirepacket_entry(
                name,
                activation,
                network,
                submission,
            ) {
                Ok(entry) => {
                    total_bytes = total_bytes
                        .checked_add(entry.bytes)
                        .ok_or_else(|| {
                            error(
                                StatusCode::PAYLOAD_TOO_LARGE,
                                "combined WirePackets size overflow",
                            )
                        })?;

                    if total_bytes > WIREPACKETS_MAX_BYTES {
                        return Err(error(
                            StatusCode::PAYLOAD_TOO_LARGE,
                            format!(
                                "combined WirePackets exceeds {}-byte limit",
                                WIREPACKETS_MAX_BYTES,
                            ),
                        ));
                    }

                    persisted_count += 1;
                    submissions.push(entry);
                }

                Err(response)
                    if response.status() == StatusCode::NOT_FOUND =>
                {
                    let path = commands::wirepackets_file_path(
                        name,
                        activation,
                        network,
                        submission,
                    );

                    submissions.push(WirePacketEntry {
                        unit: submission,
                        submission,
                        name: submission.to_string(),
                        path: path.display().to_string(),
                        persisted: false,
                        bytes: 0,
                        packet_count: 0,
                        packets: Vec::new(),
                    });
                }

                Err(response) => return Err(response),
            }
        }
    }

    let exists = persisted_count > 0;

    Ok(WirePacketsResponse {
        substrate: name.to_owned(),
        activation,
        network: network.to_owned(),
        scope: "activation",
        path: wirepackets_dir.display().to_string(),
        exists,
        bytes: exists.then_some(total_bytes),
        file_route: Some(format!(
            "/wallets/{name}/activations/{activation}/networks/{network}/wirepackets/file"
        )),
        budget,
        unit_count: submission_count,
        submission_count,
        persisted_count,
        submissions,
    })
}

#[cfg(feature = "bit-miner")]
fn handle_get_wirepackets(
    name: String,
    activation: u64,
    network: String,
) -> HttpResponse {
    match load_wirepackets(&name, activation, &network) {
        Ok(response) => json_response(StatusCode::OK, &response),
        Err(response) => response,
    }
}


#[cfg(feature = "bit-miner")]
fn handle_get_wirepackets_file(
    name: String,
    activation: u64,
    network: String,
) -> HttpResponse {
    // Load the complete budget-defined submission structure.
    // This loader owns validation, locking, budget completeness,
    // persistence detection, decoding, and byte accounting.
    let response = match load_wirepackets(
        &name,
        activation,
        &network,
    ) {
        Ok(response) => response,
        Err(response) => return response,
    };

    // Only actual persisted submissions contribute binary data.
    // Unit 0 is structural and is never included.
    let mut combined = Vec::new();

    for submission in response.submissions {
        if submission.submission == 0 || !submission.persisted {
            continue;
        }

        let path = PathBuf::from(&submission.path);

        let bytes = match std::fs::read(&path) {
            Ok(bytes) => bytes,
            Err(e) => {
                return error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    format!(
                        "unable to read WirePackets submission {}: {e}",
                        submission.submission,
                    ),
                );
            }
        };

        // The loaded file must agree with the loader's persisted
        // byte count. Detect changes between loader and binary read.
        if bytes.len() as u64 != submission.bytes {
            return error(
                StatusCode::CONFLICT,
                format!(
                    "WirePackets submission {} changed during loading: expected {} bytes, found {}",
                    submission.submission,
                    submission.bytes,
                    bytes.len(),
                ),
            );
        }

        let next_size = match (combined.len() as u64)
            .checked_add(bytes.len() as u64)
        {
            Some(size) => size,
            None => {
                return error(
                    StatusCode::PAYLOAD_TOO_LARGE,
                    "combined WirePackets size overflow",
                );
            }
        };

        if next_size > WIREPACKETS_MAX_BYTES {
            return error(
                StatusCode::PAYLOAD_TOO_LARGE,
                format!(
                    "combined WirePackets exceeds {}-byte limit",
                    WIREPACKETS_MAX_BYTES,
                ),
            );
        }

        combined.extend_from_slice(&bytes);
    }

    if combined.is_empty() {
        return error(
            StatusCode::NOT_FOUND,
            "no persisted WirePackets submissions found",
        );
    }

    bytes_response(
        StatusCode::OK,
        "application/octet-stream",
        combined,
    )
}






#[cfg(feature = "bit-miner")]
async fn handle_start_bitminer(
    name: String,
    activation: u64,
    network: String,
    request: ObservationStartRequest,
) -> HttpResponse {
    if let Err(response) =
        validate_bitminer_scope(&name, &network)
    {
        return response;
    }

    if let Err(response) =
        ensure_existing_substrate(&name)
    {
        return response;
    }

    let flow = match request
        .flow
        .trim()
        .to_ascii_lowercase()
        .as_str()
    {
        "receive" => Flow::Receive,

        "change" => {
            let persisted = match guarded(
                "observation flow event lookup",
                || {
                    commands::load_event_at_activation(
                        &name,
                        activation,
                    )
                },
            ) {
                Ok(event) => event,
                Err(response) => return response,
            };

            let delta = match persisted {
                qp_hd::PersistedEvent::Transit(event) => {
                    event.heritage.transition.delta
                }
                qp_hd::PersistedEvent::Exile(event) => {
                    event.heritage.transition.delta
                }
            };

            Flow::Change(delta)
        }

        _ => {
            return error(
                StatusCode::BAD_REQUEST,
                "flow must be receive or change",
            );
        }
    };

    let flow_key = match &flow {
        Flow::Receive => "receive".to_string(),
        Flow::Change(delta) => format!("change:{delta}"),
    };

    let key = bitminer_key(
        &name,
        activation,
        &network,
        &flow_key,
    );

    // Collect completed runtimes before checking for duplicates.
    reap_completed_bitminers().await;

    // Serialize duplicate checking, initialization and registration.
    let mut runtimes = bit_miner_processes().lock().await;

    let (running, _) = live_bitminer(
        &runtimes,
        &key,
    );

    if running {
        return json_response(
            StatusCode::OK,
            &BitMinerStartResponse {
                substrate: name,
                activation,
                network,
                pid: None,
                already_running: true,
                message: format!(
                    "Bitcoin runtime is already running with {flow_key} flow"
                ),
            },
        );
    }

    // Initialize the library-owned runtime and its EventBlock.
    let runtime =
        match bit_miner::BitcoinEventBlockRuntime::initialize(
            activation,
            name.clone(),
            network.clone(),
            flow,
        ) {
            Ok(runtime) => runtime,

            Err(runtime_error) => {
                return error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    format!(
                        "unable to initialize Bitcoin EventBlock: {runtime_error}"
                    ),
                );
            }
        };

    // Preserve the flow captured by the library pipeline.
    let captured_flow = runtime.flow();

    // Keep the exact EventBlock exposed by this runtime.
    let event_block = Arc::clone(&runtime.event_block);

    // Run the observation loop owned by bit-miner.
    let task = tokio::spawn(runtime.run());

    // Register the EventBlock, supervisor task and captured flow.
    runtimes.insert(
        key,
        BitcoinRuntime {
            event_block,
            task,
            captured_flow,
        },
    );

    json_response(
        StatusCode::OK,
        &BitMinerStartResponse {
            substrate: name,
            activation,
            network,
            pid: None,
            already_running: false,
            message: format!(
                "in-process Bitcoin runtime started with {flow_key} flow"
            ),
        },
    )
}




async fn handle_get_bitminer_status(
    name: String,
    activation: u64,
    network: String,
    flow: String,
) -> HttpResponse {
    if let Err(response) =
        validate_bitminer_scope(&name, &network)
    {
        return response;
    }

    if let Err(response) =
        ensure_existing_substrate(&name)
    {
        return response;
    }

    let parsed_flow = match parse_bit_miner_flow(&flow) {
        Ok(flow) => flow,
        Err(message) => {
            return error(
                StatusCode::BAD_REQUEST,
                message,
            );
        }
    };

    let flow_key = match &parsed_flow {
        Flow::Receive => "receive".to_string(),
        Flow::Change(delta) => format!("change:{delta}"),
    };

    let (running, pid) = match bitminer_process_state(
        &name,
        activation,
        &network,
        &flow_key,
    )
    .await
    {
        Ok(state) => state,
        Err(response) => return response,
    };

    let log_path = match commands::bit_log_path(
        &name,
        activation,
        &network,
        &parsed_flow,
    ) {
        Ok(path) => path,
        Err(e) => {
            return error(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("unable to resolve bit-miner log path: {e}"),
            );
        }
    };

    let event_path = commands::event_path_at_activation(
        &name,
        activation,
    )
    .map(|path| path.display().to_string());

    let last_error = if running {
        None
    } else {
        bitminer_log_tail(&log_path)
    };

    json_response(
        StatusCode::OK,
        &BitMinerStatusResponse {
            substrate: name,
            activation,
            network,
            running,
            pid,
            path: event_path.clone(),
            event_path,
            log_path: log_path.display().to_string(),
            clips: active_clips(activation),
            runtime: serialize_runtime(SystemTime::now()),
            error: last_error,
        },
    )
}



#[cfg(feature = "bit-miner")]
async fn handle_stop_bitminer(
    name: String,
    activation: u64,
    network: String,
    flow: String,
) -> HttpResponse {
    if let Err(response) = validate_bitminer_scope(&name, &network) {
        return response;
    }

    if let Err(response) = ensure_existing_substrate(&name) {
        return response;
    }

    // Parse the requested flow to identify the exact runtime.
    let parsed_flow = match parse_bit_miner_flow(&flow) {
        Ok(flow) => flow,
        Err(message) => {
            return error(StatusCode::BAD_REQUEST, message);
        }
    };

    let requested_flow_key = match &parsed_flow {
        Flow::Receive => "receive".to_string(),
        Flow::Change(delta) => format!("change:{delta}"),
    };

    let key = bitminer_key(
        &name,
        activation,
        &network,
        &requested_flow_key,
    );

    // Remove only the runtime registered for this flow.
    let runtime = {
        let mut runtimes = bit_miner_processes().lock().await;
        runtimes.remove(&key)
    };

    let Some(runtime) = runtime else {
        return json_response(
            StatusCode::OK,
            &BitMinerStopResponse {
                substrate: name,
                activation,
                network,
                was_running: false,
                stopped: false,
                pid: None,
                message: format!(
                    "no bit-miner runtime is registered for {requested_flow_key} flow"
                ),
            },
        );
    };

    // Recover the flow captured by this runtime's pipeline.
    let BitcoinRuntime {
        event_block,
        task,
        captured_flow,
    } = runtime;

    let flow_key = match captured_flow.into_flow() {
        Flow::Receive => "receive".to_string(),
        Flow::Change(delta) => format!("change:{delta}"),
    };

    if task.is_finished() {
        // Retain the mempool before dropping EventBlock.
        let mempool = {
            let event_block = event_block.lock().await;

            event_block
                .pipeline()
                .miner()
                .mempool()
                .clone()
        };

        payload::store_bitcoin_mempool(
            &name,
            activation,
            &network,
            &flow_key,
            mempool,
        );

        let _ = task.await;

        return json_response(
            StatusCode::OK,
            &BitMinerStopResponse {
                substrate: name,
                activation,
                network,
                was_running: false,
                stopped: false,
                pid: None,
                message: format!(
                    "bit-miner {flow_key} runtime had already exited; mempool retained"
                ),
            },
        );
    }

    // Abort only the selected runtime.
    task.abort();

    let task_result = task.await;

    // Preserve this runtime's transactions before releasing EventBlock.
    let mempool = {
        let event_block = event_block.lock().await;

        event_block
            .pipeline()
            .miner()
            .mempool()
            .clone()
    };

    payload::store_bitcoin_mempool(
        &name,
        activation,
        &network,
        &flow_key,
        mempool,
    );

    match task_result {
        Ok(Ok(())) => {}

        Ok(Err(runtime_error)) => {
            eprintln!(
                "Bit-miner {flow_key} runtime returned an error while stopping: {runtime_error}"
            );
        }

        Err(join_error) if join_error.is_cancelled() => {}

        Err(join_error) if join_error.is_panic() => {
            return error(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!(
                    "Bit-miner {flow_key} runtime panicked: {join_error}"
                ),
            );
        }

        Err(join_error) => {
            return error(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!(
                    "unable to stop Bit-miner {flow_key} runtime: {join_error}"
                ),
            );
        }
    }

    json_response(
        StatusCode::OK,
        &BitMinerStopResponse {
            substrate: name,
            activation,
            network,
            was_running: true,
            stopped: true,
            pid: None,
            message: format!(
                "bit-miner {flow_key} runtime stopped; mempool retained"
            ),
        },
    )
}


#[cfg(feature = "bit-miner")]
fn handle_get_bitminer_log(
    name: String,
    activation: u64,
    network: String,
    flow: String,
) -> HttpResponse {
    if let Err(response) =
        validate_bitminer_scope(&name, &network)
    {
        return response;
    }

    if let Err(response) =
        ensure_existing_substrate(&name)
    {
        return response;
    }

    let parsed_flow = match parse_bit_miner_flow(&flow) {
        Ok(flow) => flow,
        Err(message) => {
            return error(
                StatusCode::BAD_REQUEST,
                message,
            );
        }
    };

    let path = match commands::bit_log_path(
        &name,
        activation,
        &network,
        &parsed_flow,
    ) {
        Ok(path) => path,
        Err(e) => {
            return error(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("unable to resolve bit-miner log path: {e}"),
            );
        }
    };

    let bytes = match std::fs::read(&path) {
        Ok(bytes) => bytes,
        Err(e) => {
            let status = if e.kind() == ErrorKind::NotFound {
                StatusCode::NOT_FOUND
            } else {
                StatusCode::INTERNAL_SERVER_ERROR
            };

            return error(
                status,
                format!("unable to read bit-miner log: {e}"),
            );
        }
    };

    let start = bytes.len().saturating_sub(BITMINER_LOG_MAX_BYTES);
    let body = String::from_utf8_lossy(&bytes[start..]).into_owned();

    let mut response = bytes_response(
        StatusCode::OK,
        "text/plain; charset=utf-8",
        body,
    );

    response.headers_mut().insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("no-store"),
    );

    response
}

async fn handle_list_bitcoin_observations(name: String, activation: u64) -> HttpResponse {
    if !valid_substrate_name(&name) {
        return error(StatusCode::BAD_REQUEST, "invalid substrate name");
    }
    if let Err(e) = ensure_existing_substrate(&name) {
        return e;
    }

    match bitminer_process_list(&name, activation).await {
        Ok(pipelines) => json_response(
            StatusCode::OK,
            &BitMinerProcessListResponse { substrate: name, activation, pipelines },
        ),
        Err(e) => e,
    }
}

async fn handle_get_payload_board(name: String, activation: u64) -> HttpResponse {
    let miner = match bitminer_process_state_any(&name, activation).await {
        Ok(miner) => miner,
        Err(e) => return e,
    };

    let lock = substrate_lock(&name);
    let _guard = lock.lock().unwrap_or_else(|p| p.into_inner());

    match build_payload_board(&name, activation, None, miner) {
        Ok(board) => json_response(StatusCode::OK, &board),
        Err(e) => e,
    }
}



/// POST /wallets/:name/receive
/// POST /wallets/:name/exile
async fn handle_exile_wallet(
    name: String,
    request: Option<ReceiveRequest>,
) -> HttpResponse {
    let is_receive_request = request.is_some();
    let lock = substrate_lock(&name);

    // --- resolve amount + flow, send, receive (under lock) ---
    let (amount, constant_delta, constant_activation, event) = {
        let _guard = lock.lock().unwrap_or_else(|p| p.into_inner());

        if let Err(e) = ensure_existing_substrate(&name) {
            return e;
        }

        let (amount, requested_flow) = match request {
            Some(body) => {
                if body.amount == 0 || body.ordinal == 0 {
                    return error(
                        StatusCode::BAD_REQUEST,
                        "amount and ordinal must be greater than zero",
                    );
                }
                if body.ordinal > body.amount {
                    return error(
                        StatusCode::BAD_REQUEST,
                        format!(
                            "ordinal exceeds receive amount: maximum={}",
                            body.amount
                        ),
                    );
                }

                let flow = match body.flow.trim().to_ascii_lowercase().as_str() {
                    "receive" => Flow::Receive,
                    "change" => Flow::Change(0), // delta filled after send
                    _ => {
                        return error(
                            StatusCode::BAD_REQUEST,
                            "flow must be receive or change",
                        );
                    }
                };

                (body.ordinal, Some(flow))
            }
            None => {
                let activation = match guarded("activation lookup", || {
                    commands::load_activation(&name)
                }) {
                    Ok(a) if a > 0 => a,
                    Ok(_) => {
                        return error(
                            StatusCode::NOT_FOUND,
                            "no persisted activation exists",
                        );
                    }
                    Err(e) => return e,
                };
                (activation, None)
            }
        };

        let transaction = match guarded("receive", || {
            QuantumTransaction::send(&name, amount)
        }) {
            Ok(tx) => tx,
            Err(e) => return e,
        };

        // send() guarantees an Exile constant (balanced from Transit, or existing Exile)
        let (constant_delta, constant_activation) = match &transaction.constant {
            qp_hd::PersistedEvent::Exile(event) => (
                event.heritage.transition.delta,
                event.heritage.state.activations(),
            ),
            qp_hd::PersistedEvent::Transit(_) => {
                return error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "QuantumTransaction::send returned a transit constant; expected exile provenance",
                );
            }
        };

        let flow = match requested_flow {
            Some(Flow::Change(_)) => Flow::Change(constant_delta),
            Some(flow) => flow,
            None => Flow::Receive,
        };

        // Receive FIRST. Do not touch network data before this.
        let event = match guarded("receive", || {
            transaction.receive(&name, flow)
        }) {
            Ok(event) => event,
            Err(e) => return e,
        };

        (amount, constant_delta, constant_activation, event)
    };

    let post_activation = event.heritage.state.activations();

    // QTM / frame come from the *receive* event
    let qtm = QtmResponse {
        commitment: hex::encode(event.qtm.commitment),
        coordinate: hex::encode(event.qtm.coordinate),
        sigma: event.qtm.sigma.to_string(),
        network: event.qtm.net_work.to_string(),
    };

    let transaction_response = QuantumTransactionResponse {
        amount,
        qtm: qtm_frame(qtm.clone()),
        constant: "exile".to_string(),
        constant_delta: constant_delta.to_string(),
    };

    let payload = EventPayload::from_heritage(
        event.heritage,
        event.depth,
        Scale::Local,
    );

    // Network recovery AFTER receive.
    // derive_network_data already differentiates Transit vs Exile — no extra matching here.
    // amount is body.ordinal on the receive path and the persisted activation on the pure-exile path.
    let (persisted_event, networks) =
        match derive_network_data(&name, amount).await {
            Ok(result) => result,
            Err(e) => return e,
        };

    if networks.is_empty() {
        return error(
            StatusCode::CONFLICT,
            format!(
                "persisted event has no network: activation={constant_activation}"
            ),
        );
    }

    // Pure exile (no request body) — direction response only
    if !is_receive_request {
        return json_response(
            StatusCode::OK,
            &direction_response(payload, None, qtm),
        );
    }

    // Receive path — build derivations from the recovered networks
    let mut derivations = Vec::with_capacity(networks.len());

    for network in &networks {
        let response = handle_derive_submission(
            name.clone(),
            network.clone(),
            &persisted_event,
        )
        .await;

        if !response.status().is_success() {
            return response;
        }

        let body = match response.into_body().collect().await {
            Ok(body) => body.to_bytes(),
            Err(e) => {
                return error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    format!("unable to read derivation response: {e}"),
                );
            }
        };

        match serde_json::from_slice::<Value>(&body) {
            Ok(value) => derivations.push(value),
            Err(e) => {
                return error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    format!("unable to parse derivation response: {e}"),
                );
            }
        }
    }

    let derivation = Some(if derivations.len() == 1 {
        derivations.remove(0)
    } else {
        json!(derivations)
    });

    json_response(
        StatusCode::OK,
        &ReceiveResponse {
            substrate: name,
            post_activation,
            networks,
            frame: QuantumTransactionFrame {
                quantum_transaction: transaction_response,
                event: event_map_response(payload, qtm),
            },
            derivation,
        },
    )
}

/// GET /wallets/:name/exile/depth
fn handle_exile_depth(name: String) -> HttpResponse {
    let lock = substrate_lock(&name);
    let _guard = lock.lock().unwrap_or_else(|p| p.into_inner());

    let substrate_path = match ensure_existing_substrate(&name) {
        Ok(path) => path,
        Err(e) => return e,
    };

    let record_path = match latest_record_path(&substrate_path, "exile_") {
        Ok(path) => path,
        Err(e) => return e,
    };

    let record = record_path.file_name().and_then(|name| name.to_str()).unwrap_or_default().to_string();

    let entries = match std::fs::read_dir(&record_path) {
        Ok(entries) => entries,
        Err(e) => {
            return error(StatusCode::INTERNAL_SERVER_ERROR, format!("unable to read exile payloads: {e}"));
        }
    };

    let mut payloads = Vec::new();

    for entry in entries {
        let entry = match entry {
            Ok(entry) => entry,
            Err(e) => {
                return error(StatusCode::INTERNAL_SERVER_ERROR, format!("unable to read exile network: {e}"));
            }
        };

        let network_path = entry.path();
        if !network_path.is_dir() {
            continue;
        }

        let network_id = entry.file_name().to_string_lossy().into_owned();
        let payload_path = network_path.join("payload");

        if !payload_path.join("depth.path").is_file() || !payload_path.join("depth.objects").is_file() {
            continue;
        }

        let depth = match read_persisted_depth(&payload_path) {
            Ok(depth) => depth,
            Err(e) => return e,
        };

        let selected = selected_network(&network_id);
        let registered = selected.is_some();
        let network_name = selected.map(|network| network.name).unwrap_or_else(|| network_id.clone());

        payloads.push(PersistedPayloadEntry {
            record: record.clone(),
            direction: "exile_outputs".to_string(),
            network: PersistedPayloadNetwork { id: network_id, name: network_name, registered },
            path: payload_path.display().to_string(),
            depth_identifier: depth.path,
            objects: depth.objects,
        });
    }

    payloads.sort_by(|a, b| a.network.id.cmp(&b.network.id));

    json_response(
        StatusCode::OK,
        &PersistedPayloadsResponse {
            substrate: name,
            record,
            directory: record_path.display().to_string(),
            payloads,
        },
    )
}

async fn handle_get_payload_board_for_network(
    name: String,
    activation: u64,
    network: String,
) -> HttpResponse {
    if !valid_observation_network_id(&network) {
        return error(
            StatusCode::BAD_REQUEST,
            "invalid network identifier for payload board",
        );
    }

    let miner = match bitminer_process_state_network_any(
        &name,
        activation,
        &network,
    )
    .await
    {
        Ok(miner) => miner,
        Err(e) => return e,
    };

    let lock = substrate_lock(&name);
    let _guard = lock.lock().unwrap_or_else(|p| p.into_inner());

    match build_payload_board(
        &name,
        activation,
        Some(network.as_str()),
        miner,
    ) {
        Ok(board) => json_response(StatusCode::OK, &board),
        Err(e) => e,
    }
}



// ---------- Hyper Route Dispatcher ----------
async fn dispatch(req: Request<Incoming>) -> HttpResponse {
    let method = req.method().clone();

    if method == Method::OPTIONS {
        return handle_preflight();
    }

    if method == Method::GET && req.uri().path().trim_end_matches('/') == "/electrum" {
        return handle_electrum_websocket(req).await;
    }

    let raw = req.uri().path().to_owned();
    let path = match raw.trim_end_matches('/') {
        "" => "/",
        path => path,
    };

    let segments: Vec<&str> = path.trim_start_matches('/')
    .split('/')
    .filter(|s| !s.is_empty())
    .collect();

let flow = req.uri().query().and_then(|query| {
    query.split('&').find_map(|parameter| {
        parameter
            .strip_prefix("flow=")
            .map(|value| {
                value
                    .replace("%3A", ":")
                    .replace("%3a", ":")
            })
    })
});

match (method, segments.as_slice()) {
        // ---------- General ----------
        (Method::GET, ["health"]) => handle_health(),
        (Method::GET, ["networks"]) => handle_list_networks(),


        // ---------- Wallets / Substrates ----------
        (Method::GET, ["wallets"]) => handle_list_wallets().await,
        (Method::HEAD, ["wallets"]) => handle_head_wallets(),
        (Method::POST, ["wallets"]) => handle_create_wallet(req).await,
        (Method::GET, ["wallets", name]) => handle_get_wallet((*name).to_string()),
        (Method::GET, ["wallets", name, "events"]) => handle_list_events((*name).to_string()),
        (Method::GET, ["wallets", name, "activations", act, "event"]) =>
            match parse_u64_param(act, "activation") {
                Ok(a) => handle_get_event((*name).to_string(), a),
                Err(e) => e,
            },
        (Method::GET, ["wallets", name, "events", record, "payloads"]) =>
            handle_list_event_payloads((*name).to_string(), (*record).to_string()),

        // ---------- Activation-Derived Networks ----------
        (Method::GET, ["wallets", name, "activations", act, "networks"]) =>
            match parse_u64_param(act, "activation") {
                Ok(a) => {
                    #[cfg(feature = "bit-miner")]
                    { handle_get_activation_networks((*name).to_string(), a).await }
                    #[cfg(not(feature = "bit-miner"))]
                    { error(StatusCode::NOT_IMPLEMENTED, "network derivation requires bit-miner") }
                }
                Err(e) => e,
            },

        // ---------- Activation Open ----------
        (Method::GET, ["wallets", name, "activations", act, "open"]) =>
            match parse_u64_param(act, "activation") {
                Ok(a) => handle_open_wallet((*name).to_string(), a),
                Err(e) => e,
            },

        // ---------- Transit / Receive / Exile ----------
        (Method::POST, ["wallets", name, "transit"]) =>
            handle_transit_wallet((*name).to_string(), req).await,

        (Method::POST, ["wallets", name, "receive"]) =>
            match parse_json_body::<ReceiveRequest>(req).await {
                Ok(body) => handle_exile_wallet((*name).to_string(), Some(body)).await,
                Err(e) => e,
            },

        (Method::GET, ["wallets", name, "exile", "depth"]) =>
            handle_exile_depth((*name).to_string()),

        (Method::POST, ["wallets", name, "exile"]) =>
            handle_exile_wallet((*name).to_string(), None).await,

        // ---------- Activation Budgets ----------
        (Method::GET, ["wallets", name, "activations", act, "budgets"]) =>
            match parse_u64_param(act, "activation") {
                Ok(a) => handle_list_activation_budgets((*name).to_string(), a),
                Err(e) => e,
            },

        (Method::PUT, ["wallets", name, "activations", act, "budgets", net]) =>
            match parse_u64_param(act, "activation") {
                Ok(a) => handle_update_activation_network_budget((*name).to_string(), a, (*net).to_string(), req).await,
                Err(e) => e,
            },

        // ---------- Bitcoin Observations ----------
        (Method::GET, ["wallets", name, "activations", act, "observations"]) =>
            match parse_u64_param(act, "activation") {
                Ok(a) => handle_list_bitcoin_observations((*name).to_string(), a).await,
                Err(e) => e,
            },

        // ---------- Activation Payload Board ----------
        (Method::GET, ["wallets", name, "activations", act, "payload-board"]) =>
            match parse_u64_param(act, "activation") {
                Ok(a) => handle_get_payload_board((*name).to_string(), a).await,
                Err(e) => e,
            },

        // ---------- Network Observation Status ----------
        (Method::GET, ["wallets", name, "activations", act, "networks", net, "observation"]) =>
    match (parse_u64_param(act, "activation"), flow.clone()) {
        (Ok(a), Some(flow)) => {
            handle_get_bitminer_status(
                (*name).to_string(),
                a,
                (*net).to_string(),
                flow,
            ).await
        }
        (Err(e), _) => e,
        (_, None) => error(
            StatusCode::BAD_REQUEST,
            "missing required flow query parameter",
        ),
    },

        // ---------- Start Bitcoin Observation ----------
    (Method::POST, ["wallets", name, "activations", act, "networks", net, "observation"]) =>
    match (parse_u64_param(act, "activation"), parse_json_body::<ObservationStartRequest>(req).await) {
        (Ok(a), Ok(body)) => handle_start_bitminer((*name).to_string(), a, (*net).to_string(), body).await,
        (Err(e), _) | (_, Err(e)) => e,
    },


        // ---------- Stop Bitcoin Observation ----------
        (Method::DELETE, ["wallets", name, "activations", act, "networks", net, "observation"]) =>
    match (parse_u64_param(act, "activation"), flow.clone()) {
        (Ok(a), Some(flow)) => {
            handle_stop_bitminer(
                (*name).to_string(),
                a,
                (*net).to_string(),
                flow,
            ).await
        }
        (Err(e), _) => e,
        (_, None) => error(
            StatusCode::BAD_REQUEST,
            "missing required flow query parameter",
        ),
    },

        // ---------- Observation Log ----------
        (Method::GET, ["wallets", name, "activations", act, "networks", net, "observation", "log"]) =>
    match (parse_u64_param(act, "activation"), flow.clone()) {
        (Ok(a), Some(flow)) => {
            handle_get_bitminer_log(
                (*name).to_string(),
                a,
                (*net).to_string(),
                flow,
            )
        }
        (Err(e), _) => e,
        (_, None) => error(
            StatusCode::BAD_REQUEST,
            "missing required flow query parameter",
        ),
    },

        // ---------- Wirepackets ----------
        (Method::GET, ["wallets", name, "activations", act, "networks", net, "wirepackets"]) =>
            match parse_u64_param(act, "activation") {
                Ok(a) => handle_get_wirepackets((*name).to_string(), a, (*net).to_string()),
                Err(e) => e,
            },
            
        // ---------- Submission Inputs ----------
(
    Method::GET,
    [
        "wallets",
        name,
        "activations",
        act,
        "networks",
        net,
        "wirepackets",
        submission,
        "inputs",
    ],
) => {
    match parse_u64_param(act, "activation") {
        Ok(activation) => {
            match parse_u64_param(submission, "submission") {
                Ok(submission) => {
                    handle_get_submission_inputs(
                        (*name).to_string(),
                        activation,
                        (*net).to_string(),
                        submission,
                    )
                }
                Err(e) => e,
            }
        }
        Err(e) => e,
    }
},


 // ---------- Submission PSBT ----------
(Method::GET, ["wallets", name, "activations", act, "networks", net, "wirepackets", submission, "psbt"]) => {
    match (parse_u64_param(act, "activation"), parse_u64_param(submission, "submission")) {
        (Ok(activation), Ok(submission)) => handle_get_submission_psbt((*name).to_string(), activation, (*net).to_string(), submission),
        (Err(e), _) | (_, Err(e)) => e,
    }
},



// ---------- Submission Sighash Types ----------
#[cfg(feature = "bit-miner")]
(
    Method::GET,
    [
        "wallets",
        name,
        "activations",
        act,
        "networks",
        net,
        "wirepackets",
        submission,
        "sighash-types",
    ],
) => {
    match (
        parse_u64_param(act, "activation"),
        parse_u64_param(submission, "submission"),
        flow.clone(),
    ) {
        (Ok(activation), Ok(submission), Some(flow)) => {
            handle_get_sighash_types(
                (*name).to_string(),
                activation,
                (*net).to_string(),
                flow,
                submission,
            )
            .await
        }
        (Err(response), _, _) => response,
        (_, Err(response), _) => response,
        (_, _, None) => error(
            StatusCode::BAD_REQUEST,
            "missing required flow query parameter",
        ),
    }
},

// ---------- Running Bitcoin Mempool ----------
#[cfg(feature = "bit-miner")]
(
    Method::GET,
    [
        "wallets",
        name,
        "activations",
        act,
        "networks",
        net,
        "mempool",
    ],
) => {
    match (parse_u64_param(act, "activation"), flow.clone()) {
        (Ok(activation), Some(flow)) => {
            handle_get_bitcoin_mempool(
                (*name).to_string(),
                activation,
                (*net).to_string(),
                flow,
            )
            .await
        }
        (Err(response), _) => response,
        (_, None) => error(
            StatusCode::BAD_REQUEST,
            "missing required flow query parameter",
        ),
    }
},


// ---------- Signed Bitcoin Transaction ----------
#[cfg(feature = "bit-miner")]
(Method::GET, [
    "wallets", name, "activations", act, "networks", net,
    "wirepackets", submission, "transaction",
]) => {
    match (
        parse_u64_param(act, "activation"),
        parse_u64_param(submission, "submission"),
    ) {
        (Ok(activation), Ok(submission)) => {
            handle_get_signed_bitcoin_transaction(
                (*name).to_string(),
                activation,
                (*net).to_string(),
                submission,
            )
        }
        (Err(e), _) | (_, Err(e)) => e,
    }
},


#[cfg(feature = "bit-miner")]
(Method::POST, [
    "wallets", name, "activations", act, "networks", net,
    "wirepackets", submission, "psbt", "sign",
]) => {
    match (
        parse_u64_param(act, "activation"),
        parse_u64_param(submission, "submission"),
        flow.clone(),
        parse_json_body::<SignTransactionRequest>(req).await,
    ) {
        (Ok(activation), Ok(submission), Some(flow), Ok(request)) => {
            handle_transaction_sign(
                (*name).to_string(),
                activation,
                (*net).to_string(),
                flow,
                submission,
                request,
            )
            .await
        }
        (Err(response), _, _, _)
        | (_, Err(response), _, _)
        | (_, _, _, Err(response)) => response,

        (_, _, None, _) => error(
            StatusCode::BAD_REQUEST,
            "missing required flow query parameter",
        ),
    }
},


        // ---------- Wirepacket File ----------
        (Method::GET, ["wallets", name, "activations", act, "networks", net, "wirepackets", "file"]) =>
            match parse_u64_param(act, "activation") {
                Ok(a) => handle_get_wirepackets_file((*name).to_string(), a, (*net).to_string()),
                Err(e) => e,
            },
      

        // ---------- Network Payload Board ----------
        (Method::GET, ["wallets", name, "activations", act, "networks", net, "payload-board"]) =>
            match parse_u64_param(act, "activation") {
                Ok(a) => handle_get_payload_board_for_network((*name).to_string(), a, (*net).to_string()).await,
                Err(e) => e,
            },

        // ---------- Generic Network Submission Value ----------
        #[cfg(feature = "bit-miner")]
        (Method::GET, ["wallets", name, "activations", act, "networks", net, field]) =>
            match parse_u64_param(act, "activation") {
                Ok(a) => handle_get_submission_value((*name).to_string(), a, (*net).to_string(), (*field).to_string()),
                Err(e) => e,
            },

        // ---------- Not Found ----------
        _ => error(StatusCode::NOT_FOUND, "route not found"),
    }
}

//---------- Bit-Miner Child Worker ---------- */

#[cfg(feature = "bit-miner")]
fn parse_bit_miner_flow(
    value: &str,
) -> Result<qp_hd::qp44::Flow, String> {
    use qp_hd::qp44::Flow;

    let value = value.trim();

    if value.eq_ignore_ascii_case("receive") {
        return Ok(Flow::Receive);
    }

    if let Some((operation, delta)) = value.split_once(':') {
        if operation.eq_ignore_ascii_case("change") {
            let delta = delta
                .parse::<u128>()
                .map_err(|_| {
                    format!("invalid Flow::Change delta: {delta}")
                })?;

            return Ok(Flow::Change(delta));
        }
    }

    Err(format!(
        "invalid flow '{value}'; expected 'receive' or 'change:<u128>'"
    ))
}

#[cfg(feature = "bit-miner")]
fn run_bit_miner(args: &[String]) -> ! {
    use bit_miner::observestream::{
        MempoolSpaceStream,
        MempoolStreamMode,
    };

    // -------------------------------------------------------------
    // Caller configuration
    // -------------------------------------------------------------

    let activation = args
        .first()
        .expect("missing activation")
        .parse::<u64>()
        .expect("invalid activation");

    let substrate = args
        .get(1)
        .expect("missing substrate")
        .clone();

    let network = args
        .get(2)
        .expect("missing network")
        .clone();

    let flow_arg = args
        .get(3)
        .expect("missing flow argument")
        .clone();

    // Validate the caller-supplied flow before starting the worker.
    if let Err(error) = parse_bit_miner_flow(&flow_arg) {
        eprintln!("bit-miner: {error}");
        std::process::exit(2);
    }

    // -------------------------------------------------------------
    // Validate Bitcoin network
    // -------------------------------------------------------------

    if !valid_observation_network_id(&network)
        || !is_bitcoin_network_id(&network)
    {
        eprintln!(
            "bit-miner: invalid Bitcoin network ID: {network}"
        );

        std::process::exit(2);
    }

    // -------------------------------------------------------------
    // Initialize pipeline
    // -------------------------------------------------------------

    let mut pipeline =
        bit_miner::BitcoinObservationPipeline::new(
            activation,
            &substrate,
            &network,
        )
        .unwrap_or_else(|error| {
            eprintln!(
                "bit-miner: pipeline initialization failed: {error}"
            );

            std::process::exit(1);
        });

    let pipeline_network = pipeline.network();

    if selected_network(pipeline_network).is_none() {
        eprintln!(
            "bit-miner: pipeline network is not registered: \
             {pipeline_network}"
        );

        std::process::exit(2);
    }

    eprintln!(
        "bit-miner: pipeline ready \
         substrate={substrate} \
         activation={activation} \
         network={pipeline_network} \
         flow={flow_arg}"
    );

    // -------------------------------------------------------------
    // Runtime
    // -------------------------------------------------------------

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("bit-miner runtime initialization failed");

    runtime.block_on(async move {
        loop {
            let source = BitcoinObservationSource::mempool_space(activation);

let mut observation_stream =
    match MempoolSpaceStream::connect(
        source,
        MempoolStreamMode::TransactionIds,
    )
    .await
    {
                    Ok(stream) => stream,

                    Err(error) => {
                        eprintln!(
                            "bit-miner: stream connection failed: {error}"
                        );

                        continue;
                    }
                };

            loop {
                // Construct a fresh Flow for each observation.
                // This avoids requiring Flow to implement Copy or Clone.
                let flow = parse_bit_miner_flow(&flow_arg)
                    .expect("validated flow became invalid");

                match observation_stream
                    .stream(
                        &substrate,
                        &mut pipeline,
                        flow,
                    )
                    .await
                {
                    Ok(Ok(Some(_))) => {
                        eprintln!(
                            "bit-miner: transaction processed \
                             substrate={substrate} \
                             activation={activation}"
                        );
                    }

                    Ok(Ok(None)) => {}

                    Ok(Err(error)) => {
                        eprintln!(
                            "bit-miner: pipeline error: {error}"
                        );
                    }

                    Err(error) => {
                        eprintln!(
                            "bit-miner: stream disconnected: {error}"
                        );

                        break;
                    }
                }
            }
        }
    });

    unreachable!(
        "bit-miner stream loop is intentionally persistent"
    );
}

fn resolve_home() {
#[cfg(windows)]
{
if std::env::var_os("HOME").filter(|v| !v.is_empty()).is_none() {
if let Some(profile) = std::env::var_os("USERPROFILE") {
unsafe {
std::env::set_var("HOME", profile);
}
}
}
}
}
fn main() {
resolve_home();
#[cfg(feature = "bit-miner")]
{
let _ = rustls::crypto::ring::default_provider().install_default();
let args: Vec<String> = std::env::args().collect();
if args.get(1).map(String::as_str) == Some("--bit-miner") {
run_bit_miner(&args[2..]);
}
}
#[cfg(not(feature = "bit-miner"))]
{
if std::env::args().nth(1).as_deref() == Some("--bit-miner") {
eprintln!("this qtm-api build does not include the bit-miner feature");
std::process::exit(2);
}
}
tokio::runtime::Builder::new_multi_thread()
.enable_all()
.build()
.expect("failed to build tokio runtime")
.block_on(serve());
}

async fn serve() {
    // Start the Electrum TCP server immediately.
    // It runs concurrently with the HTTP server below.
    let electrum_port = electrum_port();
    let electrum_address = format!("0.0.0.0:{electrum_port}");

    let electrum_listener = TcpListener::bind(&electrum_address)
        .await
        .unwrap_or_else(|e| {
            panic!(
                "failed to bind qtm-api Electrum TCP listener at {electrum_address}: {e}"
            )
        });

    let electrum_local_address = electrum_listener
        .local_addr()
        .expect("Electrum listener address unavailable");

    println!(
        "qtm-api Electrum TCP listener bound at {}",
        electrum_local_address
    );

    tokio::spawn(async move {
        if let Err(e) = serve_electrum(electrum_listener).await {
            eprintln!("Electrum TCP server stopped: {e}");
        }
    });

    // Initialize substrate storage.
    let root = commands::substrate_root();
    println!("substrate_root={}", root.display());

    std::fs::create_dir_all(&root).unwrap_or_else(|e| {
        panic!(
            "failed to initialize substrate root {}: {e}",
            root.display()
        )
    });

    // Discover existing substrates.
    let mut discovered = Vec::new();

    match std::fs::read_dir(&root) {
        Ok(entries) => {
            for entry in entries {
                let entry = match entry {
                    Ok(entry) => entry,
                    Err(e) => {
                        eprintln!("substrate_entry_error: {e}");
                        continue;
                    }
                };

                if !entry.path().is_dir() {
                    continue;
                }

                let name = entry.file_name().to_string_lossy().into_owned();

                if valid_substrate_name(&name) {
                    discovered.push(name);
                }
            }
        }
        Err(e) => eprintln!(
            "substrate_discovery_failed root={} error={}",
            root.display(),
            e
        ),
    }

    discovered.sort();

    println!("substrates_discovered={}", discovered.len());

    for substrate in discovered {
        let commitment = read_trim(
            &root.join(&substrate).join("qtm.commitment")
        )
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| "unavailable".to_string());

        println!("substrate={substrate} commitment={commitment}");
    }

    // Start the HTTP server.
    let port = std::env::var("PORT")
        .ok()
        .and_then(|value| value.parse::<u16>().ok())
        .filter(|port| *port != 0)
        .unwrap_or(8080);

    let http_address = format!("0.0.0.0:{port}");

    let listener = TcpListener::bind(&http_address)
        .await
        .unwrap_or_else(|e| {
            panic!(
                "failed to bind qtm-api HTTP listener at {http_address}: {e}"
            )
        });

    println!(
        "qtm-api Hyper HTTP/1 listener bound at {}",
        listener
            .local_addr()
            .expect("HTTP listener address unavailable")
    );

    println!("qtm-api Electrum TCP endpoint: {electrum_local_address}");
    println!("qtm-api Electrum WebSocket endpoint: /electrum");

    loop {
        let (stream, _) = match listener.accept().await {
            Ok(connection) => connection,
            Err(e) => {
                eprintln!("HTTP accept error: {e}");
                continue;
            }
        };

        tokio::spawn(async move {
            let io = TokioIo::new(stream);

            let service = service_fn(|req: Request<Incoming>| async move {
                Ok::<_, Infallible>(dispatch(req).await)
            });

            if let Err(e) = http1::Builder::new()
                .serve_connection(io, service)
                .with_upgrades()
                .await
            {
                eprintln!("HTTP/1 connection error: {e}");
            }
        });
    }
}
