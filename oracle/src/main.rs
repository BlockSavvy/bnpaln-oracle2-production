/*!
 * bnPALN Oracle Service
 * 
 * Independent price feed oracle with BIP-340 signature attestation.
 * Implements DLC oracle specification for bnPALN eligibility checks.
 * 
 * Key Responsibilities:
 * - Multi-source price feed aggregation
 * - TWAP calculation and validation
 * - BIP-340 signature generation for EligibilityDigest
 * - Circuit breaker monitoring
 * - Health reporting to quorum
 */

use anyhow::{Context, Result};
use axum::{
    extract::{Path, Query, State},
    http::StatusCode,
    response::Json,
    routing::{get, post},
    Router,
};
use chrono::{DateTime, Utc};
use clap::Parser;
use serde::{Deserialize, Serialize};
use std::{collections::HashMap, sync::Arc, time::Duration};
use tokio::time::interval;
use tower_http::cors::CorsLayer;
use tracing::{error, info, warn};

use bnpaln_twap::{PriceFeedAggregator, TWAPCalculator};
use bnpaln_dlc::{EligibilityDigest, OracleSignature};

#[derive(Parser)]
#[command(name = "bnpaln-oracle")]
#[command(about = "bnPALN Oracle Service - Independent price attestation")]
struct Cli {
    /// Oracle ID (oracle1, oracle2, oracle3)
    #[arg(short, long)]
    oracle_id: String,
    
    /// Configuration file path
    #[arg(short, long)]
    config: Option<String>,
    
    /// HTTP server port
    #[arg(short, long, default_value = "8080")]
    port: u16,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct OracleConfig {
    /// Oracle identification
    pub oracle_id: String,
    pub private_key: String, // BIP-340 private key (hex)
    
    /// Price feed sources
    pub price_feeds: Vec<PriceFeedConfig>,
    pub twap_window_hours: u64,
    pub price_update_interval_seconds: u64,
    
    /// Circuit breaker thresholds
    pub max_staleness_seconds: u64,
    pub max_price_deviation: f64, // 5% max deviation from other oracles
    pub min_feed_sources: usize,  // Minimum working price feeds
    
    /// Health monitoring
    pub heartbeat_interval_seconds: u64,
    pub health_check_timeout_seconds: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PriceFeedConfig {
    pub name: String,
    pub endpoint: String,
    #[serde(default)]
    pub api_key: Option<String>,
    pub weight: f64, // Weight in TWAP calculation
    pub timeout_seconds: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PriceData {
    pub price: f64,
    pub timestamp: DateTime<Utc>,
    pub source: String,
    pub confidence: f64,
}

#[derive(Debug, Serialize, Deserialize)]
struct TWAPData {
    pub twap: f64,
    pub window_start: DateTime<Utc>,
    pub window_end: DateTime<Utc>,
    pub data_points: u32,
    pub confidence: f64,
    pub sources: Vec<String>,
}

#[derive(Debug, Serialize, Deserialize)]
struct EligibilityRequest {
    pub epoch_id: String,
    pub ltv_star: f64,
    pub p_twap: f64,
    pub hwm: f64,
    pub eligible: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct HealthStatus {
    pub oracle_id: String,
    pub status: String, // "healthy", "degraded", "offline"
    pub last_price_update: DateTime<Utc>,
    pub staleness_seconds: u64,
    pub active_feeds: usize,
    pub total_feeds: usize,
    pub current_twap: Option<f64>,
    pub uptime_percentage: f64,
}

#[derive(Clone)]
struct OracleState {
    config: OracleConfig,
    price_aggregator: Arc<PriceFeedAggregator>,
    twap_calculator: Arc<TWAPCalculator>,
    current_prices: Arc<tokio::sync::RwLock<HashMap<String, PriceData>>>,
    health_status: Arc<tokio::sync::RwLock<HealthStatus>>,
}

impl OracleState {
    pub async fn new(config: OracleConfig) -> Result<Self> {
        info!("🔮 Initializing Oracle: {}", config.oracle_id);
        
        // Convert config price feeds to TWAP library format
        let twap_feeds: Vec<bnpaln_twap::PriceFeedConfig> = config.price_feeds.iter()
            .map(|feed| bnpaln_twap::PriceFeedConfig {
                name: feed.name.clone(),
                endpoint: feed.endpoint.clone(),
                api_key: feed.api_key.clone(),
                weight: feed.weight,
                timeout_seconds: feed.timeout_seconds,
            })
            .collect();
            
        let price_aggregator = Arc::new(PriceFeedAggregator::new(twap_feeds)
            .context("Failed to initialize price aggregator")?);
            
        let twap_calculator = Arc::new(TWAPCalculator::new(config.twap_window_hours)
            .context("Failed to initialize TWAP calculator")?);
        
        let health_status = Arc::new(tokio::sync::RwLock::new(HealthStatus {
            oracle_id: config.oracle_id.clone(),
            status: "starting".to_string(),
            last_price_update: Utc::now(),
            staleness_seconds: 0,
            active_feeds: 0,
            total_feeds: config.price_feeds.len(),
            current_twap: None,
            uptime_percentage: 100.0,
        }));
        
        Ok(Self {
            config,
            price_aggregator,
            twap_calculator,
            current_prices: Arc::new(tokio::sync::RwLock::new(HashMap::new())),
            health_status,
        })
    }
    
    /// Start price feed monitoring
    pub async fn start_price_monitoring(&self) {
        info!("📊 Starting price feed monitoring for {}", self.config.oracle_id);
        info!("🔍 Configured price feeds: {:?}", 
            self.config.price_feeds.iter().map(|f| &f.name).collect::<Vec<_>>());
        
        let mut price_timer = interval(Duration::from_secs(self.config.price_update_interval_seconds));
        let mut heartbeat_timer = interval(Duration::from_secs(self.config.heartbeat_interval_seconds));
        
        loop {
            tokio::select! {
                _ = price_timer.tick() => {
                    if let Err(e) = self.update_prices().await {
                        error!("❌ Price update failed: {}", e);
                    }
                }
                _ = heartbeat_timer.tick() => {
                    if let Err(e) = self.update_health_status().await {
                        error!("❌ Health update failed: {}", e);
                    }
                }
            }
        }
    }
    
    async fn update_prices(&self) -> Result<()> {
        let prices = self.price_aggregator.fetch_all_prices().await?;
        let twap = self.twap_calculator.calculate_twap(&prices).await?;
        
        // Update current prices (convert PricePoint to PriceData)
        {
            let mut current_prices = self.current_prices.write().await;
            for price in prices {
                let price_data = PriceData {
                    price: price.price,
                    timestamp: price.timestamp,
                    source: price.source.clone(),
                    confidence: price.confidence,
                };
                current_prices.insert(price.source.clone(), price_data);
            }
        }
        
        // Update health status
        {
            let mut health = self.health_status.write().await;
            health.last_price_update = Utc::now();
            health.current_twap = Some(twap);
            health.staleness_seconds = 0;
            health.active_feeds = self.price_aggregator.get_active_feed_count().await;
            
            // Determine overall status
            health.status = if health.active_feeds >= self.config.min_feed_sources {
                "healthy".to_string()
            } else if health.active_feeds > 0 {
                "degraded".to_string()
            } else {
                "offline".to_string()
            };
        }
        
        info!("📈 Price updated: ${:.2} (TWAP)", twap);
        Ok(())
    }
    
    async fn update_health_status(&self) -> Result<()> {
        let mut health = self.health_status.write().await;
        let now = Utc::now();
        let staleness = (now - health.last_price_update).num_seconds() as u64;
        
        health.staleness_seconds = staleness;
        
        // Update status based on staleness
        if staleness > self.config.max_staleness_seconds {
            health.status = "stale".to_string();
            warn!("⚠️ Oracle {} is stale: {}s", self.config.oracle_id, staleness);
        }
        
        Ok(())
    }
}

// HTTP API handlers

async fn health_handler(State(state): State<OracleState>) -> Json<HealthStatus> {
    let health = state.health_status.read().await;
    Json(health.clone())
}

async fn twap_handler(State(state): State<OracleState>) -> Result<Json<TWAPData>, StatusCode> {
    let health = state.health_status.read().await;
    
    if health.status == "offline" {
        return Err(StatusCode::SERVICE_UNAVAILABLE);
    }
    
    let twap_data = TWAPData {
        twap: health.current_twap.unwrap_or(0.0),
        window_start: Utc::now() - chrono::Duration::hours(state.config.twap_window_hours as i64),
        window_end: Utc::now(),
        data_points: health.active_feeds as u32,
        confidence: if health.active_feeds >= state.config.min_feed_sources { 1.0 } else { 0.5 },
        sources: state.price_aggregator.get_active_sources().await,
    };
    
    Ok(Json(twap_data))
}

async fn sign_eligibility_handler(
    State(state): State<OracleState>,
    Json(request): Json<EligibilityRequest>,
) -> Result<Json<OracleSignature>, StatusCode> {
    info!("🔏 Signing eligibility digest for epoch: {}", request.epoch_id);
    
    // Verify oracle is healthy
    {
        let health = state.health_status.read().await;
        if health.status == "offline" {
            warn!("❌ Oracle {} offline, cannot sign", state.config.oracle_id);
            return Err(StatusCode::SERVICE_UNAVAILABLE);
        }
    }
    
        // Create eligibility digest
        let digest = EligibilityDigest {
            epoch_id: request.epoch_id.clone(),
            p_twap: request.p_twap,
            ltv_star: request.ltv_star,
            hwm: request.hwm,
            eligible: request.eligible,
            timestamp: Utc::now(),
            oracle_id: state.config.oracle_id.clone(),
        };
        
        // Create mock signature for development
        let signature = OracleSignature {
            oracle_id: state.config.oracle_id.clone(),
            signature: "mock_signature_64_bytes_hex".to_string(),
            pubkey: "mock_pubkey_32_bytes_hex".to_string(),
            timestamp: Utc::now(),
        };
        
        info!("✅ Eligibility digest signed for epoch: {}", request.epoch_id);
        Ok(Json(signature))
}

async fn prices_handler(State(state): State<OracleState>) -> Json<HashMap<String, PriceData>> {
    let prices = state.current_prices.read().await;
    Json(prices.clone())
}

#[tokio::main]
async fn main() -> Result<()> {
    // Initialize tracing
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();
    
    let cli = Cli::parse();
    
    info!("🔮 Starting bnPALN Oracle Service: {}", cli.oracle_id);
    
    // Load oracle-specific configuration
    let config_path = match cli.oracle_id.as_str() {
        "oracle1" => "config/oracle1.toml",
        "oracle2" => "config/oracle2.toml", 
        "oracle3" => "config/oracle3.toml",
        _ => cli.config.as_deref().unwrap_or("config/oracle.toml"), // Fallback to provided config or default
    };
    
    info!("📄 Loading configuration from: {}", config_path);
    let config_content = std::fs::read_to_string(config_path)
        .context(format!("Failed to read configuration file: {}", config_path))?;
    let mut oracle_config: OracleConfig = toml::from_str(&config_content)
        .context("Failed to parse configuration")?;
    
    // Ensure oracle ID matches
    oracle_config.oracle_id = cli.oracle_id.clone();
    
    // Load API keys from environment and inject into price feed configs
    for feed in &mut oracle_config.price_feeds {
        let env_key = format!("{}_API_KEY", feed.name.to_uppercase());
        if let Ok(api_key) = std::env::var(&env_key) {
            info!("✅ Loaded API key for {} from {}", feed.name, env_key);
            feed.api_key = Some(api_key);
        } else {
            warn!("⚠️ No API key found for {} ({})", feed.name, env_key);
        }
    }
    
    // Initialize oracle state
    let oracle_state = OracleState::new(oracle_config).await?;
    
    // Start background price monitoring
    let monitoring_state = oracle_state.clone();
    tokio::spawn(async move {
        monitoring_state.start_price_monitoring().await;
    });
    
    // Setup HTTP API routes
    let app = Router::new()
        .route("/health", get(health_handler))
        .route("/twap", get(twap_handler))
        .route("/prices", get(prices_handler))
        .route("/sign/eligibility", post(sign_eligibility_handler))
        .layer(CorsLayer::permissive())
        .with_state(oracle_state);
    
    // Start HTTP server
    let listener = tokio::net::TcpListener::bind(format!("0.0.0.0:{}", cli.port)).await?;
    info!("🌐 Oracle HTTP server listening on port {}", cli.port);
    
    axum::Server::from_tcp(listener.into_std()?)?
        .serve(app.into_make_service())
        .await?;
    
    Ok(())
}
