# bnPALN Oracle 2 - Binance/Bitstamp Price Feeds
FROM rust:1.75-slim as builder

# Install system dependencies
RUN apt-get update && apt-get install -y \
    pkg-config \
    libssl-dev \
    ca-certificates \
    && rm -rf /var/lib/apt/lists/*

# Set working directory
WORKDIR /app

# Copy Cargo files
COPY Cargo.toml Cargo.lock ./

# Copy source code
COPY oracle/ ./oracle/

# Build the oracle
RUN cargo build --release --bin oracle

# Runtime stage
FROM debian:bookworm-slim

# Install runtime dependencies
RUN apt-get update && apt-get install -y \
    ca-certificates \
    libssl3 \
    && rm -rf /var/lib/apt/lists/*

# Create app user
RUN useradd -r -s /bin/false oracle

# Copy binary
COPY --from=builder /app/target/release/oracle /usr/local/bin/oracle

# Set ownership
RUN chown oracle:oracle /usr/local/bin/oracle

# Switch to app user
USER oracle

# Health check
HEALTHCHECK --interval=30s --timeout=10s --start-period=5s --retries=3 \
  CMD curl -f http://localhost:8080/health || exit 1

# Expose port
EXPOSE 8080

# Start oracle
CMD ["oracle"]
