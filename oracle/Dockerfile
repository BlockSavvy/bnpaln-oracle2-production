# bnPALN Oracle Service - Rust Production Build
FROM rustlang/rust:nightly-slim AS builder

# Install build dependencies
RUN apt-get update && apt-get install -y \
    pkg-config \
    libssl-dev \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# Copy workspace files (all services needed for workspace build)
COPY Cargo.toml Cargo.lock ./
COPY libs/ ./libs/
COPY services/ ./services/
COPY infra/configs/ ./config/

# Build only the oracle service from the full workspace
RUN cargo build --release --bin bnpaln-oracle

# Runtime image
FROM debian:bookworm-slim AS runtime

# Install runtime dependencies
RUN apt-get update && apt-get install -y \
    ca-certificates \
    libssl3 \
    curl \
    && rm -rf /var/lib/apt/lists/*

# Create app user
RUN useradd --create-home --shell /bin/bash app

WORKDIR /app

# Copy binary
COPY --from=builder /app/target/release/bnpaln-oracle /usr/local/bin/bnpaln-oracle

# Copy config files
COPY --from=builder /app/config/ /app/config/

# Create config directory and set permissions
RUN mkdir -p /app/config && chown -R app:app /app

USER app

EXPOSE 8080

# Health check
HEALTHCHECK --interval=30s --timeout=10s --start-period=90s --retries=3 \
  CMD curl -f http://localhost:8080/health || exit 1

CMD ["sh", "-c", "bnpaln-oracle --oracle-id ${ORACLE_ID} --port 8080"]
