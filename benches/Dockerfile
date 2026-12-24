FROM rust:1
RUN cargo install oha --locked
WORKDIR /cotenant
COPY Cargo.toml Cargo.lock ./
COPY src src
COPY examples examples
COPY benches/server benches/server
WORKDIR benches/server
RUN cargo build --release --target-dir /without
RUN cargo build --release --target-dir /with --features cotenant
