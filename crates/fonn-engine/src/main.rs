fn main() {
    println!(
        "fonn-engine {} (protocol {})",
        env!("CARGO_PKG_VERSION"),
        fonn_protocol::PROTOCOL_VERSION
    );
}
