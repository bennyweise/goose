fn main() -> Result<(), Box<dyn std::error::Error>> {
    #[cfg(feature = "gaggle")]
    tonic_build::configure()
        .build_server(true)
        .build_client(true)
        .compile_protos(&["proto/gaggle.proto"], &["proto"])?;

    Ok(())
}
