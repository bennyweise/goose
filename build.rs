fn main() -> Result<(), Box<dyn std::error::Error>> {
    #[cfg(feature = "gaggle")]
    {
        let protoc = protoc_bin_vendored::protoc_bin_path()?;
        std::env::set_var("PROTOC", protoc);

        tonic_build::configure()
            .build_server(true)
            .build_client(true)
            .compile_protos(&["proto/gaggle.proto"], &["proto"])?;
    }

    Ok(())
}
