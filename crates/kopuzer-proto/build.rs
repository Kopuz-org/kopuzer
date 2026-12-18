//! Compiles all kopuzer protobuf definitions with pure-Rust `protox` so no
//! external `protoc` binary is required in CI, Docker, or Nix builds.

fn main() -> Result<(), Box<dyn std::error::Error>> {
    use prost::Message;

    let out_dir = std::path::PathBuf::from(std::env::var("OUT_DIR")?);
    let protos = [
        "proto/kopuzer/v1/auth.proto",
        "proto/kopuzer/v1/sync.proto",
        "proto/kopuzer/v1/remote.proto",
        "proto/kopuzer/v1/jam.proto",
        "proto/kopuzer/v1/locker.proto",
        "proto/kopuzer/v1/family.proto",
        "proto/kopuzer/v1/metadata.proto",
        "proto/kopuzer/v1/stats.proto",
        "proto/kopuzer/v1/social.proto",
        "proto/kopuzer/v1/library.proto",
        "proto/kopuzer/v1/pairing.proto",
        "proto/kopuzer/v1/backup.proto",
        "proto/kopuzer/v1/scrobble.proto",
    ];
    let descriptors = protox::compile(protos, ["proto"])?;
    std::fs::write(
        out_dir.join("kopuzer_descriptor.bin"),
        descriptors.encode_to_vec(),
    )?;
    tonic_build::configure().compile_fds(descriptors)?;

    for proto in protos {
        println!("cargo:rerun-if-changed={proto}");
    }
    Ok(())
}
