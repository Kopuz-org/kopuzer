//! Generates the hub's protobuf messages from `kopuzer-proto` with pure-Rust `protox`.

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let root = "../kopuzer-proto/proto";
    let protos = [
        "kopuzer/v1/auth.proto",
        "kopuzer/v1/jam.proto",
        "kopuzer/v1/library.proto",
        "kopuzer/v1/locker.proto",
        "kopuzer/v1/remote.proto",
        "kopuzer/v1/social.proto",
    ];
    let descriptors = protox::compile(protos, [root])?;
    prost_build::Config::new().compile_fds(descriptors)?;
    println!("cargo:rerun-if-changed={root}");
    Ok(())
}
