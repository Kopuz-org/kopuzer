//! Generated Protobuf + Tonic gRPC contract for `kopuzer`.

pub mod v1 {
    tonic::include_proto!("kopuzer.v1");
}

/// Encoded protobuf `FileDescriptorSet` for gRPC server reflection.
pub const FILE_DESCRIPTOR_SET: &[u8] =
    include_bytes!(concat!(env!("OUT_DIR"), "/kopuzer_descriptor.bin"));
