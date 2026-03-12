fn main() -> Result<(), Box<dyn std::error::Error>> {
    tonic_build::configure()
        .build_server(false)
        .compile(
            &[
                "proto/google/bytestream/bytestream.proto",
                "proto/google/longrunning/operations.proto",
                "proto/build/bazel/remote/execution/v2/remote_execution.proto",
            ],
            &["proto"],
        )?;
    Ok(())
}
