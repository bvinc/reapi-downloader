use anyhow::{Context, Result};
use clap::{Parser, ValueEnum};
use std::str::FromStr;
use std::time::{Duration, Instant};
use tokio::time::sleep;
use tokio_stream::StreamExt;
use tonic::metadata::{MetadataKey, MetadataValue};
use tonic::transport::Channel;
use tonic::{Request, Status};

extern crate prost_types;

// Import generated proto code
pub mod google {
    pub mod bytestream {
        tonic::include_proto!("google.bytestream");
    }
    pub mod longrunning {
        tonic::include_proto!("google.longrunning");
    }
    pub mod rpc {
        tonic::include_proto!("google.rpc");
    }
}

pub mod build {
    pub mod bazel {
        pub mod remote {
            pub mod execution {
                pub mod v2 {
                    tonic::include_proto!("build.bazel.remote.execution.v2");
                }
            }
        }
        pub mod semver {
            tonic::include_proto!("build.bazel.semver");
        }
    }
}

use build::bazel::remote::execution::v2::content_addressable_storage_client::ContentAddressableStorageClient;
use build::bazel::remote::execution::v2::{compressor, BatchReadBlobsRequest, Digest};
use google::bytestream::byte_stream_client::ByteStreamClient;
use google::bytestream::ReadRequest;

/// Download method to use for fetching blobs
#[derive(Debug, Clone, Copy, Default, ValueEnum)]
enum DownloadMethod {
    /// Use ByteStream API (streaming, good for large files)
    #[default]
    Bytestream,
    /// Use BatchReadBlobs API (single request, good for small files)
    Batch,
}

#[derive(Parser, Debug)]
struct Args {
    /// The gRPC endpoint (e.g., http://localhost:8980)
    #[arg(short, long)]
    endpoint: String,

    /// The Digest string in format "HASH/SIZE"
    #[arg(long)]
    digest: String,

    /// Optional instance name (e.g., "default", "main")
    #[arg(short, long, default_value = "")]
    instance_name: String,

    /// Enable ZSTD compression (requests compressed-blobs/zstd)
    #[arg(short = 'c', long)]
    compress: bool,

    /// Add custom headers in format "Key:Value". Can be used multiple times.
    /// Example: -H "Authorization: Bearer token" -H "x-build-id: 123"
    #[arg(short = 'H', long = "header")]
    headers: Vec<String>,

    /// Rate limit in KB/s (e.g., 10 for 10 KB/s). If not set, no rate limiting.
    #[arg(short = 'r', long)]
    rate_limit: Option<u64>,

    /// Download method: bytestream (streaming) or batch (BatchReadBlobs)
    #[arg(short = 'm', long, value_enum, default_value_t = DownloadMethod::Bytestream)]
    method: DownloadMethod,
}

#[tokio::main]
async fn main() -> Result<()> {
    // Initialize logging
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();

    let args = Args::parse();

    // 1. Parse Digest
    let parts: Vec<&str> = args.digest.split('/').collect();
    if parts.len() != 2 {
        anyhow::bail!("Digest must be in format HASH/SIZE");
    }
    let hash = parts[0];
    let expected_size_uncompressed: i64 = parts[1].parse().context("Failed to parse size")?;

    // 2. Parse Headers
    // We parse them *before* connecting to ensure they are valid.
    let mut parsed_headers = Vec::new();
    for header_str in args.headers {
        let split: Vec<&str> = header_str.splitn(2, ':').collect();
        if split.len() != 2 {
            anyhow::bail!("Header '{}' is malformed. Must be 'Key:Value'", header_str);
        }

        let key = MetadataKey::from_str(split[0].trim())
            .with_context(|| format!("Invalid Header Key: {}", split[0]))?;
        let val = MetadataValue::from_str(split[1].trim())
            .with_context(|| format!("Invalid Header Value: {}", split[1]))?;

        parsed_headers.push((key, val));
    }

    println!("Connecting to endpoint: {}", args.endpoint);
    if !parsed_headers.is_empty() {
        println!("Injecting {} custom header(s).", parsed_headers.len());
    }

    // 3. Connect Channel & Build Client with Interceptor
    let channel = Channel::from_shared(args.endpoint.clone())?
        .concurrency_limit(256) // Max concurrent requests the client allows
        .initial_stream_window_size(65535 * 32)
        .initial_connection_window_size(65535 * 32)
        .http2_keep_alive_interval(Duration::from_secs(60))
        .keep_alive_while_idle(true)
        .connect()
        .await
        .context("Failed to connect to gRPC endpoint")?;

    println!(
        "Download method: {}",
        match args.method {
            DownloadMethod::Bytestream => "ByteStream API",
            DownloadMethod::Batch => "BatchReadBlobs API",
        }
    );

    // Rate limiting: bytes per second (convert from KB/s)
    let bytes_per_sec = args.rate_limit.map(|kb| kb * 1024);
    if let Some(rate) = args.rate_limit {
        println!("Rate limiting enabled: {} KB/s", rate);
    }

    let start_time = Instant::now();
    let total_bytes_received: usize;

    match args.method {
        DownloadMethod::Bytestream => {
            // Create interceptor for ByteStream client
            let interceptor = move |mut req: Request<()>| -> Result<Request<()>, Status> {
                for (k, v) in &parsed_headers {
                    req.metadata_mut().insert(k.clone(), v.clone());
                }
                Ok(req)
            };

            let mut client = ByteStreamClient::with_interceptor(channel, interceptor);

            // Construct Resource Name for ByteStream
            let blob_type = if args.compress {
                "compressed-blobs/zstd"
            } else {
                "blobs"
            };

            let resource_name = if args.instance_name.is_empty() {
                format!("{}/{}/{}", blob_type, hash, expected_size_uncompressed)
            } else {
                format!(
                    "{}/{}/{}/{}",
                    args.instance_name, blob_type, hash, expected_size_uncompressed
                )
            };

            println!("Requesting Resource: {}", resource_name);

            let request = ReadRequest {
                resource_name,
                read_offset: 0,
                read_limit: 0,
            };

            let stream = client
                .read(request)
                .await
                .context("Failed to initiate ByteStream read")?;
            let mut stream = stream.into_inner();

            let mut bytes_received: usize = 0;

            while let Some(response) = stream.next().await {
                let response = response.context("Error receiving chunk")?;
                bytes_received += response.data.len();

                // Apply rate limiting if configured
                if let Some(bps) = bytes_per_sec {
                    let elapsed = start_time.elapsed();
                    let target_duration =
                        Duration::from_secs_f64(bytes_received as f64 / bps as f64);
                    if target_duration > elapsed {
                        sleep(target_duration - elapsed).await;
                    }
                }
            }

            total_bytes_received = bytes_received;
            println!("bytestream download finished, waiting 10 minutes...");
            tokio::time::sleep(Duration::from_secs(600)).await;
        }
        DownloadMethod::Batch => {
            // Create interceptor for CAS client
            let interceptor = move |mut req: Request<()>| -> Result<Request<()>, Status> {
                for (k, v) in &parsed_headers {
                    req.metadata_mut().insert(k.clone(), v.clone());
                }
                Ok(req)
            };

            let mut client =
                ContentAddressableStorageClient::with_interceptor(channel, interceptor);

            // Build the digest
            let digest = Digest {
                hash: hash.to_string(),
                size_bytes: expected_size_uncompressed,
            };

            println!("Requesting Digest: {}/{}", digest.hash, digest.size_bytes);

            // Build acceptable compressors list
            let acceptable_compressors = if args.compress {
                vec![compressor::Value::Zstd as i32]
            } else {
                vec![]
            };

            let request = BatchReadBlobsRequest {
                instance_name: args.instance_name.clone(),
                digests: vec![digest],
                acceptable_compressors,
                digest_function: 0, // Let server infer from hash length
            };

            let response = client
                .batch_read_blobs(request)
                .await
                .context("Failed to call BatchReadBlobs")?;

            let response = response.into_inner();

            if response.responses.is_empty() {
                anyhow::bail!("BatchReadBlobs returned no responses");
            }

            let blob_response = &response.responses[0];

            // Check the status of the individual blob response
            if let Some(status) = &blob_response.status {
                if status.code != 0 {
                    anyhow::bail!(
                        "BatchReadBlobs failed for blob: code={}, message={}",
                        status.code,
                        status.message
                    );
                }
            }

            total_bytes_received = blob_response.data.len();

            // Apply rate limiting if configured (simulate the delay)
            if let Some(bps) = bytes_per_sec {
                let target_duration =
                    Duration::from_secs_f64(total_bytes_received as f64 / bps as f64);
                let elapsed = start_time.elapsed();
                if target_duration > elapsed {
                    sleep(target_duration - elapsed).await;
                }
            }
            println!("batch download finished, waiting 10 minutes...");
            tokio::time::sleep(Duration::from_secs(600)).await;
        }
    }

    let duration = start_time.elapsed();

    // 6. Calculate Stats
    let duration_secs = duration.as_secs_f64();
    let total_mib = total_bytes_received as f64 / (1024.0 * 1024.0);
    let speed_mib_s = if duration_secs > 0.0 {
        total_mib / duration_secs
    } else {
        0.0
    };

    println!("------------------------------------------------");
    println!("Download Complete.");
    println!("Time elapsed : {:.4} seconds", duration_secs);
    println!("Bytes Wire   : {} bytes", total_bytes_received);
    println!("Speed        : {:.2} MiB/s", speed_mib_s);
    println!("------------------------------------------------");

    Ok(())
}
