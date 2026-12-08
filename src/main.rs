use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

#[cfg(unix)]
use anyhow::Context;
use anyhow::Result;
use clap::{Args, Parser, Subcommand};

use reelfs::config::{ProfileConfig, StorageConfig, load_profile, save_profile};
use reelfs::core::vfs::ReelVfs;
#[cfg(unix)]
use reelfs::fs;
use reelfs::service::{self, ServiceSpec};
use reelfs::storage::StorageClient;
use reelfs::storage::gc::{GcOptions, run_gc};

#[derive(Parser)]
#[command(
    name = "reel",
    version,
    about = "ReelFS: Media-streaming FUSE filesystem backed by S3-compatible storage"
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Mount an S3/R2 bucket as a local virtual filesystem
    Mount {
        /// Local mountpoint directory
        mountpoint: PathBuf,
        #[command(flatten)]
        s3: S3Args,
        /// RAM chunk cache capacity in MiB
        #[arg(long, default_value_t = 512)]
        cache_mb: u64,
        /// Uncompressed chunk size in MiB (1..=256)
        #[arg(long, default_value_t = 4, value_parser = clap::value_parser!(u32).range(1..=256))]
        chunk_mb: u32,
        /// Metadata directory listing cache TTL in seconds
        #[arg(long, default_value_t = 10)]
        ttl_secs: u64,
        /// Allow other users to access the mount (Unix FUSE)
        #[arg(long)]
        allow_other: bool,
    },
    /// Run manual garbage collection on trash/ and orphaned chunks/
    Gc {
        #[command(flatten)]
        s3: S3Args,
        /// Grace period in hours before deleting trashed/orphaned chunks
        #[arg(long, default_value_t = 24)]
        grace_hours: u64,
        /// Only report what would be deleted without deleting anything
        #[arg(long)]
        dry_run: bool,
    },
    /// Save S3/R2 credentials into ~/.reel/credentials.toml
    Auth {
        /// Profile name (omit to set [default])
        #[arg(long)]
        profile: Option<String>,
        #[arg(long)]
        bucket: String,
        #[arg(long)]
        endpoint: Option<String>,
        #[arg(long)]
        region: Option<String>,
        #[arg(long)]
        access_key_id: Option<String>,
        #[arg(long)]
        secret_access_key: Option<String>,
        #[arg(long)]
        allow_http: bool,
    },
    /// Manage ReelFS as an OS background service (launchd / systemd / Task Scheduler)
    Service {
        #[command(subcommand)]
        action: ServiceAction,
    },
}

#[derive(Subcommand)]
#[allow(clippy::large_enum_variant)]
enum ServiceAction {
    /// Install and start a background mount service
    Install {
        /// Local mountpoint directory
        mountpoint: PathBuf,
        /// Service instance name
        #[arg(long, default_value = "default")]
        name: String,
        #[command(flatten)]
        s3: S3Args,
        /// RAM chunk cache capacity in MiB
        #[arg(long, default_value_t = 512)]
        cache_mb: u64,
        /// Uncompressed chunk size in MiB (1..=256)
        #[arg(long, default_value_t = 4, value_parser = clap::value_parser!(u32).range(1..=256))]
        chunk_mb: u32,
        /// Metadata directory listing cache TTL in seconds
        #[arg(long, default_value_t = 10)]
        ttl_secs: u64,
        /// Allow other users to access the mount (Unix FUSE)
        #[arg(long)]
        allow_other: bool,
    },
    /// Start an installed background service
    Start {
        #[arg(long, default_value = "default")]
        name: String,
    },
    /// Stop a running background service
    Stop {
        #[arg(long, default_value = "default")]
        name: String,
    },
    /// Show status of an installed background service
    Status {
        #[arg(long, default_value = "default")]
        name: String,
    },
    /// Stop and remove an installed background service
    Uninstall {
        #[arg(long, default_value = "default")]
        name: String,
    },
}

#[derive(Args, Clone)]
struct S3Args {
    /// Profile name from ~/.reel/credentials.toml
    #[arg(long)]
    profile: Option<String>,
    /// S3 bucket name
    #[arg(long, env = "REEL_BUCKET")]
    bucket: Option<String>,
    /// Custom S3 endpoint URL (e.g. Cloudflare R2, MinIO, Garage)
    #[arg(long, env = "AWS_ENDPOINT_URL")]
    endpoint: Option<String>,
    /// S3 region
    #[arg(long, env = "AWS_REGION")]
    region: Option<String>,
    /// S3 access key ID
    #[arg(long, env = "AWS_ACCESS_KEY_ID", hide_env_values = true)]
    access_key_id: Option<String>,
    /// S3 secret access key
    #[arg(long, env = "AWS_SECRET_ACCESS_KEY", hide_env_values = true)]
    secret_access_key: Option<String>,
    /// Optional key prefix inside the bucket
    #[arg(long)]
    prefix: Option<String>,
    /// Allow plain HTTP endpoints (for local MinIO/Garage)
    #[arg(long)]
    allow_http: bool,
    /// Use a local directory as object storage (for local testing without S3/MinIO)
    #[arg(long)]
    local_store: Option<PathBuf>,
    /// Maximum concurrent S3 requests
    #[arg(long, default_value_t = 16)]
    max_concurrency: usize,
}

fn resolve_storage_config(args: &S3Args) -> Result<StorageConfig> {
    let profile = load_profile(args.profile.as_deref())?;
    let mut cfg = StorageConfig::default();

    if let Some(p) = profile {
        cfg.bucket = p.bucket;
        cfg.endpoint = p.endpoint;
        if let Some(r) = p.region {
            cfg.region = r;
        }
        cfg.access_key_id = p.access_key_id;
        cfg.secret_access_key = p.secret_access_key;
        cfg.allow_http = p.allow_http;
    }

    if let Some(b) = &args.bucket {
        cfg.bucket = b.clone();
    }
    if let Some(e) = &args.endpoint {
        cfg.endpoint = Some(e.clone());
    }
    if let Some(r) = &args.region {
        cfg.region = r.clone();
    }
    if let Some(ak) = &args.access_key_id {
        cfg.access_key_id = Some(ak.clone());
    }
    if let Some(sk) = &args.secret_access_key {
        cfg.secret_access_key = Some(sk.clone());
    }
    if args.allow_http {
        cfg.allow_http = true;
    }
    cfg.prefix = args.prefix.clone();
    cfg.local_store = args.local_store.clone();
    cfg.max_concurrent_requests = args.max_concurrency;

    if cfg.local_store.is_none() && cfg.bucket.is_empty() {
        anyhow::bail!(
            "bucket is required (pass --bucket, --local-store, set REEL_BUCKET, or run `reel auth`)"
        );
    }

    Ok(cfg)
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let cli = Cli::parse();

    match cli.command {
        Commands::Auth {
            profile,
            bucket,
            endpoint,
            region,
            access_key_id,
            secret_access_key,
            allow_http,
        } => {
            let path = save_profile(
                profile.as_deref(),
                ProfileConfig {
                    bucket,
                    endpoint,
                    region,
                    access_key_id,
                    secret_access_key,
                    allow_http,
                },
            )?;
            println!("Saved credentials to {}", path.display());
            Ok(())
        }
        Commands::Gc {
            s3,
            grace_hours,
            dry_run,
        } => {
            let cfg = resolve_storage_config(&s3)?;
            let storage = StorageClient::from_config(&cfg)?;
            let opts = GcOptions {
                grace_period_secs: grace_hours.saturating_mul(3600),
                dry_run,
            };
            let report = run_gc(&storage, &opts).await?;
            println!(
                "GC {}complete: trashed_files={}, orphaned_files={}, deleted_objects={}, freed_bytes={}",
                if dry_run { "(dry-run) " } else { "" },
                report.deleted_trashed_files,
                report.deleted_orphaned_files,
                report.deleted_objects,
                report.freed_bytes
            );
            Ok(())
        }
        Commands::Mount {
            mountpoint,
            s3,
            cache_mb,
            chunk_mb,
            ttl_secs,
            allow_other,
        } => {
            let cfg = resolve_storage_config(&s3)?;
            let storage = StorageClient::from_config(&cfg)?;
            let vfs = Arc::new(ReelVfs::new(
                storage,
                cache_mb * 1024 * 1024,
                Some(chunk_mb * 1024 * 1024),
                Duration::from_secs(ttl_secs),
            ));

            #[cfg(target_os = "linux")]
            {
                use fuser::{Config, MountOption, Session, SessionACL};
                let rt = tokio::runtime::Handle::current();
                let adapter = fs::fuse_unix::FuseAdapter::new(vfs, rt);
                let mut config = Config::default();
                config.mount_options = vec![
                    MountOption::FSName("reelfs".to_string()),
                    MountOption::DefaultPermissions,
                ];
                if allow_other {
                    config.acl = SessionACL::All;
                    config.mount_options.push(MountOption::AutoUnmount);
                }
                tracing::info!(mountpoint = %mountpoint.display(), "mounting ReelFS");
                let mut session = Session::new(adapter, &mountpoint, &config)
                    .context("failed to mount FUSE filesystem")?;
                let mut unmounter = session.unmount_callable();
                let (done_tx, done_rx) = tokio::sync::oneshot::channel::<std::io::Result<()>>();
                let join = std::thread::spawn(move || {
                    let res = session.run();
                    let _ = done_tx.send(res);
                });

                let mut sigterm =
                    tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
                tokio::select! {
                    _ = tokio::signal::ctrl_c() => {
                        tracing::info!("received SIGINT, unmounting ReelFS");
                    }
                    _ = sigterm.recv() => {
                        tracing::info!("received SIGTERM, unmounting ReelFS");
                    }
                    res = done_rx => {
                        match res {
                            Ok(Ok(())) => tracing::info!("FUSE session ended cleanly"),
                            Ok(Err(e)) => return Err(e).context("FUSE session exited with error"),
                            Err(_) => anyhow::bail!("FUSE session thread terminated unexpectedly"),
                        }
                        return Ok(());
                    }
                }

                let mp = mountpoint.clone();
                let umount_res = tokio::task::spawn_blocking(move || unmounter.unmount()).await;
                if matches!(umount_res, Ok(Err(_)) | Err(_)) {
                    let _ = tokio::process::Command::new("fusermount3")
                        .arg("-uz")
                        .arg(&mp)
                        .status()
                        .await;
                }

                let _ = tokio::time::timeout(
                    Duration::from_secs(2),
                    tokio::task::spawn_blocking(move || {
                        let _ = join.join();
                    }),
                )
                .await;
                Ok(())
            }
            #[cfg(target_os = "macos")]
            {
                let rt = tokio::runtime::Handle::current();
                tracing::info!(mountpoint = %mountpoint.display(), "mounting ReelFS");
                let session =
                    fs::fuse_macos::MacosFuseSession::mount(vfs, rt, &mountpoint, allow_other)?;
                let unmounter = session.unmount_callable();
                let (done_tx, done_rx) = tokio::sync::oneshot::channel::<std::io::Result<()>>();
                let join = std::thread::spawn(move || {
                    let res = session.run();
                    let _ = done_tx.send(res);
                });

                let mut sigterm =
                    tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
                tokio::select! {
                    _ = tokio::signal::ctrl_c() => {
                        tracing::info!("received SIGINT, unmounting ReelFS");
                    }
                    _ = sigterm.recv() => {
                        tracing::info!("received SIGTERM, unmounting ReelFS");
                    }
                    res = done_rx => {
                        match res {
                            Ok(Ok(())) => tracing::info!("FUSE session ended cleanly"),
                            Ok(Err(e)) => return Err(e).context("FUSE session exited with error"),
                            Err(_) => anyhow::bail!("FUSE session thread terminated unexpectedly"),
                        }
                        return Ok(());
                    }
                }

                let mp = mountpoint.clone();
                if tokio::task::spawn_blocking(move || unmounter.unmount())
                    .await
                    .is_err()
                {
                    let _ = tokio::process::Command::new("diskutil")
                        .arg("unmount")
                        .arg("force")
                        .arg(&mp)
                        .status()
                        .await;
                }

                let _ = tokio::time::timeout(
                    Duration::from_secs(2),
                    tokio::task::spawn_blocking(move || {
                        let _ = join.join();
                    }),
                )
                .await;
                Ok(())
            }
            #[cfg(windows)]
            {
                let _ = (vfs, allow_other, mountpoint);
                anyhow::bail!("Windows WinFSP mount is not implemented yet");
            }
        }
        Commands::Service { action } => match action {
            ServiceAction::Install {
                mountpoint,
                name,
                s3,
                cache_mb,
                chunk_mb,
                ttl_secs,
                allow_other,
            } => {
                // Validate configuration before registering the service
                let _ = resolve_storage_config(&s3)?;
                let abs_mountpoint = if mountpoint.is_absolute() {
                    mountpoint
                } else {
                    std::env::current_dir()?.join(mountpoint)
                };
                let abs_local_store = match s3.local_store {
                    Some(p) if !p.is_absolute() => Some(std::env::current_dir()?.join(p)),
                    other => other,
                };
                let spec = ServiceSpec {
                    name: ServiceSpec::sanitize_name(&name),
                    mountpoint: abs_mountpoint,
                    profile: s3.profile,
                    bucket: s3.bucket,
                    endpoint: s3.endpoint,
                    region: s3.region,
                    prefix: s3.prefix,
                    local_store: abs_local_store,
                    cache_mb,
                    chunk_mb,
                    ttl_secs,
                    allow_http: s3.allow_http,
                    allow_other,
                };
                service::install(&spec)
            }
            ServiceAction::Start { name } => service::start(&ServiceSpec::sanitize_name(&name)),
            ServiceAction::Stop { name } => service::stop(&ServiceSpec::sanitize_name(&name)),
            ServiceAction::Status { name } => service::status(&ServiceSpec::sanitize_name(&name)),
            ServiceAction::Uninstall { name } => {
                service::uninstall(&ServiceSpec::sanitize_name(&name))
            }
        },
    }
}
