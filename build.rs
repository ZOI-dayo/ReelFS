fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-changed=src/fs/fuse_macos_shim.c");
    println!("cargo:rerun-if-env-changed=PKG_CONFIG_PATH");

    #[cfg(target_os = "macos")]
    if std::env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("macos") {
        macos_build();
    }

    #[cfg(not(target_os = "macos"))]
    if std::env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("macos") {
        panic!("cross-compiling to macOS without macOS host tools is not supported");
    }
}

#[cfg(target_os = "macos")]
fn macos_build() {
    println!("cargo:rustc-link-arg=-Wl,-rpath,/usr/local/lib");
    println!("cargo:rustc-link-arg=-Wl,-rpath,/opt/homebrew/lib");

    // Probe include paths first without emitting link flags so the static shim precedes -lfuse/-lfuse-t
    let probe_meta = |name: &str, min_ver: Option<&str>| {
        let mut cfg = pkg_config::Config::new();
        cfg.cargo_metadata(false);
        if let Some(v) = min_ver {
            cfg.atleast_version(v);
        }
        cfg.probe(name)
    };

    let (lib_name, lib) = if let Ok(l) = probe_meta("fuse", Some("2.6.0")) {
        ("fuse", l)
    } else if let Ok(l) = probe_meta("fuse-t", None) {
        ("fuse-t", l)
    } else {
        panic!("Failed to find macFUSE (fuse) or FUSE-T (fuse-t) via pkg-config");
    };

    let mut build = cc::Build::new();
    build.file("src/fs/fuse_macos_shim.c");
    build.define("_FILE_OFFSET_BITS", Some("64"));
    for (k, v) in &lib.defines {
        if k != "_FILE_OFFSET_BITS" {
            build.define(k, v.as_deref());
        }
    }
    for inc in &lib.include_paths {
        build.include(inc);
    }
    build.compile("reelfs_fuse_macos_shim");

    // Now emit link flags for libfuse / libfuse-t after the static shim
    let mut link_cfg = pkg_config::Config::new();
    if lib_name == "fuse" {
        link_cfg.atleast_version("2.6.0");
    }
    link_cfg
        .probe(lib_name)
        .expect("pkg-config link probe failed");
}
