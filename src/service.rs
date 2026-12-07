use std::path::{Path, PathBuf};
use std::process::Command;

use anyhow::{Context, Result};

#[derive(Debug, Clone)]
pub struct ServiceSpec {
    pub name: String,
    pub mountpoint: PathBuf,
    pub profile: Option<String>,
    pub bucket: Option<String>,
    pub endpoint: Option<String>,
    pub region: Option<String>,
    pub prefix: Option<String>,
    pub local_store: Option<PathBuf>,
    pub cache_mb: u64,
    pub chunk_mb: u32,
    pub ttl_secs: u64,
    pub allow_http: bool,
    pub allow_other: bool,
}

impl ServiceSpec {
    pub fn sanitize_name(raw: &str) -> String {
        let s: String = raw
            .chars()
            .map(|c| {
                if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                    c
                } else {
                    '-'
                }
            })
            .collect();
        let trimmed = s.trim_matches('-');
        if trimmed.is_empty() {
            "default".to_string()
        } else {
            trimmed.to_string()
        }
    }

    pub fn build_mount_args(&self) -> Vec<String> {
        let mut args = vec![
            "mount".to_string(),
            self.mountpoint.to_string_lossy().into_owned(),
            "--cache-mb".to_string(),
            self.cache_mb.to_string(),
            "--chunk-mb".to_string(),
            self.chunk_mb.to_string(),
            "--ttl-secs".to_string(),
            self.ttl_secs.to_string(),
        ];
        if let Some(p) = &self.profile {
            args.push("--profile".to_string());
            args.push(p.clone());
        }
        if let Some(b) = &self.bucket {
            args.push("--bucket".to_string());
            args.push(b.clone());
        }
        if let Some(e) = &self.endpoint {
            args.push("--endpoint".to_string());
            args.push(e.clone());
        }
        if let Some(r) = &self.region {
            args.push("--region".to_string());
            args.push(r.clone());
        }
        if let Some(px) = &self.prefix {
            args.push("--prefix".to_string());
            args.push(px.clone());
        }
        if let Some(ls) = &self.local_store {
            args.push("--local-store".to_string());
            args.push(ls.to_string_lossy().into_owned());
        }
        if self.allow_http {
            args.push("--allow-http".to_string());
        }
        if self.allow_other {
            args.push("--allow-other".to_string());
        }
        args
    }
}

fn current_exe_abs() -> Result<PathBuf> {
    let exe = std::env::current_exe().context("failed to resolve current reel executable path")?;
    Ok(std::fs::canonicalize(&exe).unwrap_or(exe))
}

fn home_dir() -> Result<PathBuf> {
    crate::config::home_dir().context("HOME / USERPROFILE environment variable is not set")
}

fn validate_no_control_chars(s: &str, label: &str) -> Result<()> {
    if s.chars().any(|c| c.is_control()) {
        anyhow::bail!("{label} contains invalid control characters");
    }
    Ok(())
}

fn run_checked(cmd: &mut Command, desc: &str) -> Result<String> {
    let out = cmd
        .output()
        .with_context(|| format!("failed to execute {desc}"))?;
    let stdout = String::from_utf8_lossy(&out.stdout).into_owned();
    let stderr = String::from_utf8_lossy(&out.stderr).into_owned();
    if !out.status.success() {
        anyhow::bail!("{desc} failed ({}): {stderr}{stdout}", out.status);
    }
    Ok(format!("{stdout}{stderr}"))
}

// ============================================================================
// macOS (launchd LaunchAgent)
// ============================================================================
#[cfg(target_os = "macos")]
mod platform {
    use super::*;

    fn label(name: &str) -> String {
        format!("io.reelfs.mount.{name}")
    }

    fn plist_path(name: &str) -> Result<PathBuf> {
        Ok(home_dir()?
            .join("Library")
            .join("LaunchAgents")
            .join(format!("{}.plist", label(name))))
    }

    fn log_dir() -> Result<PathBuf> {
        Ok(home_dir()?.join("Library").join("Logs").join("reelfs"))
    }

    fn xml_escape(s: &str) -> String {
        s.replace('&', "&amp;")
            .replace('<', "&lt;")
            .replace('>', "&gt;")
    }

    fn current_uid() -> String {
        unsafe { libc::geteuid().to_string() }
    }

    pub fn render_launchd_plist(exe: &Path, spec: &ServiceSpec, logs: &Path) -> Result<String> {
        let lbl = label(&spec.name);
        let mut prog_args = vec![exe.to_string_lossy().into_owned()];
        prog_args.extend(spec.build_mount_args());

        for a in &prog_args {
            validate_no_control_chars(a, "service argument")?;
        }

        let args_xml: String = prog_args
            .iter()
            .map(|a| format!("        <string>{}</string>\n", xml_escape(a)))
            .collect();

        let out_log = logs.join(format!("{}.out.log", spec.name));
        let err_log = logs.join(format!("{}.err.log", spec.name));
        let home = home_dir()?;

        Ok(format!(
            r#"<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
    <key>Label</key>
    <string>{lbl}</string>
    <key>ProgramArguments</key>
    <array>
{args_xml}    </array>
    <key>EnvironmentVariables</key>
    <dict>
        <key>HOME</key>
        <string>{home}</string>
        <key>PATH</key>
        <string>/usr/local/bin:/opt/homebrew/bin:/usr/bin:/bin:/usr/sbin:/sbin</string>
        <key>RUST_LOG</key>
        <string>info</string>
    </dict>
    <key>RunAtLoad</key>
    <true/>
    <key>KeepAlive</key>
    <true/>
    <key>StandardOutPath</key>
    <string>{out_log}</string>
    <key>StandardErrorPath</key>
    <string>{err_log}</string>
</dict>
</plist>
"#,
            lbl = xml_escape(&lbl),
            home = xml_escape(&home.to_string_lossy()),
            out_log = xml_escape(&out_log.to_string_lossy()),
            err_log = xml_escape(&err_log.to_string_lossy()),
        ))
    }

    pub fn install(spec: &ServiceSpec) -> Result<()> {
        std::fs::create_dir_all(&spec.mountpoint)?;
        let exe = current_exe_abs()?;
        let plist = plist_path(&spec.name)?;
        if let Some(parent) = plist.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let logs = log_dir()?;
        std::fs::create_dir_all(&logs)?;

        let content = render_launchd_plist(&exe, spec, &logs)?;
        std::fs::write(&plist, content)?;

        let domain = format!("gui/{}", current_uid());
        let service_target = format!("{domain}/{}", label(&spec.name));
        let _ = Command::new("launchctl")
            .args(["bootout", &service_target])
            .output();

        run_checked(
            Command::new("launchctl").args(["bootstrap", &domain, &plist.to_string_lossy()]),
            "launchctl bootstrap",
        )?;
        println!(
            "Installed and started macOS LaunchAgent '{}' ({})",
            label(&spec.name),
            plist.display()
        );
        Ok(())
    }

    pub fn start(name: &str) -> Result<()> {
        let domain = format!("gui/{}", current_uid());
        let target = format!("{domain}/{}", label(name));
        let plist = plist_path(name)?;
        if Command::new("launchctl")
            .args(["kickstart", "-k", &target])
            .status()
            .map(|s| s.success())
            .unwrap_or(false)
        {
            println!("Started '{}'", label(name));
            return Ok(());
        }
        run_checked(
            Command::new("launchctl").args(["bootstrap", &domain, &plist.to_string_lossy()]),
            "launchctl bootstrap",
        )?;
        println!("Started '{}'", label(name));
        Ok(())
    }

    pub fn stop(name: &str) -> Result<()> {
        let domain = format!("gui/{}", current_uid());
        let target = format!("{domain}/{}", label(name));
        run_checked(
            Command::new("launchctl").args(["bootout", &target]),
            "launchctl bootout",
        )?;
        println!("Stopped '{}'", label(name));
        Ok(())
    }

    pub fn uninstall(name: &str) -> Result<()> {
        let _ = stop(name);
        let plist = plist_path(name)?;
        if plist.exists() {
            std::fs::remove_file(&plist)?;
        }
        println!("Uninstalled '{}'", label(name));
        Ok(())
    }

    pub fn status(name: &str) -> Result<()> {
        let domain = format!("gui/{}", current_uid());
        let target = format!("{domain}/{}", label(name));
        let out = Command::new("launchctl")
            .args(["print", &target])
            .output()?;
        if out.status.success() {
            println!("{}", String::from_utf8_lossy(&out.stdout));
        } else {
            println!("Service '{}' is not loaded", label(name));
        }
        Ok(())
    }
}

// ============================================================================
// Linux (systemd --user)
// ============================================================================
#[cfg(target_os = "linux")]
mod platform {
    use super::*;

    fn unit_name(name: &str) -> String {
        format!("reelfs-{name}.service")
    }

    fn unit_path(name: &str) -> Result<PathBuf> {
        Ok(home_dir()?
            .join(".config")
            .join("systemd")
            .join("user")
            .join(unit_name(name)))
    }

    fn systemd_quote(s: &str) -> Result<String> {
        validate_no_control_chars(s, "systemd argument")?;
        let escaped = s
            .replace('\\', "\\\\")
            .replace('"', "\\\"")
            .replace('%', "%%")
            .replace('$', "$$");
        Ok(format!("\"{escaped}\""))
    }

    pub fn render_systemd_unit(exe: &Path, spec: &ServiceSpec) -> Result<String> {
        let mut parts = vec![systemd_quote(&exe.to_string_lossy())?];
        for arg in spec.build_mount_args() {
            parts.push(systemd_quote(&arg)?);
        }
        let exec_start = parts.join(" ");
        let mp = systemd_quote(&spec.mountpoint.to_string_lossy())?;

        Ok(format!(
            r#"[Unit]
Description=ReelFS mount ({name})
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
ExecStart={exec_start}
ExecStopPost=-/bin/sh -c 'fusermount3 -uz "$1" 2>/dev/null || fusermount -uz "$1" 2>/dev/null || true' _ {mp}
Restart=on-failure
RestartSec=3

[Install]
WantedBy=default.target
"#,
            name = spec.name,
        ))
    }

    pub fn install(spec: &ServiceSpec) -> Result<()> {
        std::fs::create_dir_all(&spec.mountpoint)?;
        let exe = current_exe_abs()?;
        let unit = unit_path(&spec.name)?;
        if let Some(parent) = unit.parent() {
            std::fs::create_dir_all(parent)?;
        }

        let content = render_systemd_unit(&exe, spec)?;
        std::fs::write(&unit, content)?;

        run_checked(
            Command::new("systemctl").args(["--user", "daemon-reload"]),
            "systemctl --user daemon-reload",
        )?;
        let uname = unit_name(&spec.name);
        run_checked(
            Command::new("systemctl").args(["--user", "enable", "--now", &uname]),
            "systemctl --user enable --now",
        )?;
        println!(
            "Installed and started systemd user service '{}' ({})",
            uname,
            unit.display()
        );
        Ok(())
    }

    pub fn start(name: &str) -> Result<()> {
        let uname = unit_name(name);
        run_checked(
            Command::new("systemctl").args(["--user", "start", &uname]),
            "systemctl --user start",
        )?;
        println!("Started '{uname}'");
        Ok(())
    }

    pub fn stop(name: &str) -> Result<()> {
        let uname = unit_name(name);
        run_checked(
            Command::new("systemctl").args(["--user", "stop", &uname]),
            "systemctl --user stop",
        )?;
        println!("Stopped '{uname}'");
        Ok(())
    }

    pub fn uninstall(name: &str) -> Result<()> {
        let uname = unit_name(name);
        let _ = Command::new("systemctl")
            .args(["--user", "disable", "--now", &uname])
            .output();
        let unit = unit_path(name)?;
        if unit.exists() {
            std::fs::remove_file(&unit)?;
        }
        let _ = Command::new("systemctl")
            .args(["--user", "daemon-reload"])
            .output();
        println!("Uninstalled '{uname}'");
        Ok(())
    }

    pub fn status(name: &str) -> Result<()> {
        let uname = unit_name(name);
        let out = Command::new("systemctl")
            .args(["--user", "status", "--no-pager", &uname])
            .output()?;
        print!("{}", String::from_utf8_lossy(&out.stdout));
        eprint!("{}", String::from_utf8_lossy(&out.stderr));
        Ok(())
    }
}

// ============================================================================
// Windows (Task Scheduler)
// ============================================================================
#[cfg(target_os = "windows")]
mod platform {
    use super::*;

    fn task_name(name: &str) -> String {
        format!("ReelFS-{name}")
    }

    fn quote_windows_arg(arg: &str) -> Result<String> {
        validate_no_control_chars(arg, "Windows task argument")?;
        if !arg.is_empty() && !arg.chars().any(|c| c == ' ' || c == '\t' || c == '"') {
            return Ok(arg.to_string());
        }
        let mut out = String::from('"');
        let mut backslashes = 0usize;
        for c in arg.chars() {
            match c {
                '\\' => backslashes += 1,
                '"' => {
                    out.extend(std::iter::repeat_n('\\', backslashes * 2 + 1));
                    out.push('"');
                    backslashes = 0;
                }
                _ => {
                    out.extend(std::iter::repeat_n('\\', backslashes));
                    out.push(c);
                    backslashes = 0;
                }
            }
        }
        out.extend(std::iter::repeat_n('\\', backslashes * 2));
        out.push('"');
        Ok(out)
    }

    pub fn install(spec: &ServiceSpec) -> Result<()> {
        std::fs::create_dir_all(&spec.mountpoint)?;
        let exe = current_exe_abs()?;
        let tname = task_name(&spec.name);
        let mut cmd_parts = vec![quote_windows_arg(&exe.to_string_lossy())?];
        for arg in spec.build_mount_args() {
            cmd_parts.push(quote_windows_arg(&arg)?);
        }
        let tr = cmd_parts.join(" ");

        run_checked(
            Command::new("schtasks")
                .args(["/Create", "/F", "/SC", "ONLOGON", "/TN", &tname, "/TR", &tr]),
            "schtasks /Create",
        )?;
        let _ = Command::new("schtasks")
            .args(["/Run", "/TN", &tname])
            .output();
        println!("Installed and started Windows scheduled task '{tname}'");
        Ok(())
    }

    pub fn start(name: &str) -> Result<()> {
        let tname = task_name(name);
        run_checked(
            Command::new("schtasks").args(["/Run", "/TN", &tname]),
            "schtasks /Run",
        )?;
        println!("Started '{tname}'");
        Ok(())
    }

    pub fn stop(name: &str) -> Result<()> {
        let tname = task_name(name);
        run_checked(
            Command::new("schtasks").args(["/End", "/TN", &tname]),
            "schtasks /End",
        )?;
        println!("Stopped '{tname}'");
        Ok(())
    }

    pub fn uninstall(name: &str) -> Result<()> {
        let tname = task_name(name);
        let _ = stop(name);
        run_checked(
            Command::new("schtasks").args(["/Delete", "/F", "/TN", &tname]),
            "schtasks /Delete",
        )?;
        println!("Uninstalled '{tname}'");
        Ok(())
    }

    pub fn status(name: &str) -> Result<()> {
        let tname = task_name(name);
        let out = Command::new("schtasks")
            .args(["/Query", "/TN", &tname, "/V", "/FO", "LIST"])
            .output()?;
        print!("{}", String::from_utf8_lossy(&out.stdout));
        eprint!("{}", String::from_utf8_lossy(&out.stderr));
        Ok(())
    }
}

pub fn install(spec: &ServiceSpec) -> Result<()> {
    platform::install(spec)
}

pub fn start(name: &str) -> Result<()> {
    platform::start(name)
}

pub fn stop(name: &str) -> Result<()> {
    platform::stop(name)
}

pub fn uninstall(name: &str) -> Result<()> {
    platform::uninstall(name)
}

pub fn status(name: &str) -> Result<()> {
    platform::status(name)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_sanitize_service_name_and_args() {
        assert_eq!(ServiceSpec::sanitize_name("my/mount 1"), "my-mount-1");
        assert_eq!(ServiceSpec::sanitize_name("---"), "default");

        let spec = ServiceSpec {
            name: "r2".to_string(),
            mountpoint: PathBuf::from("/tmp/mnt"),
            profile: Some("prod".to_string()),
            bucket: None,
            endpoint: None,
            region: None,
            prefix: Some("videos".to_string()),
            local_store: None,
            cache_mb: 512,
            chunk_mb: 4,
            ttl_secs: 10,
            allow_http: false,
            allow_other: false,
        };
        let args = spec.build_mount_args();
        assert_eq!(args[0], "mount");
        assert_eq!(args[1], "/tmp/mnt");
        assert!(args.contains(&"--profile".to_string()));
        assert!(args.contains(&"prod".to_string()));
        assert!(args.contains(&"--prefix".to_string()));
        assert!(args.contains(&"videos".to_string()));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn test_systemd_unit_escapes_dollar_and_percent() {
        let spec = ServiceSpec {
            name: "test".to_string(),
            mountpoint: PathBuf::from("/tmp/mnt$100%"),
            profile: None,
            bucket: None,
            endpoint: None,
            region: None,
            prefix: Some("a$b%c".to_string()),
            local_store: None,
            cache_mb: 512,
            chunk_mb: 4,
            ttl_secs: 10,
            allow_http: false,
            allow_other: false,
        };
        let unit = platform::render_systemd_unit(Path::new("/usr/bin/reel"), &spec).unwrap();
        assert!(unit.contains("/tmp/mnt$$100%%"));
        assert!(unit.contains("a$$b%%c"));
    }
}
