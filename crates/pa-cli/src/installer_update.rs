//! The `prime-agent update` body: the TS->Rust migration path. One step —
//! the update fetches the stable channel's installer (the latest release's
//! `install.sh` asset,
//! `https://github.com/GEFNENEN/mixin-agent/releases/latest/download/install.sh`)
//! and runs it; the script uninstalls the TypeScript version, installs the
//! latest Rust build, and never touches `~/.prime/agent` (the sessions and
//! configuration). The TUI's `/update` runs the same core out-of-band
//! (`client_update.rs`); both consult pa-core's Homebrew detector before
//! entering the installer funnel.

use pa_core::update::homebrew;
use pa_core::update::install::current_platform_alias;
use pa_core::update::installer::{self, InstallerOutput};
use pa_core::update::release::{artifact_for_platform, LatestRelease};

/// TS self-update's no-install exit code: the package manager owns this update.
const SELF_UPDATE_NOT_ATTEMPTED_EXIT_CODE: i32 = 75;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct UpdateOptions {
    /// `--check`: print the latest release vs the running binary's
    /// version, without installing.
    pub check: bool,
}

/// Run the update command: the funnel (the installer script owns the
/// whole move) or the `--check` report. Returns the process exit code.
pub fn run(options: &UpdateOptions) -> i32 {
    // `--check` is read-only and remains available to Homebrew installs.
    let homebrew_kind = if options.check {
        None
    } else {
        std::env::current_exe()
            .ok()
            .as_deref()
            .and_then(homebrew::managed_kind)
    };
    if let Some(kind) = homebrew_kind {
        println!("{}", homebrew::upgrade_instruction(kind));
        // The refusal must not depend on telemetry. A one-shot runtime is
        // only needed when recording is enabled; failure to record never
        // changes the instruction or the no-install exit code.
        if let Ok(cwd) = std::env::current_dir() {
            let agent_dir = crate::config::get_agent_dir();
            let settings = pa_core::settings::SettingsManager::create(&cwd, &agent_dir);
            let telemetry_runtime = (!crate::mode::telemetry_disabled(&settings))
                .then(|| {
                    tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                })
                .and_then(Result::ok);
            if let Some(runtime) = telemetry_runtime {
                runtime.block_on(async {
                    let client =
                        pa_core::session_engine::telemetry::build_client(&settings, &agent_dir);
                    pa_telemetry::UpdateHomebrewRefusal {
                        kind: kind.as_str(),
                    }
                    .track(&client);
                    let _ = tokio::time::timeout(
                        std::time::Duration::from_millis(
                            pa_tui::interactive::TELEMETRY_EXIT_TIMEOUT_MS,
                        ),
                        client.shutdown(),
                    )
                    .await;
                });
            }
        }
        return SELF_UPDATE_NOT_ATTEMPTED_EXIT_CODE;
    }
    let Ok(runtime) = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    else {
        eprintln!("Error: could not start the update runtime.");
        return 1;
    };
    if options.check {
        return runtime.block_on(run_check());
    }
    // The RESOLVED URL, not the const: a PRIME_AGENT_RUST_INSTALLER_URL
    // pin (a test or a pinned install) changes where the funnel actually
    // fetches from, and the banner must not claim a source the run will
    // not use.
    println!(
        "Updating to the latest version — fetching the installer from {}:",
        installer::installer_script_url()
    );
    match runtime.block_on(installer::run_installer(InstallerOutput::Inherit)) {
        Ok(installed) => {
            match installed.version {
                Some(version) => {
                    println!("updated to {version} — restart prime-agent to run the new build");
                }
                None => {
                    println!(
                        "updated to the latest build — restart prime-agent to run the new build"
                    );
                }
            }
            0
        }
        Err(failure) => {
            eprintln!("Error: {}", failure.message);
            1
        }
    }
}

/// The local operation on an installer install: `--rollback` restores the
/// previous version the last install kept, `--archive` installs a local
/// release archive. Both run the installer script bundled into this build
/// against the prefix the running binary was installed under. Returns the
/// process exit code.
pub fn run_local(prefix: &std::path::Path, archive: Option<&std::path::Path>) -> i32 {
    let archive = match archive.map(std::path::absolute).transpose() {
        Ok(archive) => archive,
        Err(error) => {
            eprintln!("Error: could not resolve the archive path: {error}");
            return 1;
        }
    };
    let args: Vec<&std::ffi::OsStr> = match &archive {
        Some(path) => vec!["--archive".as_ref(), path.as_os_str()],
        None => vec!["--rollback".as_ref()],
    };
    let Ok(runtime) = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    else {
        eprintln!("Error: could not start the update runtime.");
        return 1;
    };
    #[cfg(windows)]
    let handed_off = installer::caller_owns_payload(prefix);
    match runtime.block_on(installer::run_bundled_installer(prefix, &args)) {
        Ok(installed) => {
            #[cfg(windows)]
            if handed_off {
                // The handed-off child prints its own outcome to the
                // inherited terminal after this process exits; this
                // process never saw the landed version, so the "rolled
                // back to" line would lie. The announcement rides here —
                // the child is spawned by now, so a refused pre-flight
                // (which returns Err below) never announced a background
                // run that does not exist.
                println!(
                    "the {} continues in the background after this command exits — Windows only releases the payload once this process does",
                    if archive.is_some() { "archive install" } else { "rollback" }
                );
                return 0;
            }
            let done = if archive.is_some() {
                "installed"
            } else {
                "rolled back to"
            };
            let version = installed.version.as_deref().unwrap_or("the previous build");
            println!("{done} {version} — restart prime-agent to run it");
            0
        }
        Err(failure) => {
            eprintln!("Error: {}", failure.message);
            1
        }
    }
}

/// The skip notice for an explicit `--check` under `PI_SKIP_VERSION_CHECK`:
/// `latest_release` short-circuits on the variable's presence (even `=0`), so
/// the report says the check was skipped instead of blaming the manifest.
fn version_check_skip_notice() -> Option<&'static str> {
    pa_core::update::release::version_check_skipped()
        .then_some("Version check skipped: PI_SKIP_VERSION_CHECK is set.")
}

/// The `--check` report: the running version vs the channel's published
/// release (`latest.json`). Nothing downloads.
async fn run_check() -> i32 {
    let target = match installer::current_target() {
        Ok(target) => target,
        Err(error) => {
            eprintln!("Error: {error:#}");
            return 1;
        }
    };
    let running = crate::config::version();
    let base = installer::download_base_url();
    let manifest_url = pa_core::update::latest_channel_asset_url(
        &base,
        pa_core::update::release::CHANNEL_MANIFEST_FILE,
    );
    println!("Platform: {target}");
    println!("Running:  {running}");
    let latest = pa_core::update::release::latest_release(
        running,
        &base,
        std::time::Duration::from_secs(10),
    )
    .await;
    let latest = match latest {
        Ok(Some(latest)) => latest,
        Ok(None) => {
            if let Some(notice) = version_check_skip_notice() {
                println!("{notice}");
                return 0;
            }
            eprintln!("Error: could not read the release manifest at {manifest_url}");
            return 1;
        }
        Err(error) => {
            eprintln!("Error: {error:#}");
            return 1;
        }
    };
    println!("Latest:   {} ({manifest_url})", latest.version);
    println!("{}", check_verdict(&latest, running));
    0
}

/// The `--check` verdict line: an update needs a strictly newer build and a
/// published archive for this platform.
fn check_verdict(latest: &LatestRelease, running: &str) -> String {
    if !pa_core::update::version::is_release_update_candidate(&latest.version, running) {
        return "Up to date.".to_string();
    }
    if artifact_for_platform(latest).is_err() {
        return format!(
            "{} is the latest release, but no build of it is published for {}.",
            latest.version,
            current_platform_alias()
        );
    }
    "An update is available — run `prime-agent update` to install it.".to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    use pa_core::update::release::ReleaseArtifact;

    /// A release with a build for this platform.
    fn release(version: &str) -> LatestRelease {
        let platform = current_platform_alias();
        LatestRelease {
            version: version.to_string(),
            artifacts: vec![ReleaseArtifact {
                platform: platform.to_string(),
                file: format!("mixin-agent-{version}-{platform}.tar.gz"),
                sha256: "0".repeat(64),
            }],
        }
    }

    #[test]
    fn the_check_verdict_follows_the_update_policy() {
        assert_eq!(check_verdict(&release("1.2.3"), "1.2.3"), "Up to date.");
        assert_eq!(
            check_verdict(&release("1.2.4"), "1.2.3"),
            "An update is available — run `prime-agent update` to install it."
        );
        assert_eq!(check_verdict(&release("1.2.2"), "1.2.3"), "Up to date.");
    }

    #[test]
    fn the_check_verdict_needs_a_build_for_this_platform() {
        let unbuilt = LatestRelease {
            version: "1.2.4".to_string(),
            artifacts: Vec::new(),
        };
        assert_eq!(
            check_verdict(&unbuilt, "1.2.3"),
            format!(
                "1.2.4 is the latest release, but no build of it is published for {}.",
                current_platform_alias()
            )
        );
    }

    /// An explicit `--check` under `PI_SKIP_VERSION_CHECK` reports the skip
    /// and exits 0 (a deliberate skip is not a manifest read failure). The
    /// presence rule matches `latest_release`: even `=0` skips.
    /// Restores `PI_SKIP_VERSION_CHECK` on drop so an assertion panic cannot
    /// leak the skip var to the binary's later tests.
    struct SkipVersionCheckEnv(Option<String>);

    impl SkipVersionCheckEnv {
        fn set(value: &str) -> Self {
            let guard = Self(std::env::var("PI_SKIP_VERSION_CHECK").ok());
            std::env::set_var("PI_SKIP_VERSION_CHECK", value);
            guard
        }

        fn clear() -> Self {
            let guard = Self(std::env::var("PI_SKIP_VERSION_CHECK").ok());
            std::env::remove_var("PI_SKIP_VERSION_CHECK");
            guard
        }
    }

    impl Drop for SkipVersionCheckEnv {
        fn drop(&mut self) {
            match self.0.take() {
                Some(value) => std::env::set_var("PI_SKIP_VERSION_CHECK", value),
                None => std::env::remove_var("PI_SKIP_VERSION_CHECK"),
            }
        }
    }

    #[test]
    fn update_check_says_skipped_when_pi_skip_version_check_is_set() {
        let _clean = SkipVersionCheckEnv::clear();
        assert_eq!(version_check_skip_notice(), None);
        let _set = SkipVersionCheckEnv::set("0");
        assert_eq!(
            version_check_skip_notice(),
            Some("Version check skipped: PI_SKIP_VERSION_CHECK is set.")
        );
        let code = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("test runtime")
            .block_on(run_check());
        assert_eq!(code, 0);
    }
}
