//! The self-update command core: the staged-activation update.
//! `mixin-agent update` and `mixin-agent package update`'s self target
//! both run this one body, so the two entry points cannot diverge.

/// One parsed self-update invocation: `mixin-agent update`'s options or the
/// `package update` self target's.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SelfUpdateOptions {
    pub force: bool,
    pub rollback: bool,
    /// The manual/direct install payload (`mixin-agent update --archive`).
    pub archive: Option<std::path::PathBuf>,
    /// The `http(s)://` origin recorded as the release's install source.
    pub source: Option<String>,
}

/// The self-update hold's refusal text (settings `updateGuard`), or `None`
/// when updates are not held. Global settings only; unreadable settings
/// fail open so a broken file cannot wedge updating forever.
pub(crate) fn update_guard_refusal() -> Option<String> {
    let cwd = std::env::current_dir().ok()?;
    pa_core::settings::SettingsManager::create(&cwd, crate::config::get_agent_dir())
        .update_guard_refusal()
}

/// Run the native self-update (the staged-activation flow). Returns the exit
/// code; failures print the `Error: …` line and exit 1 (including the
/// installer-ownership message verbatim).
pub fn run(options: &SelfUpdateOptions) -> i32 {
    // The self-update hold (settings `updateGuard`): a held build refuses
    // every install mode this funnel serves, `package update`'s self
    // target included.
    if let Some(refusal) = update_guard_refusal() {
        eprintln!("Error: {refusal}");
        return 1;
    }
    let command_options = crate::update_flow::update_command::UpdateCommandOptions {
        force: options.force,
        rollback: options.rollback,
        archive: options.archive.clone(),
        source: options.source.clone(),
    };
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(error) => {
            eprintln!("Error: Could not start the update runtime: {error}.");
            return 1;
        }
    };
    match runtime.block_on(crate::update_flow::update_command::run_update_command(
        &command_options,
    )) {
        Ok(code) => code,
        Err(error) => {
            eprintln!("Error: {error:#}");
            1
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_default_invocation_keeps_every_mode_off() {
        let options = SelfUpdateOptions::default();
        assert!(!options.force);
        assert!(!options.rollback);
        assert!(options.archive.is_none());
        assert!(options.source.is_none());
    }
}
