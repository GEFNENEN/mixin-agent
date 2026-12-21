//! Session-side slash-command handling: which commands execute in the
//! session engine and how their arguments parse; the command table itself
//! is shared vocabulary in `pa_types::slash_commands` (one table serves
//! every surface).

pub use pa_types::slash_commands::{
    find_slash_command_suggestion, is_session_slash_command_name, parse_slash_command,
    BuiltinSlashCommand, ResolvedSlashCommand, SlashCommandExecution, SlashCommandRegistry,
    SESSION_SLASH_COMMAND_NAMES,
};

/// A parsed session slash command (compact/refine/goal/autonomous).
#[derive(Debug, Clone, PartialEq)]
pub struct SessionSlashCommand {
    pub name: &'static str,
    pub args: String,
    pub text: String,
}

/// Parse a session command from input; None for non-session commands.
#[must_use]
pub fn parse_session_command(
    registry: &SlashCommandRegistry,
    text: &str,
) -> Option<SessionSlashCommand> {
    let resolved = registry.parse(text)?;
    if !is_session_slash_command_name(resolved.name) {
        return None;
    }
    Some(SessionSlashCommand {
        name: resolved.name,
        args: resolved.args.clone(),
        text: text.to_string(),
    })
}

/// Parsed `/refine` options.
#[derive(Debug, Default, PartialEq)]
pub struct RefineCommandOptions {
    pub instructions: Option<String>,
    pub rollback_id: Option<String>,
    pub global: bool,
    pub project: bool,
}

fn take_scope_flag(rest: &mut &str, global: &mut bool, project: &mut bool) {
    let (flag, len) = if rest.starts_with("--global")
        && matches!(rest.as_bytes().get(8), None | Some(b' ' | b'\t'))
    {
        ("global", "--global".len())
    } else if rest.starts_with("--project")
        && matches!(rest.as_bytes().get(9), None | Some(b' ' | b'\t'))
    {
        ("project", "--project".len())
    } else {
        return;
    };
    match flag {
        "global" => *global = true,
        _ => *project = true,
    }
    *rest = rest[len..].trim();
}

/// Parse `/refine [--local|--project|--global] [instructions]` and
/// `/refine rollback <id> [--project|--global]`.
///
/// `--local` is the default and accepted explicitly. `--project` and
/// `--global` are mutually exclusive.
///
/// # Errors
///
/// Returns a usage-error string for conflicting scope flags, or when
/// `rollback` is given without a refinement id.
pub fn parse_refine_command_options(args: &str) -> Result<RefineCommandOptions, String> {
    let mut rest = args.trim();
    let mut global = false;
    let mut project = false;
    let mut local = false;
    loop {
        let before = (global, project, local);
        if rest.starts_with("--local")
            && matches!(rest.as_bytes().get(7), None | Some(b' ' | b'\t'))
        {
            local = true;
            rest = rest["--local".len()..].trim();
        } else {
            take_scope_flag(&mut rest, &mut global, &mut project);
        }
        if before == (global, project, local) {
            break;
        }
    }
    if (global && project) || (local && (global || project)) {
        return Err("Usage: /refine [--local|--project|--global] [instructions]".to_string());
    }
    if rest == "rollback" {
        return Err("Usage: /refine rollback <refinement-id>".to_string());
    }
    if let Some(tail) = rest.strip_prefix("rollback") {
        if tail.starts_with('\t') || tail.starts_with(' ') {
            let mut rollback_id = rest["rollback".len()..].trim().to_string();
            for (flag, is_global) in [("--global", true), ("--project", false)] {
                if rollback_id == flag {
                    return Err("Usage: /refine rollback <refinement-id>".to_string());
                }
                if rollback_id.ends_with(&format!(" {flag}")) {
                    if is_global {
                        global = true;
                    } else {
                        project = true;
                    }
                    rollback_id = rollback_id
                        .trim_end_matches(&format!(" {flag}"))
                        .trim()
                        .to_string();
                }
            }
            if (global && project) || (local && (global || project)) {
                return Err(
                    "Usage: /refine [--local|--project|--global] [instructions]".to_string()
                );
            }
            if rollback_id.is_empty() {
                return Err("Usage: /refine rollback <refinement-id>".to_string());
            }
            return Ok(RefineCommandOptions {
                instructions: None,
                rollback_id: Some(rollback_id),
                global,
                project,
            });
        }
    }
    Ok(RefineCommandOptions {
        instructions: (!rest.is_empty()).then(|| rest.to_string()),
        rollback_id: None,
        global,
        project,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn refine_options_parsing() {
        assert_eq!(
            parse_refine_command_options("do the thing").unwrap(),
            RefineCommandOptions {
                instructions: Some("do the thing".to_string()),
                rollback_id: None,
                global: false,
                project: false,
            }
        );
        assert_eq!(
            parse_refine_command_options("").unwrap(),
            RefineCommandOptions::default()
        );
        assert_eq!(
            parse_refine_command_options("--global tweak").unwrap(),
            RefineCommandOptions {
                instructions: Some("tweak".to_string()),
                rollback_id: None,
                global: true,
                project: false,
            }
        );
        assert_eq!(
            parse_refine_command_options("rollback ref_123").unwrap(),
            RefineCommandOptions {
                instructions: None,
                rollback_id: Some("ref_123".to_string()),
                global: false,
                project: false,
            }
        );
        assert!(
            parse_refine_command_options("--global rollback ref_123")
                .unwrap()
                .global
        );
        assert_eq!(
            parse_refine_command_options("--project tweak").unwrap(),
            RefineCommandOptions {
                instructions: Some("tweak".to_string()),
                rollback_id: None,
                global: false,
                project: true,
            }
        );
        assert!(
            parse_refine_command_options("rollback ref_123 --project")
                .unwrap()
                .project
        );
        assert_eq!(
            parse_refine_command_options("--global --project tweak").unwrap_err(),
            "Usage: /refine [--local|--project|--global] [instructions]"
        );
        assert_eq!(
            parse_refine_command_options("rollback").unwrap_err(),
            "Usage: /refine rollback <refinement-id>"
        );
        assert_eq!(
            parse_refine_command_options("rollback ").unwrap_err(),
            "Usage: /refine rollback <refinement-id>"
        );
    }

    #[test]
    fn session_command_extraction() {
        let registry = SlashCommandRegistry::builtin();
        let command = parse_session_command(&registry, "/compact focus on tests").unwrap();
        assert_eq!(command.name, "compact");
        assert_eq!(command.args, "focus on tests");
        assert!(parse_session_command(&registry, "/model").is_none());
        assert!(parse_session_command(&registry, "/unknown x").is_none());
    }
}
