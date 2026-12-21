//! The durable audit row every kernel restart appends (`kernel_restart`):
//! which mode ran, whether a kernel was really torn down, and whether a saved
//! namespace existed at the request. The row is an audit entry, not a message,
//! so it never enters the model context.

use crate::kernel::provisioner::{KernelRestartMode, KernelRestartOutcome};

pub const KERNEL_RESTART_AUDIT_CUSTOM_TYPE: &str = "kernel_restart";

/// The row data: the truthful restart facts a later inspection needs.
#[must_use]
pub fn audit_data(mode: KernelRestartMode, outcome: &KernelRestartOutcome) -> serde_json::Value {
    serde_json::json!({
        "mode": mode.as_str(),
        "hadKernel": outcome.had_kernel,
        "hadSnapshot": outcome.had_snapshot,
        "snapshotAvailable": outcome.snapshot_available,
        "discardError": &outcome.discard_error,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn audit_names_the_mode_and_every_restart_fact() {
        let outcome = KernelRestartOutcome {
            had_kernel: false,
            had_snapshot: true,
            snapshot_available: false,
            discard_error: None,
        };
        assert_eq!(
            audit_data(KernelRestartMode::Reset, &outcome),
            serde_json::json!({
                "mode": "reset",
                "hadKernel": false,
                "hadSnapshot": true,
                "snapshotAvailable": false,
                "discardError": null,
            })
        );
        assert_eq!(
            audit_data(KernelRestartMode::Restore, &outcome)["mode"],
            serde_json::json!("restore")
        );
    }

    #[test]
    fn audit_carries_a_failed_discard() {
        let outcome = KernelRestartOutcome {
            had_kernel: true,
            had_snapshot: true,
            snapshot_available: false,
            discard_error: Some("locked".to_string()),
        };
        assert_eq!(
            audit_data(KernelRestartMode::Reset, &outcome)["discardError"],
            serde_json::json!("locked")
        );
    }
}
