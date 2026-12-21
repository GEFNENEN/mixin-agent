//! The live session probes automatic review reads before it starts a child.
//!
//! Running RLM children and background shells hold the review. An active goal
//! and a factory run deliberately do not: a goal continuation is its own turn,
//! and a factory run is a separate activity. Only an armed goal continuation
//! defers an automatic review, because the goal owns that boundary.

/// The session probes the worker owns for review scheduling.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ReviewObservation {
    pub active_turn: bool,
    pub queued_user_input: bool,
    pub running_children: u32,
    pub background_shells: u32,
    pub goal_continuation_armed: bool,
    /// Observed for completeness; a factory run never holds review.
    pub factory_active: bool,
}

impl ReviewObservation {
    /// Quiescent and with no armed goal continuation: the automatic review
    /// eligibility gate. Automatic review is best-effort and never queues.
    #[must_use]
    pub const fn auto_quiescent(self) -> bool {
        !self.active_turn
            && !self.queued_user_input
            && self.running_children == 0
            && self.background_shells == 0
            && !self.goal_continuation_armed
    }
}
