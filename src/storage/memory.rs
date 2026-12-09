use super::{HardState, Result, Storage};

/// Keeps everything in memory. Used by tests and the simulator until a disk
/// backend is ready. Nothing survives the process.
#[derive(Debug, Default)]
pub struct MemStorage {
    hard_state: HardState,
}

impl MemStorage {
    /// Makes an empty store.
    pub fn new() -> Self {
        Self::default()
    }
}

impl Storage for MemStorage {
    fn hard_state(&self) -> Result<HardState> {
        Ok(self.hard_state)
    }

    fn save_hard_state(&mut self, state: HardState) -> Result<()> {
        self.hard_state = state;
        Ok(())
    }
}
