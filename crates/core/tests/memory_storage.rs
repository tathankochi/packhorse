//! The in-memory storage has to behave like a real one, or the simulation proves nothing.

use packhorse_core::testing::{MemoryStorage, check_storage};

#[tokio::test(start_paused = true)]
async fn keeps_its_promises() {
    check_storage(|| async { MemoryStorage::new() }).await;
}
