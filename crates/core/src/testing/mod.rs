//! An in-memory storage and broker, to test handlers without a database, and the checks that
//! every [`Storage`](crate::Storage) has to pass.

mod broker;
mod checks;
mod storage;

pub use broker::{MemoryBroker, MemoryDelivery, MemorySubscription};
pub use checks::check_storage;
pub use storage::{MemoryConnection, MemoryError, MemoryStorage, MemoryTransaction, MemoryWaiter};
