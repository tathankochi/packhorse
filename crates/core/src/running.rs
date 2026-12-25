use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

/// A relay or an endpoint that runs in the background.
///
/// Dropping this does not stop it. Call [`stop`](Self::stop) before the program ends, so that
/// work in progress is finished and other processes can go on without a pause.
#[derive(Debug)]
pub struct Running {
    pub(crate) stop: CancellationToken,
    pub(crate) task: JoinHandle<()>,
}

impl Running {
    /// Takes no new work, waits for the work in progress, and returns when all is done.
    ///
    /// # Panics
    ///
    /// If the background task panicked.
    pub async fn stop(self) {
        self.stop.cancel();
        if let Err(error) = self.task.await
            && error.is_panic()
        {
            std::panic::resume_unwind(error.into_panic());
        }
    }
}
