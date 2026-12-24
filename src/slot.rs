use crate::{LimitExceeded, Tenant, future::TenantFuture};

/// A place for one task under the tenant's task limit.
///
/// Dropping it gives the place back.
#[derive(Debug)]
#[must_use]
pub struct Slot {
    tenant: Tenant,
}

impl Slot {
    pub(crate) fn take(tenant: &Tenant) -> Result<Self, LimitExceeded> {
        tenant.budget().take_slot()?;
        Ok(Self {
            tenant: tenant.clone(),
        })
    }

    pub(crate) fn tenant(&self) -> &Tenant {
        &self.tenant
    }

    /// The task can still be refused if the tenant is over its memory limit by then.
    pub fn run<F: Future>(
        self,
        future: F,
    ) -> impl Future<Output = Result<F::Output, LimitExceeded>> + use<F> {
        TenantFuture::with_slot(self.tenant.clone(), Ok(self), future)
    }

    /// The task can still be refused if the tenant is over its memory limit by then.
    #[cfg(feature = "tokio")]
    #[track_caller]
    pub fn spawn<F>(self, future: F) -> tokio::task::JoinHandle<Result<F::Output, LimitExceeded>>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        tokio::spawn(self.run(future))
    }
}

impl Drop for Slot {
    fn drop(&mut self) {
        self.tenant.budget().free_slot();
    }
}
