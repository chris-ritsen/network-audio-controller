use anyhow::Result;

use super::sockets::Monotonic;

pub struct Deadline {
    time: Monotonic,
    armed: Option<u64>,
}

impl Deadline {
    pub fn new(time: Monotonic) -> Result<Self> {
        Ok(Self {
            time,
            armed: None,
        })
    }

    pub fn arm(&mut self, deadline: Option<u64>) -> Result<()> {
        self.armed = deadline;
        Ok(())
    }

    pub async fn expired(&mut self) -> Result<()> {
        let Some(deadline) = self.armed else {
            return std::future::pending().await;
        };

        tokio::time::sleep_until(self.time.instant(deadline)?).await;
        self.armed = None;
        Ok(())
    }
}
