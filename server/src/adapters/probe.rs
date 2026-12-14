use std::time::Duration;

use async_trait::async_trait;

use crate::ports::ProbePort;

pub struct HttpProbe {
    client: reqwest::Client,
    url: &'static str,
}

impl HttpProbe {
    pub fn new() -> Self {
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(4))
            .build()
            .expect("reqwest client");
        Self {
            client,
            url: "https://api.yani.tv/anime?limit=1",
        }
    }
}

impl Default for HttpProbe {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl ProbePort for HttpProbe {
    async fn online(&self) -> bool {
        self.client
            .get(self.url)
            .header("Accept", "application/json")
            .send()
            .await
            .map(|response| response.status().is_success())
            .unwrap_or(false)
    }
}
