use std::time::Duration;

use async_trait::async_trait;

use crate::ports::ProbePort;

pub struct HttpProbe {
    client: reqwest::Client,
}

impl HttpProbe {
    pub fn new() -> Self {
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(4))
            .build()
            .expect("reqwest client");
        Self { client }
    }
}

impl Default for HttpProbe {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl ProbePort for HttpProbe {
    async fn online(&self, url: &str, headers: &[(String, String)]) -> bool {
        if url.is_empty() {
            return false;
        }

        let mut request = self
            .client
            .get(url)
            .header("Accept", "text/html,application/json,*/*");
        for (name, value) in headers {
            request = request.header(name.as_str(), value.as_str());
        }

        // Any HTTP response (even 403/404) proves the network path works.
        request.send().await.is_ok()
    }
}
