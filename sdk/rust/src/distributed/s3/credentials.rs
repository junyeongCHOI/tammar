use super::*;
use aws_config::{default_provider::credentials::DefaultCredentialsChain, Region};
use aws_credential_types::{provider::ProvideCredentials, Credentials};
use std::time::SystemTime;

#[derive(Default)]
pub(super) struct Cache(Mutex<Option<(Instant, Credentials)>>);

impl Cache {
    pub(super) fn get(&self, region: &str) -> Result<Credentials> {
        let mut cached = self.0.lock().map_err(|_| "Credential cache unavailable")?;
        if let Some((loaded, value)) = cached.as_ref() {
            let renew = SystemTime::now() + Duration::from_secs(60);
            if loaded.elapsed() < Duration::from_secs(300)
                && value.expiry().is_none_or(|t| t > renew)
            {
                return Ok(value.clone());
            }
        }
        // Keep provider I/O outside any Tokio executor used by the caller.
        let region = Region::new(region.to_owned());
        let value = thread::Builder::new()
            .name("tammar-credentials".into())
            .spawn(move || -> Result<Credentials> {
                let rt = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()?;
                rt.block_on(async {
                    let provider = DefaultCredentialsChain::builder()
                        .region(region)
                        .build()
                        .await;
                    Ok(tokio::time::timeout(
                        Duration::from_secs(20),
                        provider.provide_credentials(),
                    )
                    .await??)
                })
            })?
            .join()
            .map_err(|_| "AWS credential provider stopped")??;
        *cached = Some((Instant::now(), value.clone()));
        Ok(value)
    }
}
