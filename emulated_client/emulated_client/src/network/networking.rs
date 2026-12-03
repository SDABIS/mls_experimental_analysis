use once_cell::sync::OnceCell;
use reqwest::{self, blocking::Client, StatusCode};
use url::Url;

use tls_codec::Serialize;

fn directory_client() -> Result<&'static Client, String> {
    static CLIENT: OnceCell<Client> = OnceCell::new();

    CLIENT
        .get_or_try_init(|| {
            Client::builder()
                .timeout(None)
                // Reuse the runtime while opening a new connection for each request.
                .http1_only()
                .pool_max_idle_per_host(0)
                .build()
        })
        .map_err(|e| format!("Failed to initialize Directory HTTP client: {e}"))
}

// TODO: return objects not bytes.

pub fn post(url: &Url, msg: &impl Serialize) -> Result<Vec<u8>, String> {
    let serialized_msg = msg.tls_serialize_detached().unwrap();
    tracing::debug!("Post {:?}", url);
    tracing::trace!("Payload: {:?}", serialized_msg);
    let client = directory_client()?;
    let response = client.post(url.to_string()).body(serialized_msg).send();
    if let Ok(r) = response {
        if r.status() != StatusCode::OK {
            return Err(format!("Error status code {:?}", r.status()));
        }
        match r.bytes() {
            Ok(bytes) => Ok(bytes.as_ref().to_vec()),
            Err(e) => Err(format!("Error retrieving bytes from response: {e:?}")),
        }
    } else {
        Err(format!("ERROR: {:?}", response.err()))
    }
}

pub fn get(url: &Url) -> Result<Vec<u8>, String> {
    tracing::debug!("Get {:?}", url);
    let client = directory_client()?;

    let response = client.get(url.to_string()).send();
    if let Ok(r) = response {
        if r.status() != StatusCode::OK {
            return Err(format!("Error status code {:?}", r.status()));
        }
        match r.bytes() {
            Ok(bytes) => {
                tracing::debug!("Received {} bytes", bytes.len());
                Ok(bytes.as_ref().to_vec())
            }
            Err(e) => Err(format!("Error retrieving bytes from response: {e:?}")),
        }
    } else {
        Err(format!("ERROR: {:?}", response.err()))
    }
}
