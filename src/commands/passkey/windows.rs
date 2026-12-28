use crate::error::Result;
use url::Url;
use webauthn_authenticator_rs::{
    prelude::{CreationChallengeResponse, RegisterPublicKeyCredential},
    win10::Win10,
    WebauthnAuthenticator,
};

pub async fn register(
    origin: Url,
    options: CreationChallengeResponse,
) -> Result<RegisterPublicKeyCredential> {
    eprintln!("Follow the instructions in the Windows Security window");
    tokio::task::spawn_blocking(move || Win10::default().do_registration(origin, options))
        .await
        .map_err(crate::commands::passkey::error::crashed)?
        .map_err(crate::commands::passkey::error::from_windows)
}
