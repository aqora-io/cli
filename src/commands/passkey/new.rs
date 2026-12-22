use crate::{
    error::Result,
    graphql_client::{custom_scalars::*, GraphQLClient},
};
use clap::Args;
use graphql_client::GraphQLQuery;
use serde::Serialize;
use tracing::info;
use uuid::Uuid;
use webauthn_authenticator_rs::{
    ctap2::CtapAuthenticator,
    prelude::{CreationChallengeResponse, RegisterPublicKeyCredential},
    transport::{AnyTransport, TokenEvent, Transport as _},
    ui::{Cli, UiCallback},
    AuthenticatorBackend, WebauthnAuthenticator,
};

use crate::commands::GlobalArgs;

/// Create a new passkey
#[derive(Args, Debug, Serialize)]
pub struct New {
    /// The name of the passkey
    label: String,
}

#[derive(GraphQLQuery)]
#[graphql(
    query_path = "src/graphql/start_passkey_registration.graphql",
    schema_path = "schema.graphql",
    response_derives = "Debug"
)]
pub struct StartPasskeyRegistration;

#[derive(GraphQLQuery)]
#[graphql(
    query_path = "src/graphql/finish_passkey_registration.graphql",
    schema_path = "schema.graphql",
    response_derives = "Debug"
)]
pub struct FinishPasskeyRegistration;

pub async fn start_passkey_registration(
    client: &GraphQLClient,
    label: String,
) -> Result<(Uuid, CreationChallengeResponse)> {
    let start_registration = client
        .send::<StartPasskeyRegistration>(start_passkey_registration::Variables { label })
        .await?
        .start_registration;

    let ceremony = start_registration.ceremony;
    let ccr: CreationChallengeResponse =
        serde_json::from_value(start_registration.options).expect("not the right object bnruhh");

    Ok((ceremony, ccr))
}

pub async fn finish_passkey_registration(
    client: &GraphQLClient,
    ceremony: Uuid,
    register_public_key_credential: RegisterPublicKeyCredential,
) -> Result<()> {
    let finish_registration = client
        .send::<FinishPasskeyRegistration>(finish_passkey_registration::Variables {
            ceremony,
            credential: serde_json::to_value(register_public_key_credential)
                .expect("should be able to serdifined"),
        })
        .await?
        .finish_registration;

    println!("well registered: {:?}", finish_registration.label);

    Ok(())
}

async fn select_transport<U: UiCallback>(ui: &U) -> impl AuthenticatorBackend + '_ {
    use futures::StreamExt;

    let reader = AnyTransport::new().await.unwrap();
    info!("Using reader: {:?}", reader);

    match reader.watch().await {
        Ok(mut tokens) => {
            while let Some(event) = tokens.next().await {
                match event {
                    TokenEvent::Added(token) => {
                        let auth = CtapAuthenticator::new(token, ui).await;

                        if let Some(auth) = auth {
                            return auth;
                        }
                    }

                    TokenEvent::EnumerationComplete => {
                        info!("device enumeration completed without detecting a FIDO2 authenticator, connect one to authenticate!");
                    }

                    TokenEvent::Removed(_) => {}
                }
            }
        }
        Err(e) => panic!("Error: {e:?}"),
    }

    panic!("No tokens available!");
}

pub async fn new(args: New, global: GlobalArgs) -> Result<()> {
    let ui = Cli {};
    let client = global.graphql_client().await?;

    // 1. start registration, get the creation challenge response
    let (ceremony, options) = start_passkey_registration(&client, args.label).await?;

    // 2. select a backend to use a passkey
    let mut u = select_transport(&ui).await;

    let reg = u
        .do_registration(global.aqora_url().expect("should be here"), options)
        .expect("should work");

    // 3. perform registration and send back the credential to graphql
    // to finish registration.
    let _ = finish_passkey_registration(&client, ceremony.clone(), reg).await;

    Ok(())
}
