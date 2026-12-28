#[cfg(not(windows))]
use super::ctap as platform;
#[cfg(windows)]
use super::windows as platform;

use crate::{
    commands::GlobalArgs,
    error::{self, Result},
    graphql_client::{custom_scalars::*, GraphQLClient},
};
use clap::Args;
use graphql_client::GraphQLQuery;
use serde::Serialize;
use uuid::Uuid;
use webauthn_authenticator_rs::prelude::{CreationChallengeResponse, RegisterPublicKeyCredential};
use webauthn_rs_proto::ResidentKeyRequirement;

#[derive(Args, Debug, Serialize)]
#[command(about = "Create a new passkey")]
pub struct New {
    #[arg(help = "The name of the passkey")]
    label: String,
    #[cfg(all(feature = "passkey-hybrid", not(windows)))]
    #[arg(
        long,
        help = "Create the passkey on a phone or tablet by scanning a QR code"
    )]
    phone: bool,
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
    let registration = client
        .send::<StartPasskeyRegistration>(start_passkey_registration::Variables { label })
        .await?
        .start_passkey_registration;

    let options = serde_json::from_value(registration.options).map_err(|err| {
        error::system_with_internal(
            "aqora sent passkey options that this version of the CLI does not understand",
            "Update the aqora CLI and try again",
            err,
        )
    })?;

    Ok((registration.ceremony, options))
}

pub async fn finish_passkey_registration(
    client: &GraphQLClient,
    ceremony: Uuid,
    credential: RegisterPublicKeyCredential,
) -> Result<()> {
    client
        .send::<FinishPasskeyRegistration>(finish_passkey_registration::Variables {
            ceremony,
            credential: serde_json::to_value(credential)?,
        })
        .await?;
    Ok(())
}

fn require_discoverable(options: &mut CreationChallengeResponse) {
    let selection = options
        .public_key
        .authenticator_selection
        .get_or_insert_with(Default::default);
    selection.require_resident_key = true;
    selection.resident_key = Some(ResidentKeyRequirement::Required);
}

pub async fn new(args: New, global: GlobalArgs) -> Result<()> {
    let origin = global.aqora_url()?;
    let client = global.graphql_client().await?;

    let (ceremony, mut options) = start_passkey_registration(&client, args.label.clone()).await?;
    require_discoverable(&mut options);

    #[cfg(all(feature = "passkey-hybrid", not(windows)))]
    let credential = if args.phone {
        super::ctap::register_with_phone(origin, options).await?
    } else {
        platform::register(origin, options).await?
    };
    #[cfg(not(all(feature = "passkey-hybrid", not(windows))))]
    let credential = platform::register(origin, options).await?;

    finish_passkey_registration(&client, ceremony, credential)
        .await
        .map_err(|error| {
            error::user_with_cause(
                "Your device created the passkey, but aqora could not save it",
                "Run the command again; the unused passkey can be deleted from your device",
                error,
            )
        })?;

    println!("Passkey \"{}\" created", args.label);
    Ok(())
}
