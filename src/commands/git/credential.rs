use std::{collections::HashMap, io, str};

use aqora_client::ClientOptions;
use clap::Args;
use serde::Serialize;
use url::Url;

use crate::{
    commands::GlobalArgs,
    credentials::load_refreshed_credentials,
    dirs::credentials_path,
    error::{self, Result},
    graphql_client::unauthenticated_client,
};

#[derive(Args, Debug, Serialize)]
pub struct Credential {
    action: String,
}

pub async fn credential(args: Credential, global: GlobalArgs) -> Result<()> {
    let attrs = Attrs::read_stdin()?;

    match args.action.as_str() {
        "get" => match credential_get(global, attrs).await {
            Ok(attrs) => {
                attrs.write_stdout()?;
                Ok(())
            }
            Err(error) => {
                Attrs::new([("quit", b"1")]).write_stdout()?;
                Err(error)
            }
        },
        "store" => Ok(()),
        "erase" => Ok(()),
        _ => Ok(()),
    }
}

async fn credential_get(global: GlobalArgs, input: Attrs) -> Result<Attrs> {
    let url = if let Some((protocol, host)) = input.get_str("protocol")?.zip(input.get_str("host")?)
    {
        Url::parse(&format!("{protocol}://{host}"))?
    } else {
        return Ok(Attrs::default());
    };

    let path = credentials_path(global.config_home().await?);
    let client = unauthenticated_client(url.clone(), ClientOptions::default())?;
    let loaded = load_refreshed_credentials(&path, &url, &client)
        .await
        .map_err(|e| {
            error::system(
                &format!("Failed to load credentials for {url}: {e}"),
                "Check your configuration and try again.",
            )
        })?;
    let Some((_guard, credentials)) = loaded else {
        return Err(error::user(
            &format!("Not logged in to {url}"),
            "Run 'aqora login' to authenticate.",
        ));
    };

    Ok(Attrs::new([
        ("username", b"oauth2".to_vec()),
        ("password", credentials.access_token.into_bytes()),
    ]))
}

#[derive(Clone, Debug, Default)]
struct Attrs(HashMap<String, Vec<u8>>);

impl Attrs {
    fn read_from(reader: &mut impl io::BufRead) -> io::Result<Self> {
        let mut attrs = HashMap::new();
        loop {
            let mut key = Vec::new();
            let read = reader.read_until(b'=', &mut key)?;
            if read == 0 {
                break;
            }
            key.pop();

            let mut value = Vec::new();
            let read = reader.read_until(b'\n', &mut value)?;
            if read == 0 {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
            value.pop();

            attrs.insert(String::from_utf8(key).map_err(io::Error::other)?, value);
        }

        Ok(Self(attrs))
    }

    fn read_stdin() -> io::Result<Self> {
        let mut stdin = io::stdin().lock();
        Self::read_from(&mut stdin)
    }

    fn get_str(&self, key: &str) -> Result<Option<&str>> {
        self.0
            .get(key)
            .map(|value| str::from_utf8(value))
            .transpose()
            .map_err(|error| {
                error::system_with_internal(
                    &format!("Expected unicode data for attribute {key:?}"),
                    "",
                    error,
                )
            })
    }

    fn new<K: Into<String>, V: Into<Vec<u8>>>(entries: impl IntoIterator<Item = (K, V)>) -> Self {
        Self(
            entries
                .into_iter()
                .map(|(key, value)| (key.into(), value.into()))
                .collect(),
        )
    }

    fn write_to(&self, writer: &mut impl io::Write) -> io::Result<()> {
        for (key, value) in &self.0 {
            write!(writer, "{key}=")?;
            writer.write_all(value)?;
            writer.write_all(b"\n")?;
        }
        Ok(())
    }

    fn write_stdout(&self) -> io::Result<()> {
        let mut stdout = io::stdout().lock();
        self.write_to(&mut stdout)
    }
}
