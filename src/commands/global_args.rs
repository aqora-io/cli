use crate::{
    colors::{ColorChoice, ColorChoiceExt},
    dialog::{Confirm, FuzzySelect},
    dirs::config_home,
    dotenv::{self, DotEnv},
    error::{self, Result},
    graphql_client::{
        api_key_client, authenticate_client, graphql_url, unauthenticated_client, GraphQLClient,
    },
    progress_bar::default_spinner,
};
use aqora_client::ClientOptions;
use clap::Args;
use comfy_table::Table;
use indicatif::ProgressBar;
use serde::Serialize;
use std::{path::PathBuf, str::FromStr};
use url::Url;

const HELP_HEADING: &str = "Global options";

/// An API key (`aq.…`), kept out of logs.
#[derive(Clone)]
pub struct ApiKey(String);

impl ApiKey {
    pub fn secret(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Debug for ApiKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ApiKey(..)")
    }
}

impl FromStr for ApiKey {
    type Err = String;
    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let value = value.trim();
        if value.is_empty() {
            return Err("the API key is empty".into());
        }
        Ok(Self(value.to_string()))
    }
}

/// Aqora respects your privacy and follows https://consoledonottrack.com/ :
/// when $DO_NOT_TRACK environment variable is defined, Aqora will not
/// record any statistics or report any incidents.
#[derive(Args, Debug, Serialize, Clone)]
pub struct GlobalArgs {
    #[arg(
        help_heading = HELP_HEADING,
        long,
        default_value = "https://aqora.io",
        env = "AQORA_URL",
        global = true,
        hide = true
    )]
    pub url: String,
    #[arg(
        help_heading = HELP_HEADING,
        long,
        env = "AQORA_ALLOW_INSECURE_HOST",
        global = true,
        hide = true
    )]
    pub allow_insecure_host: bool,
    /// Authenticate with this API key (`aq.…`, e.g. the one in a competition
    /// kit's `.env`) instead of `aqora login`'s credentials. Without it nor
    /// $AQORA_API_KEY, the `.env` of the current directory (or of its nearest
    /// parent with one) is read for AQORA_API_KEY and AQORA_URL
    #[arg(
        help_heading = HELP_HEADING,
        long,
        env = dotenv::API_KEY_VAR,
        hide_env_values = true,
        global = true,
        value_name = "KEY"
    )]
    #[serde(skip_serializing)]
    pub api_key: Option<ApiKey>,
    #[arg(
        help_heading = HELP_HEADING,
        long,
        env = "AQORA_CONFIG_HOME",
        global = true
    )]
    pub config_home: Option<PathBuf>,
    #[arg(
        help_heading = HELP_HEADING,
        value_enum,
        long,
        default_value_t = ColorChoice::Auto,
        global = true
    )]
    pub color: ColorChoice,
    #[arg(
        help_heading = HELP_HEADING,
        short = 'y',
        long = "no-prompt",
        help = "Skip interactive dialogs and automatically confirm",
        default_value_t = false,
        global = true
    )]
    pub no_prompt: bool,
    #[arg(
        help_heading = HELP_HEADING,
        short = 'k',
        long = "no-tick",
        help = "Do not use a steady tick for progress bars",
        default_value_t = false,
        global = true
    )]
    pub no_tick: bool,
    #[arg(skip)]
    pub program_path: PathBuf,
}

impl GlobalArgs {
    pub fn validate(&self) -> Result<(), String> {
        if let Err(err) = Url::parse(&self.url) {
            return Err(format!("Invalid url: {}", err));
        }
        Ok(())
    }

    /// Fill what the command line and the environment left out from the
    /// nearest `.env` file: the url, unless given (`url_given`), and the API
    /// key, if it is for that url.
    pub fn apply_dotenv(&mut self, url_given: bool) {
        if url_given && self.api_key.is_some() {
            return;
        }
        let dotenv = DotEnv::current();
        if !url_given {
            if let Some(url) = &dotenv.url {
                self.url = url.clone();
            }
        }
        if self.api_key.is_none() {
            if let Ok(url) = Url::parse(&self.url) {
                self.api_key = dotenv.api_key_for(&url).and_then(|key| key.parse().ok());
            }
        }
    }

    pub fn aqora_url(&self) -> Result<Url> {
        Ok(Url::parse(&self.url)?)
    }

    pub fn graphql_url(&self) -> Result<Url> {
        graphql_url(&self.aqora_url()?)
    }

    pub async fn config_home(&self) -> Result<PathBuf> {
        let path = match &self.config_home {
            Some(path) => path.clone(),
            None => config_home()?,
        };
        if tokio::fs::read_dir(&path).await.is_err() {
            tokio::fs::create_dir_all(&path).await.map_err(|e| {
                error::user(
                    &format!(
                        "Failed to create config directory at {}: {}",
                        path.display(),
                        e
                    ),
                    "Make sure you have the necessary permissions",
                )
            })?;
        }
        Ok(path)
    }

    #[inline]
    fn client_options(&self) -> ClientOptions {
        ClientOptions {
            allow_insecure_host: self.allow_insecure_host,
        }
    }

    #[inline]
    pub fn unauthenticated_graphql_client(&self) -> Result<GraphQLClient> {
        unauthenticated_client(self.aqora_url()?, self.client_options())
    }

    pub async fn graphql_client(&self) -> Result<GraphQLClient> {
        let unauthenticated_client = self.unauthenticated_graphql_client()?;
        if let Some(api_key) = &self.api_key {
            return api_key_client(unauthenticated_client, api_key.secret());
        }
        match self.config_home().await {
            Ok(config_home) => Ok(authenticate_client(config_home, unauthenticated_client).await?),
            Err(err) => {
                tracing::warn!("Could not access credentials: {}", err.description());
                Ok(unauthenticated_client)
            }
        }
    }

    pub fn confirm(&self) -> Confirm {
        Confirm::new()
            .with_theme(self.color.dialoguer())
            .no_prompt(self.no_prompt)
    }

    pub fn fuzzy_select(&self) -> FuzzySelect {
        FuzzySelect::new()
            .with_theme(self.color.dialoguer())
            .no_prompt(self.no_prompt)
    }

    pub fn spinner(&self) -> ProgressBar {
        default_spinner(!self.no_tick)
    }

    pub fn table(&self) -> Table {
        let mut table = Table::new();
        if matches!(self.color.forced(), ColorChoice::Always) {
            table
                .load_preset(comfy_table::presets::UTF8_FULL)
                .apply_modifier(comfy_table::modifiers::UTF8_ROUND_CORNERS);
        }
        table
    }
}
