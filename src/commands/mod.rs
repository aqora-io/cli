mod auth;
mod competition;
mod dataset;
mod git;
mod global_args;
mod info;
mod job;
mod login;
mod model;
mod new;
mod pair;
mod store;
mod version;

use serde::Serialize;

pub use global_args::GlobalArgs;

use auth::{auth, Auth};
use competition::{competition, Competition};
use dataset::{dataset, Dataset};
use git::{git, Git};
use info::{info, Info};
use job::{job, Job};
use login::{login, Login};
use model::{model, Model};
use new::{new, New};
use pair::{pair, Pair};
use store::{store, Store};

use crate::{colors::ColorChoiceExt, commands::version::version, shutdown::shutdown_signal};
use clap::{CommandFactory, Parser, Subcommand};

#[derive(Parser, Debug, Serialize)]
#[command(author, version = version(), about)]
pub struct Cli {
    #[command(flatten)]
    pub global: GlobalArgs,
    #[command(subcommand)]
    pub commands: Commands,
}

#[derive(Subcommand, Debug, Serialize)]
pub enum Commands {
    #[command(hide = true)]
    New {
        #[command(subcommand)]
        args: New,
    },
    #[clap(hide = true)]
    Dataset {
        #[command(subcommand)]
        args: Dataset,
    },
    /// Submit to competitions and follow your submissions' evaluations
    Competition {
        #[command(subcommand)]
        args: Competition,
    },
    /// Inspect and download provider models
    Model {
        #[command(subcommand)]
        args: Model,
    },
    /// Download payloads from provider jobs
    Job {
        #[command(subcommand)]
        args: Job,
    },
    Pair(Pair),
    Login(Login),
    Auth {
        #[command(subcommand)]
        args: Auth,
    },
    Store {
        #[command(subcommand)]
        args: Store,
    },
    #[command(hide = true)]
    Info(Info),
    Git {
        #[command(subcommand)]
        args: Git,
    },
}

impl Cli {
    async fn do_run(self) -> crate::error::Result<()> {
        let global = self.global;
        if let Err(err) = global.validate() {
            let mut cmd = Self::command();
            cmd.error(clap::error::ErrorKind::InvalidValue, err).exit();
        }
        global.color.set_override();
        // Competition commands handle interrupts themselves: `submit` deletes
        // its draft, and `--json` reports them.
        let handles_interrupts = matches!(self.commands, Commands::Competition { .. });
        let run = async move {
            match self.commands {
                Commands::New { args } => new(args, global).await,
                Commands::Dataset { args } => dataset(args, global).await,
                Commands::Competition { args } => competition(args, global).await,
                Commands::Git { args } => git(args, global).await,
                Commands::Model { args } => model(args, global).await,
                Commands::Job { args } => job(args, global).await,
                Commands::Pair(args) => pair(args, global).await,
                Commands::Login(args) => login(args, global).await,
                Commands::Auth { args } => auth(args, global).await,
                Commands::Store { args } => store(args, global).await,
                Commands::Info(args) => info(args, global).await,
            }
        };
        if handles_interrupts {
            return run.await;
        }
        tokio::select! {
            res = run => res,
            _ = shutdown_signal() => Err(crate::error::user("Interrupted", "")),
        }
    }

    pub async fn run(self) -> bool {
        let command_context =
            sentry::protocol::Context::Other(std::collections::BTreeMap::from([(
                "args".into(),
                serde_json::to_value(&self).unwrap_or_default(),
            )]));

        let runtime_context = pyo3::Python::attach(|py| sentry::protocol::RuntimeContext {
            name: Some("Python".into()),
            version: Some(py.version().into()),
            ..Default::default()
        });

        sentry::configure_scope(move |scope| {
            scope.set_context("command", command_context);
            scope.set_context("python", runtime_context);
        });

        if let Err(run_error) = self.do_run().await {
            if run_error.is_user() {
                tracing::error!(
                    error = &run_error as &dyn std::error::Error,
                    is_user = true,
                    "{run_error}"
                );
            } else {
                tracing::error!(error = &run_error as &dyn std::error::Error, "{run_error}");
            }
            false
        } else {
            true
        }
    }
}
