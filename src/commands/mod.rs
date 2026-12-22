mod add;
mod auth;
mod clean;
mod dataset;
mod git;
mod global_args;
mod info;
mod install;
mod job;
mod lab;
mod login;
mod model;
mod new;
mod pair;
mod passkey;
mod python;
mod remove;
mod shell;
mod store;
mod template;
mod test;
mod upload;
mod version;

use serde::Serialize;

pub use global_args::GlobalArgs;

use add::{add, Add};
use auth::{auth, Auth};
use clean::{clean, Clean};
use dataset::{dataset, Dataset};
use git::{git, Git};
use info::{info, Info};
use install::{install, Install};
use job::{job, Job};
use lab::{lab, Lab};
use login::{login, Login};
use model::{model, Model};
use new::{new, New};
use pair::{pair, Pair};
use passkey::{passkey, Passkey};
use python::{python, Python};
use remove::{remove, Remove};
use shell::{shell, Shell};
use store::{store, Store};
use template::{template, Template};
use test::{test, Test};
use upload::{upload, Upload};

use crate::{
    colors::ColorChoiceExt, commands::version::version, revert_file::revert_all,
    shutdown::shutdown_signal,
};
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
    Install(Install),
    New {
        #[command(subcommand)]
        args: New,
    },
    #[clap(hide = true)]
    Dataset {
        #[command(subcommand)]
        args: Dataset,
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
    Python(Python),
    Shell(Shell),
    Store {
        #[command(subcommand)]
        args: Store,
    },
    Test(Test),
    Upload(Upload),
    Template(Template),
    Clean(Clean),
    Add(Add),
    Remove(Remove),
    #[command(hide = true)]
    Info(Info),
    Lab(Lab),
    Git {
        #[command(subcommand)]
        args: Git,
    },
    Passkey {
        #[command(subcommand)]
        args: Passkey,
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
        let run = async move {
            match self.commands {
                Commands::Install(args) => install(args, global).await,
                Commands::New { args } => new(args, global).await,
                Commands::Dataset { args } => dataset(args, global).await,
                Commands::Git { args } => git(args, global).await,
                Commands::Model { args } => model(args, global).await,
                Commands::Job { args } => job(args, global).await,
                Commands::Pair(args) => pair(args, global).await,
                Commands::Login(args) => login(args, global).await,
                Commands::Auth { args } => auth(args, global).await,
                Commands::Python(args) => python(args, global).await,
                Commands::Shell(args) => shell(args, global).await,
                Commands::Store { args } => store(args, global).await,
                Commands::Test(args) => test(args, global).await,
                Commands::Lab(args) => lab(args, global).await,
                Commands::Upload(args) => upload(args, global).await,
                Commands::Template(args) => template(args, global).await,
                Commands::Clean(args) => clean(args, global).await,
                Commands::Info(args) => info(args, global).await,
                Commands::Add(args) => add(args, global).await,
                Commands::Remove(args) => remove(args, global).await,
                Commands::Passkey { args } => passkey(args, global).await,
            }
        };
        tokio::select! {
            res = run => res,
            _ = shutdown_signal() => {
                tracing::warn!("Exiting!");
                revert_all()?;
                Ok(())
            }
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
