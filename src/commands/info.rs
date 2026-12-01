use crate::{
    commands::{version::python_version, GlobalArgs},
    error::Result,
    manifest::manifest_version,
};
use clap::Args;
use graphql_client::GraphQLQuery;
use pyo3::{prelude::PyAnyMethods, Python};
use serde::Serialize;
use std::env::{args, current_exe};
use which::which;

#[derive(GraphQLQuery)]
#[graphql(
    query_path = "src/graphql/viewer_info.graphql",
    schema_path = "schema.graphql",
    response_derives = "Debug"
)]
pub struct ViewerInfo;

pub async fn get_viewer_info(global: &GlobalArgs) -> Result<viewer_info::ViewerInfoViewer> {
    Ok(global
        .graphql_client()
        .await?
        .send::<ViewerInfo>(viewer_info::Variables {})
        .await?
        .viewer)
}

#[derive(Args, Debug, Serialize)]
#[command(author, version, about)]
pub struct Info;

pub async fn info(_: Info, global: GlobalArgs) -> Result<()> {
    let python_prefix = Python::attach(|py| {
        py.import(pyo3::intern!(py, "sys"))
            .and_then(|sys| sys.getattr(pyo3::intern!(py, "prefix")))
            .and_then(|prefix| prefix.extract::<String>())
    });
    let command = {
        if let Ok(path) = current_exe() {
            path.display().to_string()
        } else {
            let command = args().next().unwrap_or_else(|| "aqora".to_string());
            which(&command)
                .map(|c| c.display().to_string())
                .unwrap_or(command)
        }
    };
    let viewer = get_viewer_info(&global).await;
    tracing::info!("Command {}", command);
    tracing::info!("Version {}", manifest_version());
    tracing::info!("Python {}", python_version());
    tracing::info!(
        "Python Prefix {}",
        python_prefix.unwrap_or_else(|err| format!("[error: {err}]"))
    );
    tracing::info!(
        "Config {}",
        global
            .config_home()
            .await
            .map(|p| p.display().to_string())
            .unwrap_or_else(|err| format!("[error: {err}]"))
    );
    tracing::info!("URL {}", global.url);
    tracing::info!(
        "Viewer {}",
        viewer
            .map(|v| format!("{} {}", v.username, v.id))
            .unwrap_or_else(|err| format!("[error: {err}]"))
    );
    Ok(())
}
