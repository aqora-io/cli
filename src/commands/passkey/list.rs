use chrono::format::StrftimeItems;
use clap::Args;
use serde::Serialize;

use crate::{
    commands::GlobalArgs,
    error::Result,
    graphql_client::{custom_scalars::*, GraphQLClient},
};
use graphql_client::GraphQLQuery;

const NAIVE_DATE_TIME_FMT: StrftimeItems<'static> = StrftimeItems::new("%Y-%m-%dT%H:%M:%S");

/// List current user passkeys from Aqora.io
#[derive(Args, Debug, Serialize)]
pub struct List {
    /// The maximum number of passkey returned.
    #[arg(short, long, default_value_t = 10)]
    limit: u16,
}

#[derive(GraphQLQuery)]
#[graphql(
    query_path = "src/graphql/get_viewer_passkeys.graphql",
    schema_path = "schema.graphql",
    response_derives = "Debug"
)]
pub struct GetViewerPasskeys;

async fn get_viewer_passkeys(
    client: &GraphQLClient,
    limit: u16,
) -> Result<get_viewer_passkeys::GetViewerPasskeysViewerOnUserPasskeys> {
    Ok(
        match client
            .send::<GetViewerPasskeys>(get_viewer_passkeys::Variables {
                limit: Some(limit as _),
            })
            .await?
            .viewer
        {
            get_viewer_passkeys::GetViewerPasskeysViewer::Organization => {
                tracing::error!("Organization does not have passkeys");
                unreachable!()
            }
            get_viewer_passkeys::GetViewerPasskeysViewer::User(viewer) => viewer.passkeys,
        },
    )
}

struct TableContext<'a, T> {
    value: T,
    global: &'a GlobalArgs,
}

impl From<TableContext<'_, get_viewer_passkeys::GetViewerPasskeysViewerOnUserPasskeys>>
    for comfy_table::Table
{
    fn from(
        ctx: TableContext<'_, get_viewer_passkeys::GetViewerPasskeysViewerOnUserPasskeys>,
    ) -> Self {
        let mut table = ctx.global.table();
        table.set_header(vec!["Label", "Last Used At", "Created At"]);

        let rows = ctx.value.nodes.into_iter().map(|node| {
            vec![
                node.label,
                match node.last_used_at {
                    Some(last_used_at) => last_used_at
                        .format_with_items(NAIVE_DATE_TIME_FMT)
                        .to_string(),
                    None => "Never used".to_string(),
                },
                node.created_at
                    .format_with_items(NAIVE_DATE_TIME_FMT)
                    .to_string(),
            ]
        });

        table.add_rows(rows);
        table
    }
}

pub async fn list(args: List, global: GlobalArgs) -> Result<()> {
    let client = global.graphql_client().await?;

    let table: comfy_table::Table = TableContext {
        value: get_viewer_passkeys(&client, args.limit).await?,
        global: &global,
    }
    .into();
    println!("{table}");

    Ok(())
}
