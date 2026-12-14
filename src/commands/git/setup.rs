use std::{collections::HashMap, env, fmt::Write, fs, io, iter, path::PathBuf};

use clap::Args;
use owo_colors::OwoColorize as _;
use serde::Serialize;

use crate::{
    commands::GlobalArgs,
    error::{self, Result},
};

#[derive(Debug, Args, Serialize)]
pub struct Setup {
    #[arg(long)]
    uninstall: bool,
}

pub async fn setup(args: Setup, global: GlobalArgs) -> Result<()> {
    if args.uninstall {
        uninstall(global).await
    } else {
        install(global).await
    }
}

async fn install(global: GlobalArgs) -> Result<()> {
    let mut global_config = open_global_gitconfig()?;

    let cur_program = global
        .program_path
        .to_str()
        .ok_or_else(|| error::user("Cannot encode aqora program path to unicode", ""))?;

    // Git calls helper using a UNIX shell so we need to change path separators
    #[cfg(target_os = "windows")]
    let cur_program = cur_program.replace(std::path::MAIN_SEPARATOR, "/");

    clear_gitconfig_section(&mut global_config, &global.url)?;

    let config_name = format!("credential.{url}.helper", url = global.url);

    let mut config_value = format!("!{cur_program}");
    if let Some(config_home) = &global.config_home {
        let _ = config_value.write_fmt(format_args!(" --config-home {}", config_home.display()));
    }
    config_value.push_str(" git credential");

    // Reset any other helper configured
    global_config
        .set_str(&config_name, "")
        .map_err(|error| error::system_with_internal("Cannot add credential helper", "", error))?;

    // Configure aqora credential helper
    global_config
        .add_str(&config_name, &config_value)
        .map_err(|error| error::system_with_internal("Cannot add credential helper", "", error))?;

    println!(
        "{} Git has been set up to use {cur_program}",
        " ".if_supports_color(owo_colors::Stream::Stdout, |_| "🎉"),
    );

    Ok(())
}

async fn uninstall(global: GlobalArgs) -> Result<()> {
    let mut global_config = open_global_gitconfig()?;
    clear_gitconfig_section(&mut global_config, &global.url)?;
    println!(
        "{} Git has been unconfigured for Aqora",
        " ".if_supports_color(owo_colors::Stream::Stdout, |_| "🎉"),
    );

    Ok(())
}

fn find_global_gitconfig() -> Result<Option<PathBuf>> {
    if let Some(config) = env::var_os("GIT_CONFIG_GLOBAL")
        .filter(|config| fs::metadata(config).is_ok_and(|meta| meta.is_file()))
    {
        return Ok(Some(config.into()));
    }

    let result = git2::Config::find_global().or_else(|_| git2::Config::find_xdg());
    match result {
        Ok(config) => Ok(Some(config)),
        Err(error) if error.code() == git2::ErrorCode::NotFound => Ok(None),
        Err(error) => Err(error::user_with_internal(
            "Cannot find global git config",
            "",
            error,
        )),
    }
}

fn open_global_gitconfig() -> Result<git2::Config> {
    if let Some(global_config) = find_global_gitconfig()? {
        return git2::Config::open(&global_config).map_err(|error| {
            error::user_with_internal("Cannot load global git config", "", error)
        });
    }

    #[inline]
    fn config_dir() -> Option<PathBuf> {
        if cfg!(target_os = "macos") && env::var_os("XDG_CONFIG_DIR").is_none() {
            return None;
        }
        dirs::config_dir()
    }

    let path = if let Some(config_path) = env::var_os("GIT_CONFIG_GLOBAL") {
        PathBuf::from(config_path)
    } else if let Some(mut config_dir) = config_dir() {
        config_dir.push(if cfg!(target_os = "windows") {
            "Git"
        } else {
            "git"
        });
        config_dir.push("config");
        config_dir
    } else if let Some(mut home_dir) = env::home_dir() {
        home_dir.push(".gitconfig");
        home_dir
    } else {
        return Err(error::user(
            "Home directory not found",
            "Is your shell environment configured correcetly?",
        ));
    };

    fs::create_dir_all(path.parent().expect("config parent is not a directory"))?;

    if fs::metadata(&path).is_err_and(|error| error.kind() == io::ErrorKind::NotFound) {
        fs::write(&path, b"")?;
    }

    git2::Config::open(&path)
        .map_err(|error| error::user_with_internal("Cannot load global git config", "", error))
}

fn clear_gitconfig_section(config: &mut git2::Config, url: &str) -> Result<()> {
    let key_prefix = format!("credential.{url}");
    let keys = {
        let mut entries = config.entries(None).map_err(|error| {
            error::system_with_internal("Cannot iterate credential section", "", error)
        })?;
        let keys = iter::from_fn(move || {
            let entry = entries.next()?;
            Some(
                entry
                    .and_then(|entry| {
                        if !entry.has_value() {
                            return Err(git2::Error::from_str(
                                "cannot remove configuration without value",
                            ));
                        }
                        let key = entry.name().ok_or_else(|| {
                            git2::Error::from_str("configuration name is not valid utf8")
                        })?;
                        Ok(key.to_owned())
                    })
                    .map_err(|error| {
                        error::system_with_internal("Cannot access configuration name", "", error)
                    }),
            )
        });
        keys.filter(|result| match result {
            Err(_) => true,
            Ok(key) => key.starts_with(&key_prefix),
        })
        .try_fold(
            HashMap::<String, usize>::new(),
            |mut acc, key| -> Result<_> {
                let count = acc.entry(key?).or_default();
                *count += 1;
                Ok(acc)
            },
        )?
    };

    for (key, count) in keys {
        if count > 1 {
            config.remove_multivar(&key, ".*")
        } else {
            config.remove(&key)
        }
        .map_err(|error| {
            error::system_with_internal("Cannot remove configuration key", "", error)
        })?;
    }

    Ok(())
}

trait GitConfigExt {
    fn add_str(&mut self, name: &str, value: &str) -> Result<(), git2::Error>;
}

impl GitConfigExt for git2::Config {
    fn add_str(&mut self, name: &str, value: &str) -> Result<(), git2::Error> {
        self.set_multivar(name, "a^", value)
    }
}
