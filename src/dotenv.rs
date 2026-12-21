//! `AQORA_URL` and `AQORA_API_KEY` from the nearest `.env` file, for when
//! they aren't in the environment: a competition's kit holds them in its
//! `.env`, which nothing loads when its evaluator runs as `python evaluator.py`
//! or the CLI runs from its directory. Only these two keys are read.

use std::path::{Path, PathBuf};

use url::Url;

pub const URL_VAR: &str = "AQORA_URL";
pub const API_KEY_VAR: &str = "AQORA_API_KEY";

/// The aqora settings of a `.env` file.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct DotEnv {
    pub url: Option<String>,
    pub api_key: Option<String>,
}

impl DotEnv {
    /// The settings of the `.env` file of the current directory, or of its
    /// nearest parent that has one.
    pub fn current() -> Self {
        std::env::current_dir()
            .ok()
            .and_then(|dir| find(&dir))
            .and_then(|path| std::fs::read_to_string(path).ok())
            .map(|content| Self::parse(&content))
            .unwrap_or_default()
    }

    /// The settings of a `.env` file's `content`: `KEY=value` lines, maybe
    /// `export`ed, with the value maybe quoted; `#` starts a comment.
    pub fn parse(content: &str) -> Self {
        let mut dotenv = Self::default();
        for line in content.lines() {
            let line = line.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let line = line.strip_prefix("export ").unwrap_or(line);
            let Some((key, value)) = line.split_once('=') else {
                continue;
            };
            let value = unquote(value.trim());
            let value = (!value.is_empty()).then(|| value.to_string());
            match key.trim() {
                URL_VAR => dotenv.url = value,
                API_KEY_VAR => dotenv.api_key = value,
                _ => {}
            }
        }
        dotenv
    }

    /// The API key, to authenticate with aqora at `url`: none if the file
    /// names another aqora, which the key isn't for.
    pub fn api_key_for(&self, url: &Url) -> Option<&str> {
        let api_key = self.api_key.as_deref()?;
        match &self.url {
            Some(own) => Url::parse(own)
                .is_ok_and(|own| own.origin() == url.origin())
                .then_some(api_key),
            None => Some(api_key),
        }
    }
}

/// The `.env` file of `dir`, or of its nearest parent that has one.
pub fn find(dir: &Path) -> Option<PathBuf> {
    dir.ancestors()
        .map(|dir| dir.join(".env"))
        .find(|path| path.is_file())
}

fn unquote(value: &str) -> &str {
    for quote in ['"', '\''] {
        if let Some(inner) = value
            .strip_prefix(quote)
            .and_then(|rest| rest.split_once(quote))
            .map(|(inner, _)| inner)
        {
            return inner;
        }
    }
    // An unquoted value ends at a comment.
    value
        .split_once(" #")
        .map_or(value, |(value, _)| value)
        .trim_end()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_the_aqora_keys_only() {
        let dotenv = DotEnv::parse(
            "# Your key: never share it.\n\
             AQORA_URL=https://aqora.io/\n\
             export AQORA_API_KEY = \"aq.abc\" # trailing\n\
             OTHER=1\n\
             broken line\n",
        );
        assert_eq!(
            dotenv,
            DotEnv {
                url: Some("https://aqora.io/".into()),
                api_key: Some("aq.abc".into()),
            }
        );
        assert_eq!(
            DotEnv::parse("AQORA_API_KEY='aq.x'\nAQORA_URL=\n").api_key,
            Some("aq.x".into())
        );
        assert_eq!(DotEnv::parse("AQORA_URL=\n").url, None);
        assert_eq!(
            DotEnv::parse("AQORA_API_KEY=aq.x # comment").api_key,
            Some("aq.x".into())
        );
    }

    #[test]
    fn the_key_is_only_for_its_aqora() {
        let aqora = Url::parse("https://aqora.io").unwrap();
        let other = Url::parse("http://localhost:8080").unwrap();
        let dotenv = DotEnv::parse("AQORA_URL=https://aqora.io/\nAQORA_API_KEY=aq.k\n");
        assert_eq!(dotenv.api_key_for(&aqora), Some("aq.k"));
        assert_eq!(dotenv.api_key_for(&other), None);
        let unbound = DotEnv::parse("AQORA_API_KEY=aq.k\n");
        assert_eq!(unbound.api_key_for(&other), Some("aq.k"));
    }

    #[test]
    fn finds_the_nearest_file() {
        let root = tempfile::tempdir().unwrap();
        let nested = root.path().join("a/b");
        std::fs::create_dir_all(&nested).unwrap();
        assert_eq!(find(&nested), None);
        std::fs::write(root.path().join(".env"), "").unwrap();
        assert_eq!(find(&nested), Some(root.path().join(".env")));
        std::fs::write(root.path().join("a/.env"), "").unwrap();
        assert_eq!(find(&nested), Some(root.path().join("a/.env")));
    }
}
