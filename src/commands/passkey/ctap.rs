use super::{error, prompt::Prompt};
use crate::error::Result;
use futures::{
    stream::{self, BoxStream, FuturesUnordered},
    StreamExt,
};
use serde_cbor_2::Value;
use std::{
    collections::{BTreeMap, HashSet},
    fs::File,
    time::Duration,
};
use url::Url;
use webauthn_authenticator_rs::{
    ctap2::CtapAuthenticator,
    prelude::{CreationChallengeResponse, RegisterPublicKeyCredential, WebauthnCError},
    transport::{AnyToken, Token, TokenEvent, Transport},
    ui::UiCallback,
    usb::USBTransport,
    AuthenticatorBackend, WebauthnAuthenticator,
};
use webauthn_rs_proto::AuthenticatorTransport;

// A fix on top of webauthn-rs to send a resident-key
const MAKE_CREDENTIAL: u8 = 0x01;
const MAKE_CREDENTIAL_OPTIONS: i128 = 0x07;

const DEFAULT_WAIT_MS: u32 = 120_000;
const MIN_WAIT_MS: u32 = 30_000;
const MAX_WAIT_MS: u32 = 300_000;

static PROMPT: Prompt = Prompt::new();

type SecurityKey = CtapAuthenticator<'static, ResidentKeyToken<AnyToken>, Prompt>;

enum Event {
    Added(AnyToken),
    Enumerated(usize),
}

struct TerminalGuard(Option<(File, rustix::termios::Termios)>);

impl TerminalGuard {
    fn new() -> Self {
        Self(File::open("/dev/tty").ok().and_then(|tty| {
            let state = rustix::termios::tcgetattr(&tty).ok()?;
            Some((tty, state))
        }))
    }
}

impl Drop for TerminalGuard {
    fn drop(&mut self) {
        if let Some((tty, state)) = &self.0 {
            let _ = rustix::termios::tcsetattr(tty, rustix::termios::OptionalActions::Now, state);
        }
    }
}

#[derive(Debug)]
struct ResidentKeyToken<T>(T);

/// Required resident key to allow auto-discovery while login.
fn require_resident_key(command: &[u8]) -> Result<Vec<u8>, WebauthnCError> {
    let Some((&MAKE_CREDENTIAL, payload)) = command.split_first() else {
        return Ok(command.to_vec());
    };

    let mut request: BTreeMap<Value, Value> =
        serde_cbor_2::from_slice(payload).map_err(|_| WebauthnCError::Cbor)?;

    let Value::Map(options) = request
        .entry(Value::Integer(MAKE_CREDENTIAL_OPTIONS))
        .or_insert_with(|| Value::Map(BTreeMap::new()))
    else {
        return Err(WebauthnCError::Cbor);
    };
    // send the resident-key
    options.insert(Value::Text("rk".to_owned()), Value::Bool(true));

    let mut command = vec![MAKE_CREDENTIAL];
    command.extend(serde_cbor_2::to_vec(&request).map_err(|_| WebauthnCError::Cbor)?);
    Ok(command)
}

#[async_trait::async_trait]
impl<T: Token> Token for ResidentKeyToken<T> {
    type Id = T::Id;

    fn has_button(&self) -> bool {
        self.0.has_button()
    }

    fn get_transport(&self) -> AuthenticatorTransport {
        self.0.get_transport()
    }

    async fn transmit_raw<U>(&mut self, cbor: &[u8], ui: &U) -> Result<Vec<u8>, WebauthnCError>
    where
        U: UiCallback,
    {
        self.0.transmit_raw(&require_resident_key(cbor)?, ui).await
    }

    async fn cancel(&mut self) -> Result<(), WebauthnCError> {
        self.0.cancel().await
    }

    async fn init(&mut self) -> Result<(), WebauthnCError> {
        self.0.init().await
    }

    async fn close(&mut self) -> Result<(), WebauthnCError> {
        self.0.close().await
    }
}

#[derive(Default)]
struct Watcher<'a> {
    streams: Vec<BoxStream<'a, Event>>,
    failures: Vec<String>,
}

impl<'a> Watcher<'a> {
    async fn add<T>(&mut self, name: &str, transport: &'a Result<T, WebauthnCError>)
    where
        T: Transport<'a> + Sync,
        TokenEvent<AnyToken>: From<TokenEvent<T::Token>>,
    {
        let events = match transport {
            Ok(transport) => transport.watch().await.map_err(|e| e.to_string()),
            Err(e) => Err(e.to_string()),
        };
        match events {
            Ok(events) => {
                let index = self.streams.len();
                self.streams.push(
                    events
                        .filter_map(move |event| async move {
                            match event.into() {
                                TokenEvent::Added(token) => Some(Event::Added(token)),
                                TokenEvent::EnumerationComplete => Some(Event::Enumerated(index)),
                                TokenEvent::Removed(_) => None,
                            }
                        })
                        .chain(stream::iter([Event::Enumerated(index)]))
                        .boxed(),
                );
            }
            Err(e) => {
                tracing::warn!("{name} security keys are unavailable: {e}");
                self.failures.push(format!("{name}: {e}"));
            }
        }
    }
}

async fn open(token: AnyToken) -> Option<SecurityKey> {
    let transport = token.get_transport();
    let key = CtapAuthenticator::new(ResidentKeyToken(token), &PROMPT).await;
    if key.is_none() && matches!(transport, AuthenticatorTransport::Usb) {
        tracing::warn!("Ignoring a USB security key that could not be opened or lacks FIDO2");
    }
    key
}

async fn select(keys: Vec<SecurityKey>) -> Result<SecurityKey> {
    PROMPT.request_selection();
    let mut selections = keys
        .into_iter()
        .map(|mut key| async move { key.selection().await.is_ok().then_some(key) })
        .collect::<FuturesUnordered<_>>();
    while let Some(selection) = selections.next().await {
        if let Some(key) = selection {
            return Ok(key);
        }
    }
    Err(error::no_selection())
}

async fn find_key() -> Result<SecurityKey> {
    let usb = USBTransport::new().await;
    #[cfg(feature = "passkey-nfc")]
    let nfc = webauthn_authenticator_rs::nfc::NFCTransport::new(pcsc::Scope::User);
    #[cfg(feature = "passkey-bluetooth")]
    let bluetooth = webauthn_authenticator_rs::bluetooth::BluetoothTransport::new().await;

    let mut watcher = Watcher::default();
    watcher.add("USB", &usb).await;
    #[cfg(feature = "passkey-nfc")]
    watcher.add("NFC", &nfc).await;
    #[cfg(feature = "passkey-bluetooth")]
    watcher.add("Bluetooth", &bluetooth).await;

    let Watcher { streams, failures } = watcher;
    let sources = streams.len();
    let mut events = stream::select_all(streams);
    let mut enumerated = HashSet::new();
    let mut keys = Vec::new();

    while let Some(event) = events.next().await {
        match event {
            Event::Added(token) => {
                let immediate = enumerated.len() == sources || !token.has_button();
                match open(token).await {
                    Some(key) if immediate => return Ok(key),
                    Some(key) => keys.push(key),
                    None => {}
                }
            }
            Event::Enumerated(source) => {
                if enumerated.insert(source) && enumerated.len() == sources {
                    match keys.len() {
                        0 => eprintln!("Connect your security key"),
                        1 => return Ok(keys.remove(0)),
                        _ => return select(keys).await,
                    }
                }
            }
        }
    }

    Err(error::no_transport(&failures))
}

fn wait_time(options: &CreationChallengeResponse) -> Duration {
    let timeout = options.public_key.timeout.unwrap_or(DEFAULT_WAIT_MS);
    Duration::from_millis(timeout.clamp(MIN_WAIT_MS, MAX_WAIT_MS).into())
}

async fn run<A>(
    mut authenticator: A,
    origin: Url,
    options: CreationChallengeResponse,
) -> Result<RegisterPublicKeyCredential>
where
    A: AuthenticatorBackend + Send + 'static,
{
    let _terminal = TerminalGuard::new();
    PROMPT.reset();
    tokio::task::spawn_blocking(move || authenticator.do_registration(origin, options))
        .await
        .map_err(error::crashed)?
        .map_err(error::from_webauthn)
}

pub async fn register(
    origin: Url,
    options: CreationChallengeResponse,
) -> Result<RegisterPublicKeyCredential> {
    let key = tokio::time::timeout(wait_time(&options), find_key())
        .await
        .map_err(|_| error::no_device())??;
    run(key, origin, options).await
}

#[cfg(feature = "passkey-hybrid")]
pub async fn register_with_phone(
    origin: Url,
    options: CreationChallengeResponse,
) -> Result<RegisterPublicKeyCredential> {
    use webauthn_authenticator_rs::{cable::connect_cable_authenticator, types::CableRequestType};

    let phone = tokio::time::timeout(
        wait_time(&options),
        connect_cable_authenticator(CableRequestType::DiscoverableMakeCredential, &PROMPT),
    )
    .await
    .map_err(|_| error::no_phone())?
    .map_err(error::from_webauthn)?;
    run(phone, origin, options).await
}
