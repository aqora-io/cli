use crate::error::{self, Error};
use webauthn_authenticator_rs::error::{CtapError, WebauthnCError};

const RETRY: &str = "Run the command again";
const OTHER_KEY: &str = "Try again with a different security key";
const RECONNECT: &str = "Disconnect and reconnect your security key, then run the command again";
const SET_PIN: &str =
    "Set a PIN or fingerprint with your security key's management app, then run the command again";
const RESET: &str =
    "Use a different security key, or reset this one (a reset erases every passkey stored on it)";
#[cfg(not(windows))]
const BLUETOOTH: &str = "Check that Bluetooth is turned on and that your terminal may use it";

pub fn crashed(e: tokio::task::JoinError) -> Error {
    error::system_with_internal("Passkey creation stopped unexpectedly", RETRY, e)
}

#[cfg(windows)]
pub fn from_windows(err: WebauthnCError) -> Error {
    match err {
        WebauthnCError::Internal => error::user(
            "Windows did not create the passkey",
            "Run the command again and complete the Windows Security window; if it keeps failing, this device may already have a passkey for your account",
        ),
        err => from_webauthn(err),
    }
}

#[cfg(not(windows))]
pub fn no_device() -> Error {
    let advice = if cfg!(target_os = "linux") {
        "Connect a FIDO2 security key and run the command again; if it was already connected, check that your user can access it (udev rules for /dev/hidraw*)"
    } else {
        "Connect a FIDO2 security key and run the command again"
    };
    error::user("No usable security key was found in time", advice)
}

#[cfg(not(windows))]
pub fn no_selection() -> Error {
    error::user(
        "No security key was selected",
        "Run the command again and touch the key you want to use, or leave only one connected",
    )
}

#[cfg(not(windows))]
pub fn no_transport(reasons: &[String]) -> Error {
    error::system(
        &format!(
            "Could not look for security keys: {}",
            if reasons.is_empty() {
                "the connection to the system was lost".to_owned()
            } else {
                reasons.join("; ")
            }
        ),
        "Check that your user may access USB devices, then run the command again",
    )
}

#[cfg(all(feature = "passkey-hybrid", not(windows)))]
pub fn no_phone() -> Error {
    error::user(
        "No phone answered in time",
        "Turn on Bluetooth on both devices, keep them close, then run the command again and scan the new code",
    )
}

pub fn from_webauthn(error: WebauthnCError) -> Error {
    match error {
        WebauthnCError::Ctap(code) => from_ctap(code),
        WebauthnCError::Cancelled => error::user("Passkey creation was cancelled", RETRY),
        WebauthnCError::PinTooShort => error::user("This PIN is too short", RETRY),
        WebauthnCError::PinTooLong => error::user("This PIN is too long", RETRY),
        WebauthnCError::PinContainsNull => {
            error::user("This PIN contains an invalid character", RETRY)
        }
        WebauthnCError::UserVerificationRequired => error::user(
            "Your security key has no PIN or fingerprint set up",
            SET_PIN,
        ),
        WebauthnCError::Security => error::user(
            "Passkeys cannot be created for this aqora URL",
            "Use an https:// address with a domain name, or http://localhost",
        ),
        WebauthnCError::NotSupported | WebauthnCError::InvalidAlgorithm => {
            error::user("This device does not support aqora passkeys", OTHER_KEY)
        }
        #[cfg(not(windows))]
        WebauthnCError::NoBluetoothAdapter => {
            error::user("No Bluetooth adapter was found", BLUETOOTH)
        }
        #[cfg(not(windows))]
        WebauthnCError::BluetoothError(e) => {
            error::user(&format!("Bluetooth failed: {e}"), BLUETOOTH)
        }
        WebauthnCError::PermissionDenied => error::user(
            "Your system refused access to the device",
            "Allow your terminal to use Bluetooth and USB devices, then run the command again",
        ),
        WebauthnCError::WebsocketError(e) => error::system(
            &format!("The connection to your phone failed: {e}"),
            "Check the internet connection of both devices, then run the command again",
        ),
        WebauthnCError::Closed | WebauthnCError::ApduTransmission | WebauthnCError::IoError(_) => {
            error::user("The connection to your device was lost", RECONNECT)
        }
        #[cfg(not(windows))]
        WebauthnCError::HidError(e) => error::user(
            &format!("Could not communicate with your security key: {e}"),
            RECONNECT,
        ),
        #[cfg(all(feature = "passkey-nfc", not(windows)))]
        WebauthnCError::PcscError(e) => error::user(
            &format!("The NFC reader failed: {e}"),
            "Hold the key still on the reader until the command finishes",
        ),
        e => error::system(
            &format!("Your device could not create the passkey: {e}"),
            RECONNECT,
        ),
    }
}

fn from_ctap(code: CtapError) -> Error {
    match code {
        CtapError::Ctap2CredentialExcluded => error::user(
            "This device already has a passkey for your aqora account",
            "Use the existing passkey, or try again with a different device",
        ),
        CtapError::Ctap2PinInvalid => error::user(
            "Wrong PIN",
            "Run the command again with the right PIN; too many wrong attempts block the key",
        ),
        CtapError::Ctap2PinAuthBlocked => error::user(
            "Too many wrong PINs in a row, your security key is locked for now",
            RECONNECT,
        ),
        CtapError::Ctap2PinBlocked => error::user(
            "Your security key is blocked after too many wrong PINs",
            RESET,
        ),
        CtapError::Ctap2PinNotSet | CtapError::Ctap2PUATRequired => {
            error::user("Your security key needs a PIN to store passkeys", SET_PIN)
        }
        CtapError::Ctap2PinPolicyViolation => error::user(
            "Your security key requires its PIN to be changed",
            "Change the PIN with your security key's management app, then run the command again",
        ),
        CtapError::Ctap2UserVerificationInvalid => {
            error::user("Your fingerprint was not recognized", RETRY)
        }
        CtapError::Ctap2UserVerificationBlocked => error::user(
            "Fingerprint verification is blocked after too many failed attempts",
            "Unlock it by using the PIN in your security key's management app",
        ),
        CtapError::Ctap2KeyStoreFull => error::user(
            "Your security key has no room left for another passkey",
            "Delete a passkey you no longer use, or try a different security key",
        ),
        CtapError::Ctap2OperationDenied | CtapError::Ctap2NotAllowed => {
            error::user("The request was declined on your device", RETRY)
        }
        CtapError::Ctap2KeepAliveCancel => error::user("Passkey creation was cancelled", RETRY),
        CtapError::Ctap1Timeout
        | CtapError::Ctap2UserActionTimeout
        | CtapError::Ctap2ActionTimeout
        | CtapError::Ctap2UserPresenceRequired => error::user(
            "Your device was not touched in time",
            "Run the command again and touch the key when asked",
        ),
        CtapError::Ctap1ChannelBusy => error::user(
            "Your security key is used by another application",
            "Close the other application or browser tab, then run the command again",
        ),
        CtapError::Ctap2UnsupportedAlgorithm
        | CtapError::Ctap2UnsupportedOption
        | CtapError::Ctap2InvalidOption => {
            error::user("This security key cannot store passkeys", OTHER_KEY)
        }
        code => error::system(
            &format!("Your device rejected the request ({code:?})"),
            RECONNECT,
        ),
    }
}
