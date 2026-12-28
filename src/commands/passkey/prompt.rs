use std::sync::atomic::{AtomicBool, Ordering};

use webauthn_authenticator_rs::{
    types::{CableRequestType, CableState, EnrollSampleStatus},
    ui::UiCallback,
};

#[derive(Debug)]
pub struct Prompt {
    touch_requested: AtomicBool,
}

impl Prompt {
    pub const fn new() -> Self {
        Self {
            touch_requested: AtomicBool::new(false),
        }
    }

    pub fn request_selection(&self) {
        self.touch_requested.store(true, Ordering::Relaxed);
        eprintln!("Several security keys are connected, touch the one you want to use");
    }

    pub fn reset(&self) {
        self.touch_requested.store(false, Ordering::Relaxed);
    }
}

impl UiCallback for Prompt {
    fn request_pin(&self) -> Option<String> {
        self.reset();
        passterm::prompt_password_tty(Some("Enter the PIN of your security key: "))
            .inspect_err(|e| tracing::debug!("could not read the PIN: {e:?}"))
            .ok()
            .filter(|pin| !pin.is_empty())
    }

    fn request_touch(&self) {
        if !self.touch_requested.swap(true, Ordering::Relaxed) {
            eprintln!("Touch your security key to confirm");
        }
    }

    fn processing(&self) {}

    fn fingerprint_enrollment_feedback(&self, _: u32, _: Option<EnrollSampleStatus>) {}

    fn cable_qr_code(&self, _: CableRequestType, url: String) {
        use qrcode::render::unicode::Dense1x2;

        eprintln!("Turn on Bluetooth on both devices, then scan this code with your phone:\n");
        match qrcode::QrCode::new(&url) {
            Ok(code) => eprintln!(
                "{}\n",
                code.render::<Dense1x2>()
                    .dark_color(Dense1x2::Light)
                    .light_color(Dense1x2::Dark)
                    .build()
            ),
            Err(_) => eprintln!("{url}\n"),
        }
    }

    fn dismiss_qr_code(&self) {
        eprintln!("Phone found, connecting...");
    }

    fn cable_status_update(&self, state: CableState) {
        if state == CableState::WaitingForAuthenticatorResponse {
            eprintln!("Follow the instructions on your phone");
        }
    }
}
