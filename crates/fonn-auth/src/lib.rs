//! Authentication for Fonn: password, captcha, MFA and QR remote-auth.
//!
//! The implementation currently lives in `fonn-http` because the REST layer
//! and the auth flow share the same client, captcha headers and error types.
//! This crate is the public auth surface and will own the implementation once
//! the REST layer is split further.

pub use fonn_http::{
    clear_fingerprint, credentials_configured, ensure_fingerprint, load_credentials_from,
    login_with_password, poll_qr_login, start_qr_login, CaptchaChallenge, CaptchaSolution,
    CredentialsStatus, DiscordCredentials, LoginError, QrLoginSession, QrPollResult,
    QrSessionStore, SessionInfo,
};
