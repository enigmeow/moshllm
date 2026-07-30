//! Wire types shared by the local gateway and the cloud relay.
//!
//! This crate contains no I/O and no policy. It is the only code both halves
//! of moshllm depend on.

pub mod credential;
pub mod frame;
pub mod hash;
pub mod ids;

pub use credential::Credential;
pub use frame::{
    AuthChallenge, AuthResponse, CancelRequest, Frame, Headers, Hello, HelloAck, PingPong,
    RequestAck, RequestComplete, RequestError, ResumeRequest, ServerEvent, StartRequest,
    TerminalStatus,
};
pub use hash::body_hash;
pub use ids::{FrameId, RequestId};
