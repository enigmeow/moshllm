// Implemented in Task 14.
use crate::config::Config;
use crate::gateway::journal::Journal;
use crate::gateway::link::LinkHandle;
use crate::gateway::router::Router;
use moshllm_proto::Frame;
use std::sync::Arc;

pub fn spawn(
    _cfg: Config,
    _journal: Arc<Journal>,
    _streams: Router,
    _link: LinkHandle,
    _inbound: tokio::sync::mpsc::Receiver<Frame>,
    _connected: tokio::sync::watch::Receiver<bool>,
) {
}
