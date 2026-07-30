use crate::relay::ws::RelayState;
use axum::extract::ws::{Message, WebSocket};

pub async fn run_frame_loop(
    _sink: futures_util::stream::SplitSink<WebSocket, Message>,
    _stream: futures_util::stream::SplitStream<WebSocket>,
    _state: RelayState,
    _client_id: String,
) -> anyhow::Result<()> {
    anyhow::bail!("frame loop not implemented until Task 12")
}
