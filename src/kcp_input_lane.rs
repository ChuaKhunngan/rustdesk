use std::{future::Future, pin::Pin, time::Duration};

use hbb_common::{
    anyhow::Context,
    bail,
    sodiumoxide::crypto::secretbox::Key,
    tcp::KxTranscript,
    tokio::{self, time::timeout},
    ResultType, Stream,
};

use crate::kcp_stream::KcpSibling;

const ATTACH_TIMEOUT: Duration = Duration::from_secs(3);
const MAX_INPUT_RECORD: usize = 64 * 1024;
const HELLO: &[u8] = b"rd-input-lane-v1";
const READY: &[u8] = b"rd-input-ready-v1";

pub(crate) type PendingLane = Pin<Box<dyn Future<Output = ResultType<Stream>> + Send>>;

pub(crate) fn open(sibling: KcpSibling, key: Key, dial: bool) -> PendingLane {
    Box::pin(async move {
        timeout(ATTACH_TIMEOUT, async move {
            let mut stream = sibling.open(ATTACH_TIMEOUT, dial).await?;
            stream.set_max_packet_length(MAX_INPUT_RECORD);
            stream.set_send_timeout(ATTACH_TIMEOUT.as_millis() as u64);
            stream.set_negotiated_key(
                key,
                dial,
                &KxTranscript {
                    initiator_pk: b"rustdesk direct input client v1!",
                    responder_pk: b"rustdesk direct input server v1!",
                    advertised: 1,
                    picked: 1,
                },
            )?;
            // As on the primary connection, the acceptor talks first so a dialer cannot send
            // application data before the remote endpoint has installed the accepted stream.
            if dial {
                verify(&mut stream, READY).await.context("Input acceptor did not confirm binding")?;
                stream.send_raw(HELLO.to_vec()).await?;
            } else {
                stream.send_raw(READY.to_vec()).await?;
                verify(&mut stream, HELLO).await.context("Input dialer did not confirm binding")?;
            }
            Ok(stream)
        })
        .await?
    })
}

async fn verify(stream: &mut Stream, expected: &[u8]) -> ResultType<()> {
    if let Some(record) = stream.next().await {
        if record?.as_ref() == expected {
            return Ok(());
        }
    }
    bail!("Input stream attachment did not authenticate")
}

pub(crate) fn is_input(msg: &base::message_proto::Message) -> bool {
    use base::message_proto::message::Union;
    matches!(
        msg.union.as_ref(),
        Some(Union::KeyEvent(_) | Union::MouseEvent(_) | Union::PointerDeviceEvent(_))
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use hbb_common::sodiumoxide::crypto::secretbox;

    #[tokio::test]
    async fn sibling_uses_the_same_udp_path_and_requires_the_session_key() -> ResultType<()> {
        let ((dialer, mut primary), (listener, mut peer)) =
            crate::kcp_stream::tests::establish().await;
        let key = secretbox::gen_key();
        let (input, accepted) = tokio::join!(
            open(dialer.sibling(), key.clone(), true),
            open(listener.sibling(), key, false)
        );
        let mut input = input.context("Dialer's authenticated input stream")?;
        let mut accepted = accepted.context("Listener's authenticated input stream")?;
        input.send_raw(b"input test".to_vec()).await.context("Write to sibling")?;
        verify(&mut accepted, b"input test").await.context("Read from sibling")?;
        primary.send_raw(b"video test".to_vec()).await.context("Write to the original stream")?;
        verify(&mut peer, b"video test").await.context("Read from the original stream")?;

        let (_, rejected) = tokio::join!(
            open(dialer.sibling(), secretbox::gen_key(), true),
            open(listener.sibling(), secretbox::gen_key(), false)
        );
        assert!(rejected.is_err());
        Ok(())
    }
}
