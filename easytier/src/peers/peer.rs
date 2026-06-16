use std::sync::Arc;

use crossbeam::atomic::AtomicCell;
use dashmap::{DashMap, DashSet};

use tokio::{select, sync::mpsc};

use tracing::Instrument;

use super::{
    peer_conn::{PeerConn, PeerConnId},
    PacketRecvChan,
};
use crate::{common::scoped_task::ScopedTask, proto::cli::PeerConnInfo};
use crate::{
    common::{
        error::Error,
        global_ctx::{ArcGlobalCtx, GlobalCtxEvent},
        PeerId,
    },
    tunnel::packet_def::ZCPacket,
};

type ArcPeerConn = Arc<PeerConn>;
type ConnMap = Arc<DashMap<PeerConnId, ArcPeerConn>>;

pub struct Peer {
    pub peer_node_id: PeerId,
    conns: ConnMap,
    global_ctx: ArcGlobalCtx,

    packet_recv_chan: PacketRecvChan,

    close_event_sender: mpsc::Sender<PeerConnId>,
    close_event_listener: ScopedTask<()>,

    shutdown_notifier: Arc<tokio::sync::Notify>,

    default_conn_id: Arc<AtomicCell<PeerConnId>>,
    default_conn_id_clear_task: ScopedTask<()>,

    // Serializes concurrent `add_peer_conn` calls for this Peer so the
    // displacement-of-prior-conns step can't race when two accepts for the
    // same peer arrive simultaneously.
    add_conn_lock: tokio::sync::Mutex<()>,
}

impl Peer {
    pub fn new(
        peer_node_id: PeerId,
        packet_recv_chan: PacketRecvChan,
        global_ctx: ArcGlobalCtx,
    ) -> Self {
        let conns: ConnMap = Arc::new(DashMap::new());
        let (close_event_sender, mut close_event_receiver) = mpsc::channel(10);
        let shutdown_notifier = Arc::new(tokio::sync::Notify::new());

        let conns_copy = conns.clone();
        let shutdown_notifier_copy = shutdown_notifier.clone();
        let global_ctx_copy = global_ctx.clone();
        let close_event_listener = tokio::spawn(
            async move {
                loop {
                    select! {
                        ret = close_event_receiver.recv() => {
                            if ret.is_none() {
                                break;
                            }
                            let ret = ret.unwrap();
                            tracing::warn!(
                                ?peer_node_id,
                                ?ret,
                                "notified that peer conn is closed",
                            );

                            if let Some((_, conn)) = conns_copy.remove(&ret) {
                                global_ctx_copy.issue_event(GlobalCtxEvent::PeerConnRemoved(
                                    conn.get_conn_info(),
                                ));
                            }
                        }

                        _ = shutdown_notifier_copy.notified() => {
                            close_event_receiver.close();
                            tracing::warn!(?peer_node_id, "peer close event listener notified");
                        }
                    }
                }
                tracing::info!("peer {} close event listener exit", peer_node_id);
            }
            .instrument(tracing::info_span!(
                "peer_close_event_listener",
                ?peer_node_id,
            )),
        )
        .into();

        let default_conn_id = Arc::new(AtomicCell::new(PeerConnId::default()));

        let conns_copy = conns.clone();
        let default_conn_id_copy = default_conn_id.clone();
        let default_conn_id_clear_task = ScopedTask::from(tokio::spawn(async move {
            loop {
                tokio::time::sleep(std::time::Duration::from_secs(5)).await;
                if conns_copy.len() > 1 {
                    default_conn_id_copy.store(PeerConnId::default());
                }
            }
        }));

        Peer {
            peer_node_id,
            conns: conns.clone(),
            packet_recv_chan,
            global_ctx,

            close_event_sender,
            close_event_listener,

            shutdown_notifier,
            default_conn_id,
            default_conn_id_clear_task,
            add_conn_lock: tokio::sync::Mutex::new(()),
        }
    }

    pub async fn add_peer_conn(&self, mut conn: PeerConn) {
        // Serialize concurrent additions for this Peer. Two near-simultaneous
        // accepts for the same dst_peer_id would otherwise both end up
        // retained in `self.conns` because the displacement loop below runs
        // unsynchronized.
        let _add_lock = self.add_conn_lock.lock().await;

        let close_notifier = conn.get_close_notifier();
        let conn_info = conn.get_conn_info();

        conn.start_recv_loop(self.packet_recv_chan.clone()).await;
        conn.start_pingpong();
        let new_conn_id = conn.get_conn_id();
        self.conns.insert(new_conn_id, Arc::new(conn));

        // Displace any prior PeerConn for this same logical peer. A Peer
        // represents one remote node, so multiple live tunnels are always a
        // duplicate-on-reconnect (e.g., peer NAT mapping rolled, peer process
        // restarted, periodic latency-first probe re-dialed). Without this,
        // every reconnect leaks a PeerConn whose pingpong task keeps the
        // underlying socket alive in the kernel, eventually exhausting FDs.
        //
        // We trigger close on the prior conns and let the existing
        // close_event_listener task (spawned in Peer::new) do the actual
        // removal — that path already emits PeerConnRemoved. Doing the remove
        // ourselves would skip the event and risk racing the listener.
        for kv in self.conns.iter() {
            let old_id = *kv.key();
            if old_id != new_conn_id {
                tracing::info!(
                    peer_id = ?self.peer_node_id,
                    displaced = ?old_id,
                    new = ?new_conn_id,
                    "displacing stale peer conn replaced by new conn",
                );
                kv.value().get_close_notifier().notify_close();
            }
        }

        // Point select_conn at the new conn immediately so it doesn't pick a
        // soon-to-close one. select_conn already falls through to a latency
        // scan if the default isn't in the map, so this is just a hint.
        self.default_conn_id.store(new_conn_id);

        let close_event_sender = self.close_event_sender.clone();
        tokio::spawn(async move {
            let conn_id = close_notifier.get_conn_id();
            if let Some(mut waiter) = close_notifier.get_waiter().await {
                let _ = waiter.recv().await;
            }
            if let Err(e) = close_event_sender.send(conn_id).await {
                tracing::warn!(?conn_id, "failed to send close event: {}", e);
            }
        });

        self.global_ctx
            .issue_event(GlobalCtxEvent::PeerConnAdded(conn_info));
    }

    async fn select_conn(&self) -> Option<ArcPeerConn> {
        let default_conn_id = self.default_conn_id.load();
        if let Some(conn) = self.conns.get(&default_conn_id) {
            return Some(conn.clone());
        }

        // find a conn with the smallest latency
        let mut min_latency = u64::MAX;
        for conn in self.conns.iter() {
            let latency = conn.value().get_stats().latency_us;
            if latency < min_latency {
                min_latency = latency;
                self.default_conn_id.store(conn.get_conn_id());
            }
        }

        self.conns
            .get(&self.default_conn_id.load())
            .map(|conn| conn.clone())
    }

    pub async fn send_msg(&self, msg: ZCPacket) -> Result<(), Error> {
        let Some(conn) = self.select_conn().await else {
            return Err(Error::PeerNoConnectionError(self.peer_node_id));
        };
        conn.send_msg(msg).await?;

        Ok(())
    }

    pub async fn close_peer_conn(&self, conn_id: &PeerConnId) -> Result<(), Error> {
        let has_key = self.conns.contains_key(conn_id);
        if !has_key {
            return Err(Error::NotFound);
        }
        self.close_event_sender.send(*conn_id).await.unwrap();
        Ok(())
    }

    pub async fn list_peer_conns(&self) -> Vec<PeerConnInfo> {
        let mut conns = vec![];
        for conn in self.conns.iter() {
            // do not lock here, otherwise it will cause dashmap deadlock
            conns.push(conn.clone());
        }

        let mut ret = Vec::new();
        for conn in conns {
            let info = conn.get_conn_info();
            if !info.is_closed {
                ret.push(info);
            } else {
                let conn_id = info.conn_id.parse().unwrap();
                let _ = self.close_peer_conn(&conn_id).await;
            }
        }
        ret
    }

    pub fn has_directly_connected_conn(&self) -> bool {
        self.conns
            .iter()
            .any(|entry| !(entry.value()).is_hole_punched())
    }

    pub fn get_directly_connections(&self) -> DashSet<uuid::Uuid> {
        self.conns
            .iter()
            .filter(|entry| !(entry.value()).is_hole_punched())
            .map(|entry| (entry.value()).get_conn_id())
            .collect()
    }

    pub fn get_default_conn_id(&self) -> PeerConnId {
        self.default_conn_id.load()
    }
}

// pritn on drop
impl Drop for Peer {
    fn drop(&mut self) {
        self.shutdown_notifier.notify_one();
        tracing::info!("peer {} drop", self.peer_node_id);
    }
}

#[cfg(test)]
mod tests {

    use std::sync::Arc;

    use tokio::time::timeout;

    use crate::{
        common::{
            global_ctx::{tests::get_mock_global_ctx, ArcGlobalCtx},
            new_peer_id, PeerId,
        },
        peers::{
            create_packet_recv_chan,
            peer_conn::{PeerConn, PeerConnId},
        },
        tunnel::ring::create_ring_tunnel_pair,
    };

    use super::Peer;

    #[tokio::test]
    async fn close_peer() {
        let (local_packet_send, _local_packet_recv) = create_packet_recv_chan();
        let (remote_packet_send, _remote_packet_recv) = create_packet_recv_chan();
        let global_ctx = get_mock_global_ctx();
        let local_peer = Peer::new(new_peer_id(), local_packet_send, global_ctx.clone());
        let remote_peer = Peer::new(new_peer_id(), remote_packet_send, global_ctx.clone());

        let (local_tunnel, remote_tunnel) = create_ring_tunnel_pair();
        let mut local_peer_conn =
            PeerConn::new(local_peer.peer_node_id, global_ctx.clone(), local_tunnel);
        let mut remote_peer_conn =
            PeerConn::new(remote_peer.peer_node_id, global_ctx.clone(), remote_tunnel);

        assert!(!local_peer_conn.handshake_done());
        assert!(!remote_peer_conn.handshake_done());

        let (a, b) = tokio::join!(
            local_peer_conn.do_handshake_as_client(),
            remote_peer_conn.do_handshake_as_server()
        );
        a.unwrap();
        b.unwrap();

        let local_conn_id = local_peer_conn.get_conn_id();

        local_peer.add_peer_conn(local_peer_conn).await;
        remote_peer.add_peer_conn(remote_peer_conn).await;

        assert_eq!(local_peer.list_peer_conns().await.len(), 1);
        assert_eq!(remote_peer.list_peer_conns().await.len(), 1);

        let close_handler =
            tokio::spawn(async move { local_peer.close_peer_conn(&local_conn_id).await });

        // wait for remote peer conn close
        timeout(std::time::Duration::from_secs(5), async {
            while !remote_peer.list_peer_conns().await.is_empty() {
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            }
        })
        .await
        .unwrap();

        println!("wait for close handler");
        close_handler.await.unwrap().unwrap();
    }

    // Helper for the displacement tests: produce a client+server `PeerConn`
    // pair that has successfully handshaken. Caller must keep BOTH conns alive
    // for the duration of the test — dropping the server side tears down the
    // ring tunnel and causes the client side's recv loop to fail, which would
    // fire the close path independently of the displacement logic we're
    // testing.
    async fn make_handshaked_conn_pair(
        local_peer_id: PeerId,
        remote_peer_id: PeerId,
        global_ctx: ArcGlobalCtx,
    ) -> (PeerConn, PeerConn) {
        let (client_tunnel, server_tunnel) = create_ring_tunnel_pair();
        let mut client_conn =
            PeerConn::new(local_peer_id, global_ctx.clone(), client_tunnel);
        let mut server_conn = PeerConn::new(remote_peer_id, global_ctx, server_tunnel);
        let (c, s) = tokio::join!(
            client_conn.do_handshake_as_client(),
            server_conn.do_handshake_as_server()
        );
        c.unwrap();
        s.unwrap();
        (client_conn, server_conn)
    }

    #[tokio::test]
    async fn displaces_prior_conn_for_same_peer() {
        // Verifies the fix for the central-node FD leak: when a second
        // PeerConn for the same logical peer is added, the first one is
        // signaled to close and eventually removed by the close_event_listener.
        let (packet_send, _packet_recv) = create_packet_recv_chan();
        let global_ctx = get_mock_global_ctx();
        let local_peer_id = new_peer_id();
        let remote_peer_id = new_peer_id();
        let peer = Peer::new(remote_peer_id, packet_send, global_ctx.clone());

        let (conn1, _server1) =
            make_handshaked_conn_pair(local_peer_id, remote_peer_id, global_ctx.clone()).await;
        let conn1_id = conn1.get_conn_id();

        let (conn2, _server2) =
            make_handshaked_conn_pair(local_peer_id, remote_peer_id, global_ctx.clone()).await;
        let conn2_id = conn2.get_conn_id();
        assert_ne!(conn1_id, conn2_id);

        peer.add_peer_conn(conn1).await;
        assert_eq!(peer.list_peer_conns().await.len(), 1);

        peer.add_peer_conn(conn2).await;

        // The close_event_listener runs asynchronously; wait for the map to
        // converge to a single entry, the second one.
        timeout(std::time::Duration::from_secs(5), async {
            loop {
                let conns = peer.list_peer_conns().await;
                if conns.len() == 1 {
                    let only_id: PeerConnId = conns[0].conn_id.parse().unwrap();
                    if only_id == conn2_id {
                        return;
                    }
                }
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("conns did not converge to a single entry (the new one)");

        // default_conn_id should also point at the survivor.
        assert_eq!(peer.get_default_conn_id(), conn2_id);
    }

    #[tokio::test]
    async fn concurrent_adds_for_same_peer_keep_one() {
        // The add_conn_lock must serialize two simultaneous add_peer_conn
        // calls so that no matter which order they complete in, exactly one
        // PeerConn ends up retained.
        let (packet_send, _packet_recv) = create_packet_recv_chan();
        let global_ctx = get_mock_global_ctx();
        let local_peer_id = new_peer_id();
        let remote_peer_id = new_peer_id();
        let peer = Arc::new(Peer::new(remote_peer_id, packet_send, global_ctx.clone()));

        let (conn1, _server1) =
            make_handshaked_conn_pair(local_peer_id, remote_peer_id, global_ctx.clone()).await;
        let (conn2, _server2) =
            make_handshaked_conn_pair(local_peer_id, remote_peer_id, global_ctx.clone()).await;

        let peer_a = peer.clone();
        let peer_b = peer.clone();
        let (a, b) = tokio::join!(
            tokio::spawn(async move { peer_a.add_peer_conn(conn1).await }),
            tokio::spawn(async move { peer_b.add_peer_conn(conn2).await }),
        );
        a.unwrap();
        b.unwrap();

        timeout(std::time::Duration::from_secs(5), async {
            while peer.list_peer_conns().await.len() != 1 {
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("conns did not converge to exactly one after concurrent adds");
    }
}
