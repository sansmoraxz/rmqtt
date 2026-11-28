//! Counter plugin for RMQTT.
//!
//! Tracks and exposes runtime metrics via hook event counting.
//! Monitors message flow, client operations, and system events
//! for observability and debugging.
//!
//! # Features
//!
//! - Counts publish, subscribe, unsubscribe, connect, and disconnect events.
//! - Exposes counters via the management API.
//! - Supports per-event-type and aggregate statistics.
//!
#![deny(unsafe_code)]

use async_trait::async_trait;

use rmqtt::{
    codec::v3::ConnectAckReason as ConnectAckReasonV3,
    codec::v5::ConnectAckReason as ConnectAckReasonV5,
    context::ServerContext,
    hook::Priority,
    hook::{Handler, HookResult, Parameter, Register, ReturnType, Type},
    macros::Plugin,
    plugin::{PackageInfo, Plugin},
    register,
    types::{ConnectAckReason, FromType, Reason},
    Result,
};

register!(CounterPlugin::new);

#[derive(Plugin)]
struct CounterPlugin {
    scx: ServerContext,
    register: Box<dyn Register>,
}

impl CounterPlugin {
    #[inline]
    async fn new<S: Into<String>>(scx: ServerContext, _name: S) -> Result<Self> {
        let register = scx.extends.hook_mgr().register();
        Ok(Self { scx, register })
    }
}

#[async_trait]
impl Plugin for CounterPlugin {
    #[inline]
    async fn init(&mut self) -> Result<()> {
        log::info!("{} init", self.name());
        self.register
            .add_priority(Type::ClientConnect, Priority::MAX, Box::new(CounterHandler::new(&self.scx)))
            .await;
        self.register
            .add_priority(Type::ClientAuthenticate, Priority::MAX, Box::new(CounterHandler::new(&self.scx)))
            .await;
        self.register
            .add_priority(Type::ClientConnack, Priority::MAX, Box::new(CounterHandler::new(&self.scx)))
            .await;
        self.register
            .add_priority(Type::ClientConnected, Priority::MAX, Box::new(CounterHandler::new(&self.scx)))
            .await;
        self.register
            .add_priority(Type::ClientDisconnected, Priority::MAX, Box::new(CounterHandler::new(&self.scx)))
            .await;
        self.register
            .add_priority(Type::ClientSubscribe, Priority::MAX, Box::new(CounterHandler::new(&self.scx)))
            .await;
        self.register
            .add_priority(Type::ClientUnsubscribe, Priority::MAX, Box::new(CounterHandler::new(&self.scx)))
            .await;

        self.register
            .add_priority(
                Type::ClientSubscribeCheckAcl,
                Priority::MAX,
                Box::new(CounterHandler::new(&self.scx)),
            )
            .await;
        self.register
            .add_priority(
                Type::MessagePublishCheckAcl,
                Priority::MAX,
                Box::new(CounterHandler::new(&self.scx)),
            )
            .await;

        self.register
            .add_priority(Type::SessionCreated, Priority::MAX, Box::new(CounterHandler::new(&self.scx)))
            .await;
        self.register
            .add_priority(Type::SessionTerminated, Priority::MAX, Box::new(CounterHandler::new(&self.scx)))
            .await;
        self.register
            .add_priority(Type::SessionSubscribed, Priority::MAX, Box::new(CounterHandler::new(&self.scx)))
            .await;
        self.register
            .add_priority(Type::SessionUnsubscribed, Priority::MAX, Box::new(CounterHandler::new(&self.scx)))
            .await;

        self.register
            .add_priority(Type::MessagePublish, Priority::MAX, Box::new(CounterHandler::new(&self.scx)))
            .await;
        self.register
            .add_priority(Type::MessageDelivered, Priority::MAX, Box::new(CounterHandler::new(&self.scx)))
            .await;
        self.register
            .add_priority(Type::MessageAcked, Priority::MAX, Box::new(CounterHandler::new(&self.scx)))
            .await;
        self.register
            .add_priority(Type::MessageDropped, Priority::MAX, Box::new(CounterHandler::new(&self.scx)))
            .await;
        self.register
            .add_priority(Type::MessageNonsubscribed, Priority::MAX, Box::new(CounterHandler::new(&self.scx)))
            .await;

        Ok(())
    }

    #[inline]
    async fn load_config(&mut self) -> Result<()> {
        Ok(())
    }

    #[inline]
    async fn start(&mut self) -> Result<()> {
        log::info!("{} start", self.name());
        self.register.start().await;
        Ok(())
    }

    #[inline]
    async fn stop(&mut self) -> Result<bool> {
        log::warn!("{} stop, the Counter plug-in, it cannot be stopped", self.name());
        Ok(false)
    }
}

struct CounterHandler {
    scx: ServerContext,
}

impl CounterHandler {
    fn new(scx: &ServerContext) -> Self {
        Self { scx: scx.clone() }
    }
}

#[async_trait]
impl Handler for CounterHandler {
    async fn hook(&self, param: &Parameter, acc: Option<HookResult>) -> ReturnType {
        match param {
            Parameter::ClientConnect(connect_info) => {
                self.scx.metrics.client_connect_inc();
                if connect_info.username().is_none() {
                    self.scx.metrics.client_auth_anonymous_inc();
                }
            }
            Parameter::ClientAuthenticate(_) => {
                self.scx.metrics.client_authenticate_inc();
            }
            Parameter::ClientConnack(connect_info, reason) => {
                self.scx.metrics.client_connack_inc();
                match **reason {
                    ConnectAckReason::V3(ConnectAckReasonV3::ConnectionAccepted)
                    | ConnectAckReason::V5(ConnectAckReasonV5::Success) => {}
                    ConnectAckReason::V3(ConnectAckReasonV3::NotAuthorized)
                    | ConnectAckReason::V3(ConnectAckReasonV3::BadUserNameOrPassword)
                    | ConnectAckReason::V5(ConnectAckReasonV5::NotAuthorized)
                    | ConnectAckReason::V5(ConnectAckReasonV5::BadUserNameOrPassword) => {
                        self.scx.metrics.client_connack_error_inc();
                        self.scx.metrics.client_connack_auth_error_inc();
                        if connect_info.username().is_none() {
                            self.scx.metrics.client_auth_anonymous_error_inc();
                        }
                    }
                    ConnectAckReason::V3(ConnectAckReasonV3::ServiceUnavailable)
                    | ConnectAckReason::V5(ConnectAckReasonV5::ServerUnavailable) => {
                        self.scx.metrics.client_connack_error_inc();
                        self.scx.metrics.client_connack_unavailable_error_inc();
                    }
                    _ => {
                        self.scx.metrics.client_connack_error_inc();
                    }
                }
            }
            Parameter::ClientConnected(session) => {
                self.scx.metrics.client_connected_inc();
                if session.session_present().await.unwrap_or_default() {
                    self.scx.metrics.session_resumed_inc();
                }
            }
            Parameter::ClientDisconnected(_session, _r) => {
                self.scx.metrics.client_disconnected_inc();
            }
            Parameter::ClientSubscribeCheckAcl(_session, _s) => {
                self.scx.metrics.client_subscribe_check_acl_inc();
            }
            Parameter::ClientSubscribe(_s, _sub) => {
                self.scx.metrics.client_subscribe_inc();
            }
            Parameter::ClientUnsubscribe(_s, _unsub) => {
                self.scx.metrics.client_unsubscribe_inc();
            }

            Parameter::SessionCreated(_session) => {
                self.scx.metrics.session_created_inc();
            }
            Parameter::SessionTerminated(_session, _r) => {
                self.scx.metrics.session_terminated_inc();
            }
            Parameter::SessionSubscribed(_s, _sub) => {
                self.scx.metrics.session_subscribed_inc();
            }
            Parameter::SessionUnsubscribed(_s, _unsub) => {
                self.scx.metrics.session_unsubscribed_inc();
            }

            Parameter::MessagePublishCheckAcl(_session, _p) => {
                self.scx.metrics.client_publish_check_acl_inc();
            }
            Parameter::MessagePublish(_session, from, _p) => {
                // self.scx.metrics.messages_received_inc();  //@TODO ... elaboration
                // match p.qos{
                //     QoS::AtMostOnce => self.scx.metrics.messages_received_qos0_inc(),
                //     QoS::AtLeastOnce => self.scx.metrics.messages_received_qos1_inc(),
                //     QoS::ExactlyOnce => self.scx.metrics.messages_received_qos2_inc(),
                // }
                self.scx.metrics.messages_publish_inc();
                match from.typ() {
                    FromType::Custom => self.scx.metrics.messages_publish_custom_inc(),
                    FromType::Admin => self.scx.metrics.messages_publish_admin_inc(),
                    FromType::System => self.scx.metrics.messages_publish_system_inc(),
                    FromType::LastWill => self.scx.metrics.messages_publish_lastwill_inc(),
                    FromType::Bridge => self.scx.metrics.messages_publish_bridge_inc(),
                }
            }
            Parameter::MessageDelivered(_session, from, p) => {
                self.scx.metrics.messages_delivered_inc();
                if p.retain {
                    self.scx.metrics.messages_delivered_retain_inc()
                }
                match from.typ() {
                    FromType::Custom => self.scx.metrics.messages_delivered_custom_inc(),
                    FromType::Admin => self.scx.metrics.messages_delivered_admin_inc(),
                    FromType::System => self.scx.metrics.messages_delivered_system_inc(),
                    FromType::LastWill => self.scx.metrics.messages_delivered_lastwill_inc(),
                    FromType::Bridge => self.scx.metrics.messages_delivered_bridge_inc(),
                }
            }
            Parameter::MessageAcked(_session, from, p) => {
                self.scx.metrics.messages_acked_inc();
                if p.retain {
                    self.scx.metrics.messages_acked_retain_inc()
                }
                match from.typ() {
                    FromType::Custom => self.scx.metrics.messages_acked_custom_inc(),
                    FromType::Admin => self.scx.metrics.messages_acked_admin_inc(),
                    FromType::System => self.scx.metrics.messages_acked_system_inc(),
                    FromType::LastWill => self.scx.metrics.messages_acked_lastwill_inc(),
                    FromType::Bridge => self.scx.metrics.messages_acked_bridge_inc(),
                }
            }
            Parameter::MessageDropped(_to, _from, _p, reason) => {
                let m = &self.scx.metrics;
                m.messages_dropped_inc();
                match drop_kind(reason) {
                    DropKind::QueueFull => m.messages_dropped_queuefull_inc(),
                    DropKind::Expired => m.messages_dropped_expired_inc(),
                    DropKind::TooLarge => m.messages_dropped_toolarge_inc(),
                    DropKind::Refused => m.messages_dropped_refused_inc(),
                    DropKind::Disconnected => m.messages_dropped_disconnected_inc(),
                    DropKind::Other => m.messages_dropped_other_inc(),
                }
            }
            Parameter::MessageNonsubscribed(from) => {
                self.scx.metrics.messages_nonsubscribed_inc();
                match from.typ() {
                    FromType::Custom => self.scx.metrics.messages_nonsubscribed_custom_inc(),
                    FromType::Admin => self.scx.metrics.messages_nonsubscribed_admin_inc(),
                    FromType::System => self.scx.metrics.messages_nonsubscribed_system_inc(),
                    FromType::LastWill => self.scx.metrics.messages_nonsubscribed_lastwill_inc(),
                    FromType::Bridge => self.scx.metrics.messages_nonsubscribed_bridge_inc(),
                }
            }

            _ => {
                log::error!("parameter is: {param:?}");
            }
        }
        (true, acc)
    }
}

/// Why a message was dropped, as counted in `messages.dropped.<kind>`.
#[derive(Debug, PartialEq, Eq, Clone, Copy)]
enum DropKind {
    /// The recipient's message queue or inflight window was full.
    QueueFull,
    /// The message expired before it could be delivered.
    Expired,
    /// Larger than the Maximum Packet Size the recipient declared.
    TooLarge,
    /// The publish itself was refused (ACL, a publish hook, delayed publish).
    Refused,
    /// The recipient disconnected, or its session ended, with the message
    /// still queued, in flight or on its way to it.
    Disconnected,
    Other,
}

fn drop_kind(reason: &Reason) -> DropKind {
    match reason {
        Reason::MessageQueueFull | Reason::InflightWindowFull => DropKind::QueueFull,
        Reason::MessageExpiration => DropKind::Expired,
        Reason::MessageTooLarge => DropKind::TooLarge,
        Reason::PublishResult(_) | Reason::DelayedPublishRefused => DropKind::Refused,
        // Session::clean passes the reason the session ended.
        Reason::ConnectDisconnect(_)
        | Reason::ConnectReadWriteTimeout
        | Reason::ConnectReadWriteError
        | Reason::ConnectRemoteClose
        | Reason::ConnectKeepaliveTimeout
        | Reason::ConnectKicked(_)
        | Reason::SessionExpiration => DropKind::Disconnected,
        // Forwarding to a session whose connection is gone: "Tx is None",
        // "Tx is closed", "the client has disconnected", "Connection Tx is
        // closed", "Send Publish message error, Tx is closed".
        Reason::Error(e) if e.contains("Tx is") || e.contains("disconnected") => DropKind::Disconnected,
        Reason::Reasons(rs) => rs.first().map(drop_kind).unwrap_or(DropKind::Other),
        _ => DropKind::Other,
    }
}

#[cfg(test)]
mod tests {
    use super::{drop_kind, DropKind};
    use rmqtt::types::Reason;

    #[test]
    fn drop_kinds() {
        assert_eq!(drop_kind(&Reason::MessageQueueFull), DropKind::QueueFull);
        assert_eq!(drop_kind(&Reason::InflightWindowFull), DropKind::QueueFull);
        assert_eq!(drop_kind(&Reason::MessageExpiration), DropKind::Expired);
        assert_eq!(drop_kind(&Reason::MessageTooLarge), DropKind::TooLarge);
        assert_eq!(drop_kind(&Reason::DelayedPublishRefused), DropKind::Refused);
        assert_eq!(drop_kind(&Reason::ConnectRemoteClose), DropKind::Disconnected);
        assert_eq!(drop_kind(&Reason::SessionExpiration), DropKind::Disconnected);
        for e in ["Tx is None", "Tx is closed", "the client has disconnected", "Connection Tx is closed"] {
            assert_eq!(drop_kind(&Reason::from_static(e)), DropKind::Disconnected, "{e}");
        }
        assert_eq!(
            drop_kind(&Reason::from("Send Publish message error, Tx is closed")),
            DropKind::Disconnected
        );
        assert_eq!(drop_kind(&Reason::from_static("something else")), DropKind::Other);
        assert_eq!(drop_kind(&Reason::Reasons(vec![Reason::MessageExpiration])), DropKind::Expired);
        assert_eq!(drop_kind(&Reason::Reasons(vec![])), DropKind::Other);
        assert_eq!(drop_kind(&Reason::Unknown), DropKind::Other);
    }
}
