//! Configuration for the cluster broadcast plugin.
//!
//! Defines [`PluginConfig`] with gRPC communication settings including
//! node addresses, timeouts, batch sizes, and concurrency limits.

use serde::{Deserialize, Serialize};
use std::time::Duration;

use rmqtt::args::CommandArgs;
use rmqtt::grpc::MessageType;
use rmqtt::utils::{deserialize_duration, NodeAddr};
use rmqtt::Result;

/// Configuration for the cluster broadcast plugin.
///
/// Specifies the gRPC message type, peer node addresses, client concurrency
/// limits, timeouts, and batch sizes for inter-node communication.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct PluginConfig {
    #[serde(default = "PluginConfig::message_type_default")]
    pub message_type: MessageType,

    pub node_grpc_addrs: Vec<NodeAddr>,

    #[serde(default = "PluginConfig::grpc_client_concurrency_limit_default")]
    pub node_grpc_client_concurrency_limit: usize,

    #[serde(
        default = "PluginConfig::grpc_client_timeout_default",
        deserialize_with = "deserialize_duration"
    )]
    pub node_grpc_client_timeout: Duration,

    //#Maximum number of messages sent in batch
    #[serde(default = "PluginConfig::grpc_batch_size_default")]
    pub node_grpc_batch_size: usize,

    //#Task execution queue workers
    #[serde(default = "PluginConfig::task_exec_queue_workers_default")]
    pub task_exec_queue_workers: usize,

    //#Task execution queue max capacity
    #[serde(default = "PluginConfig::task_exec_queue_max_default")]
    pub task_exec_queue_max: usize,
}

impl PluginConfig {
    /// Applies command-line overrides: `--node-grpc-addrs` replaces the
    /// configured peer list, as it does for rmqtt-cluster-raft.
    #[inline]
    pub fn merge(&mut self, opts: &CommandArgs) {
        if let Some(node_grpc_addrs) = opts.node_grpc_addrs.as_ref() {
            self.node_grpc_addrs.clone_from(node_grpc_addrs);
        }
    }

    fn message_type_default() -> MessageType {
        98
    }

    fn grpc_client_concurrency_limit_default() -> usize {
        128
    }
    fn grpc_client_timeout_default() -> Duration {
        Duration::from_secs(60)
    }

    fn grpc_batch_size_default() -> usize {
        128
    }

    fn task_exec_queue_workers_default() -> usize {
        500
    }

    fn task_exec_queue_max_default() -> usize {
        100_000
    }

    /// Serializes the configuration to a JSON value.
    #[inline]
    pub fn to_json(&self) -> Result<serde_json::Value> {
        Ok(serde_json::to_value(self)?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn merge_replaces_node_grpc_addrs_from_command_line() {
        let mut cfg: PluginConfig =
            serde_json::from_str(r#"{"node_grpc_addrs": ["1@127.0.0.1:5363", "2@127.0.0.1:5364"]}"#).unwrap();
        cfg.merge(&CommandArgs::default());
        assert_eq!(cfg.node_grpc_addrs.len(), 2, "no CLI value keeps the config");

        let args = CommandArgs {
            node_grpc_addrs: Some(vec![
                "1@a.example:5363".parse().unwrap(),
                "2@b.example:5363".parse().unwrap(),
                "3@c.example:5363".parse().unwrap(),
            ]),
            ..Default::default()
        };
        cfg.merge(&args);
        let addrs: Vec<_> = cfg.node_grpc_addrs.iter().map(|a| format!("{a:?}")).collect();
        assert_eq!(addrs.len(), 3);
        assert!(addrs[2].contains("c.example:5363"), "{addrs:?}");
    }
}
