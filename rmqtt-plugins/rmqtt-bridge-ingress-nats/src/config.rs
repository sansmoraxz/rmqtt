//! Configuration types for the NATS ingress bridge plugin.
//!
//! Defines bridge connection parameters (server addresses, TLS, authentication)
//! and routing entries with NATS subject mapping and local MQTT topic
//! configuration (including `${remote.topic}` / `${remote.topic.N}` /
//! `${remote.topic.N..}` subject substitution) and header-based skipping.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::Duration;

use rmqtt::types::{QoS, TopicName};
use serde::de::{self, Deserializer};
use serde::{Deserialize, Serialize};

use crate::bridge::BridgeName;

use rmqtt::utils::{deserialize_duration, deserialize_duration_option};

/// Top-level plugin configuration containing a list of bridge definitions.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct PluginConfig {
    #[serde(default)]
    pub bridges: Vec<Bridge>,
}

/// A NATS ingress bridge definition.
///
/// Specifies connection parameters (server addresses, TLS, authentication),
/// consumer naming, and routing entries.
#[derive(Default, Debug, Clone, Deserialize, Serialize)]
pub struct Bridge {
    #[serde(default)]
    pub(crate) enable: bool,
    #[serde(default)]
    pub(crate) name: BridgeName,
    pub(crate) servers: String,
    #[serde(default)]
    pub(crate) consumer_name_prefix: Option<String>,

    #[serde(default)]
    pub(crate) no_echo: Option<bool>,
    #[serde(default)]
    pub(crate) max_reconnects: Option<usize>,
    #[serde(default, deserialize_with = "deserialize_duration_option")]
    pub(crate) connection_timeout: Option<Duration>,
    #[serde(default)]
    pub(crate) tls_required: Option<bool>,
    #[serde(default)]
    pub(crate) tls_first: Option<bool>,
    #[serde(default, deserialize_with = "Bridge::deserialize_pathbuf")]
    pub(crate) root_certificates: Option<PathBuf>,
    #[serde(default, deserialize_with = "Bridge::deserialize_pathbuf")]
    pub(crate) client_cert: Option<PathBuf>,
    #[serde(default, deserialize_with = "Bridge::deserialize_pathbuf")]
    pub(crate) client_key: Option<PathBuf>,
    #[serde(default, deserialize_with = "deserialize_duration_option")]
    pub(crate) ping_interval: Option<Duration>,
    #[serde(default)]
    pub(crate) sender_capacity: Option<usize>,
    #[serde(default, deserialize_with = "deserialize_duration_option")]
    pub(crate) request_timeout: Option<Duration>,
    #[serde(default)]
    pub(crate) retry_on_initial_connect: bool,
    #[serde(default)]
    pub(crate) ignore_discovered_servers: bool,
    #[serde(default)]
    pub(crate) retain_servers_order: bool,
    #[serde(default)]
    pub(crate) read_buffer_capacity: Option<u16>,
    #[serde(default)]
    pub(crate) auth: Auth,

    #[serde(default)]
    pub(crate) entries: Vec<Entry>,

    #[serde(default = "Bridge::expiry_interval_default", deserialize_with = "deserialize_duration")]
    pub expiry_interval: Duration,
}

impl Bridge {
    fn expiry_interval_default() -> Duration {
        Duration::from_secs(300)
    }

    /// Deserializes a file path from a string, returning `None` for empty strings.
    #[inline]
    pub fn deserialize_pathbuf<'de, D>(deserializer: D) -> std::result::Result<Option<PathBuf>, D::Error>
    where
        D: Deserializer<'de>,
    {
        let name = String::deserialize(deserializer)?;
        if name.is_empty() {
            Ok(None)
        } else {
            Ok(Some(PathBuf::from(name)))
        }
    }
}

/// NATS authentication configuration (JWT, NKey, user/password, token).
#[derive(Default, Debug, Clone, Deserialize, Serialize)]
pub struct Auth {
    pub(crate) jwt: Option<String>,
    pub(crate) jwt_seed: Option<String>,
    pub(crate) nkey: Option<String>,
    pub(crate) username: Option<String>,
    pub(crate) password: Option<String>,
    pub(crate) token: Option<String>,
}

/// A routing entry pairing a remote NATS subject with a local MQTT topic.
#[derive(Default, Debug, Clone, Deserialize, Serialize)]
pub struct Entry {
    #[serde(default)]
    pub remote: Remote,

    #[serde(default)]
    pub local: Local,
}

type HasPattern = bool; //${remote.topic}, ${remote.topic.N} or ${remote.topic.N..}

/// Remote NATS subject configuration for an ingress entry.
#[derive(Default, Debug, Clone, Deserialize, Serialize)]
pub struct Remote {
    pub topic: String,
    pub group: Option<String>,
    /// Messages carrying any of these headers with the given value are not
    /// forwarded (`"*"` matches any value). Lets a bridge ignore messages that
    /// came from MQTT in the first place, e.g. ones published by an egress
    /// bridge or plugin on the same broker, which would otherwise loop back.
    #[serde(default)]
    pub skip_headers: BTreeMap<String, String>,
}

impl Remote {
    /// Whether a message with these headers must be skipped (see `skip_headers`).
    #[inline]
    pub fn skip(&self, headers: Option<&async_nats::HeaderMap>) -> bool {
        let Some(headers) = headers else { return false };
        self.skip_headers.iter().any(|(name, want)| {
            headers.get_all(name.as_str()).any(|v| want == "*" || v.as_str() == want.as_str())
        })
    }
}

#[derive(Default, Debug, Clone, Deserialize, Serialize)]
pub struct Local {
    #[serde(default, deserialize_with = "Local::deserialize_qos")]
    pub qos: Option<QoS>,
    #[serde(default, deserialize_with = "Local::deserialize_topic")]
    pub topic: (String, HasPattern),
    #[serde(default)]
    pub retain: Option<bool>,

    #[serde(default = "Local::allow_empty_forward_default")]
    pub allow_empty_forward: bool,
}

impl Local {
    #[inline]
    fn allow_empty_forward_default() -> bool {
        true
    }

    #[inline]
    pub fn topic(&self) -> &str {
        &self.topic.0
    }

    #[inline]
    pub fn topic_has_pattern(&self) -> bool {
        self.topic.1
    }

    /// Builds the local topic for a message on NATS subject `remote_topic`.
    ///
    /// * `${remote.topic}`: the whole subject.
    /// * `${remote.topic.N}`: subject token N (1-based, tokens split on `.`).
    /// * `${remote.topic.N..}`: tokens N to the end, joined with `/` so they
    ///   become MQTT topic levels. When nothing is left, a `/` right before the
    ///   placeholder is dropped too (`a/${remote.topic.3..}` -> `a`).
    ///
    /// Errors if a `${remote.topic.N}` token does not exist in the subject.
    #[inline]
    pub fn make_topic(&self, remote_topic: Option<Cow<str>>) -> Result<TopicName, String> {
        if !self.topic_has_pattern() {
            return Ok(TopicName::from(self.topic()));
        }
        expand_topic(self.topic(), remote_topic.as_deref().unwrap_or("")).map(TopicName::from)
    }

    // #[inline]
    // pub fn make_topics(
    //     &self,
    //     remote_topic: &str,
    //     props_topics: BTreeMap<&str, &str>,
    //     payload_topics: Option<BTreeMap<&str, Vec<&str>>>,
    // ) -> Vec<TopicName> {
    //     let mut topics = if let Some(item) = self.topic.as_ref() {
    //         if let Some(pattern) = &item.pattern {
    //             Self::make_one_topic(
    //                 &item.name,
    //                 pattern,
    //                 item.perfect_match,
    //                 remote_topic,
    //                 &props_topics,
    //                 &payload_topics,
    //             )
    //         } else {
    //             vec![item.name.clone()]
    //         }
    //     } else {
    //         Vec::default()
    //     };
    //
    //     for item in self.topics.iter() {
    //         if let Some(pattern) = &item.pattern {
    //             topics.extend(Self::make_one_topic(
    //                 &item.name,
    //                 pattern,
    //                 item.perfect_match,
    //                 remote_topic,
    //                 &props_topics,
    //                 &payload_topics,
    //             ));
    //         } else {
    //             topics.push(item.name.clone());
    //         }
    //     }
    //     log::debug!("make_topics topics: {topics:?}");
    //     topics
    // }

    #[inline]
    pub fn make_retain(&self, remote_retain: Option<bool>) -> bool {
        self.retain.unwrap_or(remote_retain.unwrap_or_default())
    }

    #[inline]
    pub fn make_qos(&self, remote_qos: Option<QoS>) -> QoS {
        self.qos.unwrap_or(remote_qos.unwrap_or(QoS::AtLeastOnce))
    }

    #[inline]
    pub fn deserialize_qos<'de, D>(deserializer: D) -> std::result::Result<Option<QoS>, D::Error>
    where
        D: Deserializer<'de>,
    {
        match u8::deserialize(deserializer)? {
            0 => Ok(Some(QoS::AtMostOnce)),
            1 => Ok(Some(QoS::AtLeastOnce)),
            2 => Ok(Some(QoS::ExactlyOnce)),
            _ => Err(de::Error::custom("invalid value")),
        }
    }

    #[inline]
    pub fn deserialize_topic<'de, D>(deserializer: D) -> std::result::Result<(String, HasPattern), D::Error>
    where
        D: Deserializer<'de>,
    {
        let topic = String::deserialize(deserializer)?;
        let has_pattern = topic.contains("${remote.topic");
        if has_pattern {
            // Reject bad placeholders (unknown form, token 0) at load time.
            validate_topic(&topic).map_err(de::Error::custom)?;
        }
        Ok((topic, has_pattern))
    }
}

/// One `${remote.topic...}` placeholder.
#[derive(Debug, PartialEq, Eq)]
enum Placeholder {
    Whole,
    Token(usize),
    From(usize),
}

/// Splits a topic template into literal text and placeholders.
fn parse_topic(template: &str) -> Result<Vec<(&str, Option<Placeholder>)>, String> {
    const START: &str = "${remote.topic";
    let mut parts = Vec::new();
    let mut rest = template;
    while let Some(i) = rest.find(START) {
        let after = &rest[i + START.len()..];
        let end = after.find('}').ok_or_else(|| format!("unterminated placeholder in {template:?}"))?;
        let spec = &after[..end];
        let ph = if spec.is_empty() {
            Placeholder::Whole
        } else {
            let idx = spec
                .strip_prefix('.')
                .ok_or_else(|| format!("unknown placeholder ${{remote.topic{spec}}}"))?;
            let (num, from) = match idx.strip_suffix("..") {
                Some(n) => (n, true),
                None => (idx, false),
            };
            let n: usize = num.parse().map_err(|_| format!("unknown placeholder ${{remote.topic{spec}}}"))?;
            if n == 0 {
                return Err(format!("subject tokens are 1-based: ${{remote.topic{spec}}}"));
            }
            if from {
                Placeholder::From(n)
            } else {
                Placeholder::Token(n)
            }
        };
        parts.push((&rest[..i], Some(ph)));
        rest = &after[end + 1..];
    }
    parts.push((rest, None));
    Ok(parts)
}

fn validate_topic(template: &str) -> Result<(), String> {
    parse_topic(template).map(|_| ())
}

fn expand_topic(template: &str, subject: &str) -> Result<String, String> {
    let tokens: Vec<&str> = if subject.is_empty() { Vec::new() } else { subject.split('.').collect() };
    let mut out = String::with_capacity(template.len() + subject.len());
    for (literal, ph) in parse_topic(template)? {
        out.push_str(literal);
        match ph {
            None => {}
            Some(Placeholder::Whole) => out.push_str(subject),
            Some(Placeholder::Token(n)) => {
                let t = tokens.get(n - 1).ok_or_else(|| format!("subject {subject:?} has no token {n}"))?;
                out.push_str(t);
            }
            Some(Placeholder::From(n)) => {
                let rest = tokens.get(n - 1..).unwrap_or(&[]);
                if rest.is_empty() {
                    if out.ends_with('/') {
                        out.pop();
                    }
                } else {
                    out.push_str(&rest.join("/"));
                }
            }
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn whole_subject_unchanged() {
        assert_eq!(expand_topic("local/${remote.topic}", "a.b").unwrap(), "local/a.b");
        assert_eq!(expand_topic("${remote.topic}/x/${remote.topic}", "s").unwrap(), "s/x/s");
    }

    #[test]
    fn tokens_and_rest() {
        let t = "channels/${remote.topic.2}/messages/${remote.topic.3..}";
        assert_eq!(expand_topic(t, "channels.c1.data").unwrap(), "channels/c1/messages/data");
        assert_eq!(expand_topic(t, "channels.c1.a.b.c").unwrap(), "channels/c1/messages/a/b/c");
        // nothing left: the separator before the placeholder goes too
        assert_eq!(expand_topic(t, "channels.c1").unwrap(), "channels/c1/messages");
        assert_eq!(expand_topic("${remote.topic.1..}", "a.b").unwrap(), "a/b");
        assert_eq!(expand_topic("x${remote.topic.5..}", "a.b").unwrap(), "x");
    }

    #[test]
    fn missing_token_is_an_error() {
        assert!(expand_topic("c/${remote.topic.3}", "a.b").is_err());
        assert!(expand_topic("c/${remote.topic.1}", "").is_err());
    }

    #[test]
    fn bad_placeholders_rejected() {
        assert!(validate_topic("${remote.topic.0}").is_err());
        assert!(validate_topic("${remote.topic.x}").is_err());
        assert!(validate_topic("${remote.topicx}").is_err());
        assert!(validate_topic("${remote.topic.1").is_err());
        assert!(validate_topic("a/${remote.topic.2..}/b/${remote.topic.1}").is_ok());
    }

    #[test]
    fn skip_by_header() {
        let mut r = Remote::default();
        let mut h = async_nats::HeaderMap::new();
        h.insert("X-Origin", "mqtt");
        assert!(!r.skip(Some(&h)), "no skip_headers: forward everything");
        r.skip_headers.insert("X-Origin".into(), "mqtt".into());
        assert!(r.skip(Some(&h)));
        assert!(!r.skip(None));
        let mut other = async_nats::HeaderMap::new();
        other.insert("X-Origin", "http");
        assert!(!r.skip(Some(&other)));
        r.skip_headers.insert("X-Origin".into(), "*".into());
        assert!(r.skip(Some(&other)));
    }
}
