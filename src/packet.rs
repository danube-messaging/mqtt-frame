use bytes::Bytes;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProtocolLevel {
    V311 = 4,
    V5 = 5,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Property {
    PayloadFormatIndicator(u8),
    MessageExpiryInterval(u32),
    ContentType(String),
    ResponseTopic(String),
    CorrelationData(Vec<u8>),
    SubscriptionIdentifier(u32),
    SessionExpiryInterval(u32),
    AssignedClientIdentifier(String),
    AuthenticationMethod(String),
    AuthenticationData(Vec<u8>),
    RequestProblemInformation(u8),
    WillDelayInterval(u32),
    RequestResponseInformation(u8),
    ReasonString(String),
    ReceiveMaximum(u16),
    TopicAliasMaximum(u16),
    TopicAlias(u16),
    MaximumQoS(u8),
    RetainAvailable(u8),
    UserProperty(String, String),
    MaximumPacketSize(u32),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MqttPacket {
    Connect(Connect),
    ConnAck(ConnAck),
    Publish(Publish),
    PubAck(PubAck),
    PubRec(PubRec),
    PubRel(PubRel),
    PubComp(PubComp),
    Subscribe(Subscribe),
    SubAck(SubAck),
    Unsubscribe(Unsubscribe),
    UnsubAck(UnsubAck),
    PingReq,
    PingResp,
    Disconnect(Disconnect),
}

impl MqttPacket {
    pub fn packet_type(&self) -> u8 {
        match self {
            MqttPacket::Connect(_) => 1,
            MqttPacket::ConnAck(_) => 2,
            MqttPacket::Publish(_) => 3,
            MqttPacket::PubAck(_) => 4,
            MqttPacket::PubRec(_) => 5,
            MqttPacket::PubRel(_) => 6,
            MqttPacket::PubComp(_) => 7,
            MqttPacket::Subscribe(_) => 8,
            MqttPacket::SubAck(_) => 9,
            MqttPacket::Unsubscribe(_) => 10,
            MqttPacket::UnsubAck(_) => 11,
            MqttPacket::PingReq => 12,
            MqttPacket::PingResp => 13,
            MqttPacket::Disconnect(_) => 14,
        }
    }
}

/// Last Will and Testament parsed from a `CONNECT` packet.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LastWill {
    pub qos: u8,
    pub retain: bool,
    pub topic: String,
    pub payload: Bytes,
    pub properties: Vec<Property>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Connect {
    pub protocol_level: ProtocolLevel,
    pub client_id: String,
    pub clean_session: bool,
    pub keep_alive: u16,
    pub will: Option<LastWill>,
    pub username: Option<String>,
    pub password: Option<Bytes>,
    pub properties: Vec<Property>,
}

/// MQTT v5.0 `CONNACK` properties advertised by the gateway.
///
/// Marked `#[non_exhaustive]` so additional properties can be added in minor
/// releases without breaking callers.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct ConnAckProperties {
    pub maximum_qos: Option<u8>,
    pub retain_available: Option<bool>,
    pub maximum_packet_size: Option<u32>,
    pub topic_alias_maximum: Option<u16>,
    pub assigned_client_identifier: Option<String>,
    pub reason_string: Option<String>,
}

impl ConnAckProperties {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn is_empty(&self) -> bool {
        self.maximum_qos.is_none()
            && self.retain_available.is_none()
            && self.maximum_packet_size.is_none()
            && self.topic_alias_maximum.is_none()
            && self.assigned_client_identifier.is_none()
            && self.reason_string.is_none()
    }

    pub fn with_maximum_qos(mut self, max_qos: u8) -> Self {
        self.maximum_qos = Some(max_qos);
        self
    }

    pub fn with_retain_available(mut self, retain_available: bool) -> Self {
        self.retain_available = Some(retain_available);
        self
    }

    pub fn with_maximum_packet_size(mut self, max_packet_size: u32) -> Self {
        self.maximum_packet_size = Some(max_packet_size);
        self
    }

    pub fn with_topic_alias_maximum(mut self, topic_alias_maximum: u16) -> Self {
        self.topic_alias_maximum = Some(topic_alias_maximum);
        self
    }

    pub fn with_assigned_client_identifier(mut self, id: impl Into<String>) -> Self {
        self.assigned_client_identifier = Some(id.into());
        self
    }

    pub fn with_reason_string(mut self, reason: impl Into<String>) -> Self {
        self.reason_string = Some(reason.into());
        self
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConnAck {
    pub session_present: bool,
    pub return_code: u8,
    pub properties: ConnAckProperties,
}

impl ConnAck {
    pub fn new(session_present: bool, return_code: u8) -> Self {
        Self {
            session_present,
            return_code,
            properties: ConnAckProperties::default(),
        }
    }

    pub fn with_properties(mut self, properties: ConnAckProperties) -> Self {
        self.properties = properties;
        self
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Publish {
    pub dup: bool,
    pub qos: u8,
    pub retain: bool,
    pub topic: String,
    pub packet_id: Option<u16>, // Only present if QoS > 0
    pub properties: Vec<Property>,
    pub payload: Bytes,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PubAck {
    pub packet_id: u16,
    /// MQTT v5 reason code. Ignored for v3.1.1.
    /// - `None` or `Some(0x00)` = Success
    /// - `Some(0x80)` = Unspecified error
    /// - `Some(0x83)` = Implementation specific error
    /// - `Some(0x87)` = Not authorized
    /// - `Some(0x97)` = Quota exceeded
    /// - `Some(0x99)` = Payload format invalid
    pub reason_code: Option<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PubRec {
    pub packet_id: u16,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PubRel {
    pub packet_id: u16,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PubComp {
    pub packet_id: u16,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Subscribe {
    pub packet_id: u16,
    pub filters: Vec<(String, u8)>, // (topic filter, max qos)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubAck {
    pub packet_id: u16,
    pub return_codes: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Unsubscribe {
    pub packet_id: u16,
    pub filters: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnsubAck {
    pub packet_id: u16,
    /// MQTT v5 reason codes (one per unsubscribed filter). Ignored for v3.1.1.
    pub reason_codes: Vec<u8>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Disconnect {
    /// MQTT v5 reason code. Ignored for v3.1.1.
    /// - `None` or `Some(0x00)` = Normal disconnection
    /// - `Some(0x87)` = Not authorized
    /// - `Some(0x8D)` = Keep Alive timeout
    /// - `Some(0x95)` = Packet too large
    pub reason_code: Option<u8>,
}

impl Disconnect {
    pub fn normal() -> Self {
        Self { reason_code: None }
    }

    pub fn with_reason(reason_code: u8) -> Self {
        Self {
            reason_code: Some(reason_code),
        }
    }
}
