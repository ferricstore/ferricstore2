//! O(1) FSNP v1 opcode lookups over the shared operation table
//! (`wf_wire::operation`; ADR-038).

use wf_wire::operation::{cluster_code, cluster_name, flow_code, flow_name};

use super::Opcode;

impl Opcode {
    /// The native protocol code.
    #[must_use]
    pub fn code(self) -> u16 {
        match self {
            Self::Hello => 0x0001,
            Self::Auth => 0x0002,
            Self::Ping => 0x0003,
            Self::Shards => 0x0007,
            Self::Quit => 0x0009,
            Self::Options => 0x000B,
            Self::Startup => 0x000C,
            Self::Pipeline => 0x000E,
            Self::CommandExec => 0x0100,
            Self::FlowClaimDue => 0x0203,
            Self::FlowCreateMany => 0x020F,
            Self::FlowCompleteMany => 0x0210,
            Self::FlowCompleteAndClaim => 0x025C,
            Self::FlowPushSubscribe => 0x025D,
            Self::FlowPushCredit => 0x025E,
            Self::FlowPushUnsubscribe => 0x025F,
            Self::FlowReclaim => 0x0215,
            Self::Flow(name) => flow_code(name),
            Self::Cluster(name) => cluster_code(name),
        }
    }

    /// The implemented opcode for `code`, if any.
    #[must_use]
    pub const fn from_code(code: u16) -> Option<Self> {
        Some(match code {
            0x0001 => Self::Hello,
            0x0002 => Self::Auth,
            0x0003 => Self::Ping,
            0x0007 => Self::Shards,
            0x0009 => Self::Quit,
            0x000B => Self::Options,
            0x000C => Self::Startup,
            0x000E => Self::Pipeline,
            0x0100 => Self::CommandExec,
            0x0203 => Self::FlowClaimDue,
            0x020F => Self::FlowCreateMany,
            0x0210 => Self::FlowCompleteMany,
            0x025C => Self::FlowCompleteAndClaim,
            0x025D => Self::FlowPushSubscribe,
            0x025E => Self::FlowPushCredit,
            0x025F => Self::FlowPushUnsubscribe,
            0x0215 => Self::FlowReclaim,
            other => match (flow_name(other), cluster_name(other)) {
                (Some(name), _) => Self::Flow(name),
                (None, Some(name)) => Self::Cluster(name),
                (None, None) => return None,
            },
        })
    }
}
