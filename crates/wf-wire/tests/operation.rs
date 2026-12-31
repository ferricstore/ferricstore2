//! The native operation table (ADR-038): every name has one code, and the
//! connection's own opcodes name no stateless command.

#![forbid(unsafe_code)]

use std::collections::BTreeMap;

use wf_wire::operation::{
    COMMAND_EXEC, FLOW_CLAIM_DUE, FLOW_COMPLETE_AND_CLAIM, FLOW_COMPLETE_MANY, FLOW_CREATE_MANY,
    FLOW_PUSH_CREDIT, FLOW_PUSH_SUBSCRIBE, FLOW_PUSH_UNSUBSCRIBE, FLOW_RECLAIM, PING, cluster_code,
    cluster_name, command_name, flow_code, flow_name,
};

#[test]
fn every_flow_and_cluster_name_goes_back_to_its_code() {
    let mut flows = 0_usize;
    let mut members = 0_usize;
    for code in 0..=u16::MAX {
        if let Some(name) = flow_name(code) {
            assert_eq!(flow_code(name), code, "{name}");
            assert!(name.starts_with("FLOW."), "{name}");
            flows += 1;
        }
        if let Some(name) = cluster_name(code) {
            assert_eq!(cluster_code(name), code, "{name}");
            members += 1;
        }
    }
    assert_eq!((flows, members), (75, 3));
    assert_eq!(flow_code("FLOW.NOPE"), 0);
    assert_eq!(cluster_code("CLUSTER.NOPE"), 0);
    assert_eq!(flow_name(0), None);
}

#[test]
fn a_stateless_command_has_one_code_and_a_connection_opcode_has_no_name() {
    let mut codes: BTreeMap<&'static str, u16> = BTreeMap::new();
    for code in 0..=u16::MAX {
        if let Some(name) = command_name(code) {
            assert_eq!(codes.insert(name, code), None, "{name} has two codes");
        }
    }
    let fixed = [
        ("PING", PING),
        ("COMMAND_EXEC", COMMAND_EXEC),
        ("FLOW.CLAIM_DUE", FLOW_CLAIM_DUE),
        ("FLOW.CREATE_MANY", FLOW_CREATE_MANY),
        ("FLOW.COMPLETE_MANY", FLOW_COMPLETE_MANY),
        ("FLOW.RECLAIM", FLOW_RECLAIM),
        ("FLOW.COMPLETE_AND_CLAIM", FLOW_COMPLETE_AND_CLAIM),
        ("FLOW.PUSH.SUBSCRIBE", FLOW_PUSH_SUBSCRIBE),
        ("FLOW.PUSH.CREDIT", FLOW_PUSH_CREDIT),
        ("FLOW.PUSH.UNSUBSCRIBE", FLOW_PUSH_UNSUBSCRIBE),
        ("FLOW.QUERY", 0x0231),
        ("FLOW.CREATE", 0x0201),
        ("CLUSTER.ROLE", 0x030B),
        ("FLOW.RELEASE", 0x0261),
        ("FLOW.RELEASE_MANY", 0x0262),
        ("FLOW.WORKER_HEARTBEAT", 0x0263),
        ("FLOW.WORKER_LEAVE", 0x0264),
        ("FLOW.WORKERS", 0x0265),
        ("FLOW.ARCHIVE.STATUS", 0x0266),
        ("FLOW.ARCHIVE.GET", 0x0267),
        ("FLOW.ARCHIVE.LIST", 0x0268),
        ("FLOW.ARCHIVE.RESTORE", 0x0269),
        ("FLOW.ARCHIVE.ERASE", 0x026A),
    ];
    for (name, code) in fixed {
        assert_eq!(codes.get(name), Some(&code), "{name}");
    }
    assert_eq!(codes.len(), 75 + 3 + 10);
    // The handshake, AUTH, SHARDS, QUIT, OPTIONS, STARTUP and PIPELINE.
    for code in [0x0001, 0x0002, 0x0007, 0x0009, 0x000B, 0x000C, 0x000E] {
        assert_eq!(command_name(code), None, "{code:#06x}");
    }
}
