//! Compact response codecs negotiated by a connection during `HELLO` or
//! `STARTUP`.

use crate::request::Startup;
use crate::response::COMPACT_CODECS;

/// Compact reply codecs the client accepted in `STARTUP` / `HELLO`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct Negotiated(u8);

impl Negotiated {
    const CLAIM_JOBS: u8 = 1 << 0;
    const COMPLETE_AND_CLAIM: u8 = 1 << 1;
    const PUSH_BATCH: u8 = 1 << 2;
    const OK_LIST: u8 = 1 << 3;
    const FLOW_QUERY_RESULT: u8 = 1 << 4;
    const FLOW_RECORD: u8 = 1 << 5;

    pub(super) const fn any(self) -> bool {
        self.0 != 0
    }

    pub(super) const fn claim_jobs(self) -> bool {
        self.0 & Self::CLAIM_JOBS != 0
    }

    pub(super) const fn ok_list(self) -> bool {
        self.0 & Self::OK_LIST != 0
    }

    pub(super) const fn flow_query_result(self) -> bool {
        self.0 & Self::FLOW_QUERY_RESULT != 0
    }

    pub(super) const fn flow_record(self) -> bool {
        self.0 & Self::FLOW_RECORD != 0
    }

    const fn has(self, bit: u8) -> bool {
        self.0 & bit != 0
    }

    pub(super) fn from_startup(startup: &Startup) -> Self {
        let wants = |name: &str| {
            startup.compact_flow_responses
                && startup.codecs.iter().any(|codec| codec == name.as_bytes())
        };
        let mut bits = 0_u8;
        if wants("flow_claim_jobs_v1") {
            bits |= Self::CLAIM_JOBS;
        }
        if wants("flow_complete_and_claim_v1") {
            bits |= Self::COMPLETE_AND_CLAIM;
        }
        if wants("flow_push_batch_v1") {
            bits |= Self::PUSH_BATCH;
        }
        if wants("flow_query_result_v1") {
            bits |= Self::FLOW_QUERY_RESULT;
        }
        if wants("flow_record_v1") {
            bits |= Self::FLOW_RECORD;
        }
        if wants("ok_list_v1") {
            bits |= Self::OK_LIST;
        }
        Self(bits)
    }

    pub(super) fn selected(self) -> Vec<&'static str> {
        COMPACT_CODECS
            .iter()
            .map(|(name, _)| *name)
            .filter(|name| match *name {
                "flow_claim_jobs_v1" => self.has(Self::CLAIM_JOBS),
                "flow_complete_and_claim_v1" => self.has(Self::COMPLETE_AND_CLAIM),
                "flow_push_batch_v1" => self.has(Self::PUSH_BATCH),
                "flow_query_result_v1" => self.has(Self::FLOW_QUERY_RESULT),
                "flow_record_v1" => self.has(Self::FLOW_RECORD),
                "ok_list_v1" => self.has(Self::OK_LIST),
                _ => false,
            })
            .collect()
    }
}
