//! Direct FSNP typed-map wire encoder for [`View`] (Wave 10C): writes the
//! exact byte sequence of `View::term(&include).encode(out)` without
//! allocating a `Term::Map`, static key `Vec<u8>`s, or cloned payloads/results.

use wf_domain::workflow::{FlowValue, WorkflowRecord};
use wf_types::version::TimestampMillis;

use super::super::super::create::MaxActive;
use super::super::super::keys;
use super::super::super::meta;
use super::super::super::value_codec;
use super::{Include, Values, View, fields};

struct MapWriter<'a> {
    out: &'a mut Vec<u8>,
    count_at: usize,
    count: u32,
}

impl<'a> MapWriter<'a> {
    fn begin(out: &'a mut Vec<u8>, reserve: usize) -> Self {
        out.reserve(reserve);
        out.push(6);
        let count_at = out.len();
        out.extend_from_slice(&[0_u8; 4]);
        Self {
            out,
            count_at,
            count: 0,
        }
    }

    fn key(&mut self, key: &[u8]) -> Option<()> {
        self.count = self.count.checked_add(1)?;
        self.out
            .extend_from_slice(&u32::try_from(key.len()).ok()?.to_be_bytes());
        self.out.extend_from_slice(key);
        Some(())
    }

    fn bin(&mut self, key: &[u8], val: &[u8]) -> Option<()> {
        self.key(key)?;
        self.out.push(4);
        self.out
            .extend_from_slice(&u32::try_from(val.len()).ok()?.to_be_bytes());
        self.out.extend_from_slice(val);
        Some(())
    }

    fn opt_bin(&mut self, key: &[u8], val: Option<&[u8]>) -> Option<()> {
        match val {
            Some(bytes) => self.bin(key, bytes),
            None => self.nil(key),
        }
    }

    fn nil(&mut self, key: &[u8]) -> Option<()> {
        self.key(key)?;
        self.out.push(0);
        Some(())
    }

    fn bool_true(&mut self, key: &[u8]) -> Option<()> {
        self.key(key)?;
        self.out.push(1);
        Some(())
    }

    fn int(&mut self, key: &[u8], val: i64) -> Option<()> {
        self.key(key)?;
        self.out.push(3);
        self.out.extend_from_slice(&val.to_be_bytes());
        Some(())
    }

    fn u64(&mut self, key: &[u8], val: u64) -> Option<()> {
        self.int(key, i64::try_from(val).unwrap_or(i64::MAX))
    }

    fn opt_u64(&mut self, key: &[u8], val: Option<u64>) -> Option<()> {
        match val {
            Some(value) => self.u64(key, value),
            None => self.nil(key),
        }
    }

    fn bin_with(&mut self, key: &[u8], write: impl FnOnce(&mut Vec<u8>)) -> Option<()> {
        self.key(key)?;
        self.out.push(4);
        let len_at = self.out.len();
        self.out.extend_from_slice(&[0_u8; 4]);
        let start = self.out.len();
        write(self.out);
        let len = u32::try_from(self.out.len().checked_sub(start)?).ok()?;
        let end = len_at.checked_add(4)?;
        self.out
            .get_mut(len_at..end)?
            .copy_from_slice(&len.to_be_bytes());
        Some(())
    }

    fn value_ref(
        &mut self,
        key: &[u8],
        partition: &crate::routing::Partition,
        kind: char,
        id: &[u8],
        present: bool,
        version: u64,
    ) -> Option<()> {
        if !present {
            return self.nil(key);
        }
        self.bin_with(key, |out| {
            keys::write_value_ref(out, partition, kind, id, version);
        })
    }

    fn empty_map(&mut self, key: &[u8]) -> Option<()> {
        self.key(key)?;
        self.out.extend_from_slice(&[6, 0, 0, 0, 0]);
        Some(())
    }

    fn finish(self) -> Option<()> {
        let end = self.count_at.checked_add(4)?;
        self.out
            .get_mut(self.count_at..end)?
            .copy_from_slice(&self.count.to_be_bytes());
        Some(())
    }
}

fn encode_hydrated(
    w: &mut MapWriter<'_>,
    kind: &str,
    value: Option<&FlowValue>,
    max_bytes: u64,
) -> Option<()> {
    let (field, size_field, omitted_field) = fields(kind);
    match value {
        None => Some(()),
        Some(FlowValue::Bytes(bytes)) => {
            let size = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
            if size > max_bytes {
                w.bool_true(omitted_field.as_bytes())?;
                w.u64(size_field.as_bytes(), size)
            } else {
                w.key(field.as_bytes())?;
                value_codec::encode_loaded(bytes, w.out)?;
                w.u64(size_field.as_bytes(), size)
            }
        }
        Some(on_disk) => {
            let size = u64::try_from(on_disk.len()).unwrap_or(u64::MAX);
            w.bool_true(omitted_field.as_bytes())?;
            w.u64(size_field.as_bytes(), size)
        }
    }
}

fn inline_payload_estimate(record: &WorkflowRecord, include: &Include) -> usize {
    if !include.payload {
        return 0;
    }
    let mut total = 0_usize;
    for value in [record.payload(), record.result(), record.error()]
        .into_iter()
        .flatten()
    {
        let len = value.len();
        if u64::try_from(len).unwrap_or(u64::MAX) <= include.max_bytes {
            total = total.saturating_add(len);
        }
    }
    total
}

impl View<'_> {
    /// Encodes the exact FSNP typed-map bytes of [`Self::term`] directly into
    /// `out` without allocating an intermediate `Term::Map`.
    pub fn encode_term_into(&self, include: &Include, out: &mut Vec<u8>) -> Option<()> {
        let record = self.record;
        let meta = self.meta;
        let payload_est = inline_payload_estimate(record, include);
        let reserve = 768_usize
            .saturating_add(record.id().as_bytes().len().saturating_mul(5))
            .saturating_add(self.partition.name().len().saturating_mul(4))
            .saturating_add(payload_est);
        let mut w = MapWriter::begin(out, reserve);
        if !meta.attributes.is_empty() {
            w.key(b"attributes")?;
            meta::encode_attributes_into(&meta.attributes, w.out)?;
        }
        w.bin(b"id", record.id().as_bytes())?;
        w.int(b"priority", i64::from(self.priority))?;
        w.bin(b"type", record.workflow_type())?;
        w.u64(b"version", record.version())?;
        self.encode_named_values(&mut w, &include.values)?;
        self.encode_lineage(&mut w)?;
        self.encode_lease(&mut w)?;
        if !meta.state_meta.is_empty() {
            w.key(b"state_meta")?;
            meta::encode_state_meta_into(&meta.state_meta, w.out)?;
        }
        let lease = record.lease();
        w.opt_bin(b"lease_owner", lease.map(|l| l.worker.as_slice()))?;
        w.opt_u64(
            b"terminal_retention_until_ms",
            self.terminal_retention_until(),
        )?;
        if !meta.values.is_empty() || !meta.value_refs.is_empty() {
            self.encode_value_refs(&mut w)?;
        }
        if meta.child_groups.is_empty() {
            w.empty_map(b"child_groups")?;
        } else {
            w.key(b"child_groups")?;
            let mut gw = MapWriter::begin(w.out, meta.child_groups.len().saturating_mul(256));
            for (id, group) in &meta.child_groups {
                gw.key(id)?;
                group.encode_term_into(gw.out)?;
            }
            gw.finish()?;
        }
        w.opt_bin(
            b"parent_partition_key",
            meta.parent_partition_key.as_deref(),
        )?;
        w.value_ref(
            b"error_ref",
            self.partition,
            'e',
            record.id().as_bytes(),
            record.error().is_some(),
            meta.error_version,
        )?;
        w.value_ref(
            b"result_ref",
            self.partition,
            'r',
            record.id().as_bytes(),
            record.result().is_some(),
            meta.result_version,
        )?;
        if include.payload {
            encode_hydrated(&mut w, "payload", record.payload(), include.max_bytes)?;
            encode_hydrated(&mut w, "result", record.result(), include.max_bytes)?;
            encode_hydrated(&mut w, "error", record.error(), include.max_bytes)?;
        }
        w.finish()
    }

    fn encode_value_refs(&self, w: &mut MapWriter<'_>) -> Option<()> {
        let owner = self.record.id().as_bytes();
        w.key(b"value_refs")?;
        let count = self
            .meta
            .values
            .len()
            .saturating_add(self.meta.value_refs.len());
        let mut rw = MapWriter::begin(w.out, count.saturating_mul(192));
        for (name, value) in &self.meta.values {
            rw.key(name)?;
            let mut ew = MapWriter::begin(rw.out, 160);
            ew.u64(b"version", value.version)?;
            ew.bin_with(b"ref", |out| {
                keys::write_named_value_ref(out, self.partition, owner, name, value.version);
            })?;
            ew.bin(b"digest", value.digest())?;
            ew.finish()?;
        }
        for (name, reference) in &self.meta.value_refs {
            rw.key(name)?;
            let mut ew = MapWriter::begin(rw.out, reference.len().saturating_add(48));
            ew.nil(b"digest")?;
            ew.bin(b"ref", reference)?;
            ew.nil(b"version")?;
            ew.finish()?;
        }
        rw.finish()
    }

    fn encode_named_values(&self, w: &mut MapWriter<'_>, values: &Values) -> Option<()> {
        match values {
            Values::None => Some(()),
            Values::All => {
                if self.meta.values.is_empty() {
                    return Some(());
                }
                w.key(b"values")?;
                let mut vw = MapWriter::begin(w.out, self.meta.values.len().saturating_mul(64));
                for (name, value) in &self.meta.values {
                    vw.key(name)?;
                    value_codec::encode_loaded(&value.bytes, vw.out)?;
                }
                vw.finish()
            }
            Values::Names(names) => {
                let mut pairs: Vec<(&[u8], &[u8])> = names
                    .iter()
                    .filter_map(|name| {
                        let value = self.meta.values.get(name)?;
                        Some((name.as_slice(), value.bytes.as_slice()))
                    })
                    .collect();
                if pairs.is_empty() {
                    return Some(());
                }
                pairs.sort_by(|left, right| left.0.cmp(right.0));
                pairs.dedup_by(|left, right| left.0 == right.0);
                w.key(b"values")?;
                let mut vw = MapWriter::begin(w.out, pairs.len().saturating_mul(64));
                for (name, bytes) in pairs {
                    vw.key(name)?;
                    value_codec::encode_loaded(bytes, vw.out)?;
                }
                vw.finish()
            }
        }
    }

    fn encode_lineage(&self, w: &mut MapWriter<'_>) -> Option<()> {
        let record = self.record;
        let meta = self.meta;
        let id = record.id().as_bytes();
        w.bin(b"state", record.state())?;
        if let Some(reference) = &meta.payload_ref {
            w.bin(b"payload_ref", reference)?;
        } else {
            w.value_ref(
                b"payload_ref",
                self.partition,
                'p',
                id,
                record.payload().is_some(),
                meta.payload_version,
            )?;
        }
        w.opt_bin(b"parent_flow_id", meta.parent_flow_id.as_deref())?;
        w.bin(b"root_flow_id", meta.root_flow_id.as_deref().unwrap_or(id))?;
        w.opt_bin(b"correlation_id", meta.correlation_id.as_deref())?;
        w.bin(b"partition_key", self.partition.name())?;
        w.u64(b"retention_ttl_ms", meta.retention_ttl_ms)?;
        if let Some(event) = &meta.rewound_to {
            w.bin(b"rewound_to_event_id", event)?;
        }
        if meta.releases > 0 {
            w.u64(b"releases", meta.releases)?;
        }
        if !meta.indexed_attributes.is_empty() {
            w.key(b"indexed_attributes")?;
            w.out.push(5);
            w.out.extend_from_slice(
                &u32::try_from(meta.indexed_attributes.len())
                    .ok()?
                    .to_be_bytes(),
            );
            for name in &meta.indexed_attributes {
                w.out.push(4);
                w.out
                    .extend_from_slice(&u32::try_from(name.len()).ok()?.to_be_bytes());
                w.out.extend_from_slice(name.as_bytes());
            }
        }
        if let Some(key) = self.indexed_state_meta {
            w.bin(b"indexed_state_meta", key.as_bytes())?;
        }
        match meta.max_active_ms {
            Some(MaxActive::Ms(value)) => w.u64(b"max_active_ms", value)?,
            Some(MaxActive::Infinity) => w.bin(b"max_active_ms", b"infinity")?,
            None => {}
        }
        w.u64(b"history_hot_max_events", meta.history_hot_max_events)?;
        w.u64(b"history_max_events", meta.history_max_events)?;
        w.opt_u64(b"ttl_ms", meta.ttl_ms)
    }

    fn encode_lease(&self, w: &mut MapWriter<'_>) -> Option<()> {
        let record = self.record;
        let lease = record.lease();
        w.u64(b"fencing_token", record.fence().get())?;
        w.opt_bin(b"lease_token", lease.map(|l| l.token.as_bytes()))?;
        w.u64(b"created_at_ms", record.created_at().get())?;
        w.u64(b"updated_at_ms", record.updated_at().get())?;
        w.opt_u64(
            b"next_run_at_ms",
            record.next_run_at().map(TimestampMillis::get),
        )?;
        w.u64(b"lease_deadline_ms", lease.map_or(0, |l| l.deadline.get()))?;
        w.u64(b"attempts", record.attempts())?;
        w.opt_bin(b"run_state", record.run_state())
    }
}

#[cfg(test)]
mod diff_tests;
#[cfg(test)]
mod tests;
