//! Direct FSNP typed-map encoder for [`super::ChildGroup`].

use super::super::super::pages::Pages;
use super::ChildGroup;

fn put_key(out: &mut Vec<u8>, key: &[u8]) -> Option<()> {
    out.extend_from_slice(&u32::try_from(key.len()).ok()?.to_be_bytes());
    out.extend_from_slice(key);
    Some(())
}

fn put_bin_val(out: &mut Vec<u8>, bytes: &[u8]) -> Option<()> {
    out.push(4);
    put_key(out, bytes)
}

fn put_u64_entry(out: &mut Vec<u8>, key: &[u8], val: u64) -> Option<()> {
    put_key(out, key)?;
    out.push(3);
    out.extend_from_slice(&i64::try_from(val).unwrap_or(i64::MAX).to_be_bytes());
    Some(())
}

fn put_text_map(out: &mut Vec<u8>, entries: &Pages<Vec<u8>, Vec<u8>>) -> Option<()> {
    out.push(6);
    out.extend_from_slice(&u32::try_from(entries.len()).ok()?.to_be_bytes());
    for (k, v) in entries {
        put_key(out, k)?;
        put_bin_val(out, v)?;
    }
    Some(())
}

impl ChildGroup {
    /// Encodes the exact FSNP typed-map bytes of [`Self::term`] directly into
    /// `out` without allocating intermediate [`crate::commands::flow::Term`] trees.
    pub fn encode_term_into(&self, out: &mut Vec<u8>) -> Option<()> {
        out.push(6);
        out.extend_from_slice(&10_u32.to_be_bytes());
        put_key(out, b"child_partitions")?;
        put_text_map(out, &self.child_partitions)?;
        put_key(out, b"children")?;
        put_text_map(out, &self.children)?;
        put_key(out, b"exhaust_to")?;
        out.push(6);
        out.extend_from_slice(&2_u32.to_be_bytes());
        put_key(out, b"failure")?;
        put_bin_val(out, &self.failure)?;
        put_key(out, b"success")?;
        put_bin_val(out, &self.success)?;
        put_key(out, b"on_child_failed")?;
        put_bin_val(
            out,
            if self.fail_parent {
                b"fail_parent"
            } else {
                b"ignore"
            },
        )?;
        put_key(out, b"on_parent_closed")?;
        put_bin_val(
            out,
            if self.cancel_children {
                b"cancel_children"
            } else {
                b"abandon_children"
            },
        )?;
        put_key(out, b"request_hash")?;
        put_bin_val(out, &self.request_hash)?;
        put_key(out, b"resolved")?;
        match self.resolved.as_deref() {
            Some(bytes) => put_bin_val(out, bytes)?,
            None => out.push(0),
        }
        put_key(out, b"results")?;
        out.push(6);
        out.extend_from_slice(&u32::try_from(self.results.len()).ok()?.to_be_bytes());
        for (id, (status, result, error)) in &self.results {
            put_key(out, id)?;
            let count = 1_u32
                .saturating_add(u32::from(error.is_some()))
                .saturating_add(u32::from(result.is_some()));
            out.push(6);
            out.extend_from_slice(&count.to_be_bytes());
            if let Some(error) = error {
                put_key(out, b"error_ref")?;
                put_bin_val(out, error)?;
            }
            if let Some(result) = result {
                put_key(out, b"result_ref")?;
                put_bin_val(out, result)?;
            }
            put_key(out, b"status")?;
            put_bin_val(out, status)?;
        }
        let (completed, failed, cancelled) = self.status_counts();
        put_key(out, b"summary")?;
        out.push(6);
        out.extend_from_slice(&4_u32.to_be_bytes());
        put_u64_entry(out, b"cancelled", cancelled)?;
        put_u64_entry(out, b"completed", completed)?;
        put_u64_entry(out, b"failed", failed)?;
        put_u64_entry(
            out,
            b"total",
            u64::try_from(self.children.len()).unwrap_or(u64::MAX),
        )?;
        put_key(out, b"wait")?;
        put_bin_val(out, self.wait.as_str().as_bytes())
    }
}
