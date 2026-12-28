//! Staged parts are committed or removed whole, and collected once unheld.

#[cfg(test)]
mod suite {
    use std::path::Path;
    use std::sync::atomic::AtomicU64;

    use super::super::*;

    static NEXT: AtomicU64 = AtomicU64::new(0);

    /// Two staged parts in a new directory, the second's final name taken
    /// by a directory that is not empty (its rename fails).
    fn staged_pair() -> io::Result<(Parts, PathBuf, Vec<StagedPart>)> {
        let directory = std::env::temp_dir().join(format!(
            "wf-sink-commit-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let parts = Parts::open(directory.clone())?;
        let staged = vec![parts.stage(b"one")?, parts.stage(b"two")?];
        let second = staged.get(1).map_or(0, |part| part.id);
        fs::create_dir_all(directory.join(format!("{second:020}.part")).join("x"))?;
        Ok((parts, directory, staged))
    }

    fn temps(directory: &Path) -> io::Result<usize> {
        let mut count = 0;
        for entry in fs::read_dir(directory)? {
            count += usize::from(entry?.file_name().to_string_lossy().ends_with(".part.tmp"));
        }
        Ok(count)
    }

    #[test]
    fn a_commit_that_fails_removes_the_temp_files_it_did_not_rename() -> io::Result<()> {
        let (parts, directory, staged) = staged_pair()?;
        assert!(
            parts
                .commit_staged(staged, &AtomicBool::new(false))
                .is_err()
        );
        assert_eq!(temps(&directory)?, 0);
        Ok(())
    }

    /// A closed store's temp files are left to the store opened next.
    #[test]
    fn a_commit_that_finds_the_store_closed_leaves_its_temp_files() -> io::Result<()> {
        let (parts, directory, staged) = staged_pair()?;
        assert!(parts.commit_staged(staged, &AtomicBool::new(true)).is_err());
        assert_eq!(temps(&directory)?, 2);
        drop(fs::remove_dir_all(&directory));
        Ok(())
    }

    /// `begin_gc` prevents collection from deleting a part that was pinned
    /// when the scan began (even if released before `collect`) or a part
    /// created and released after the scan began.
    #[test]
    fn begin_gc_protects_parts_created_or_released_after_scan_begins() -> io::Result<()> {
        use std::collections::HashSet;

        let directory = std::env::temp_dir().join(format!(
            "wf-parts-gc-watermark-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let parts = Parts::open(directory.clone())?;
        let open_flag = AtomicBool::new(false);

        let dead = parts.stage(b"dead")?;
        let dead_id = dead.id;
        parts.commit_staged(vec![dead], &open_flag)?;
        parts.release(&[dead_id]);

        let pinned = parts.stage(b"pinned")?;
        let pinned_id = pinned.id;
        parts.commit_staged(vec![pinned], &open_flag)?;

        let (gc, watermark, pinned_before) = parts.begin_gc();

        // Simulate concurrent release of `pinned` and creation + release of a
        // new part while snapshot files are being scanned.
        parts.release(&[pinned_id]);
        let fresh = parts.stage(b"fresh")?;
        let fresh_id = fresh.id;
        parts.commit_staged(vec![fresh], &open_flag)?;
        parts.release(&[fresh_id]);

        let empty = HashSet::new();
        parts.collect(watermark, &pinned_before, &empty)?;
        drop(gc);
        assert_eq!(parts.length(dead_id)?, None, "unheld dead part collected");
        assert_eq!(
            parts.length(pinned_id)?,
            Some(6),
            "part pinned at scan start must survive"
        );
        assert_eq!(
            parts.length(fresh_id)?,
            Some(5),
            "part created after watermark must survive"
        );

        // On the next cycle with neither held nor referenced, both are collected.
        let (next_gc, next_watermark, next_pinned) = parts.begin_gc();
        parts.collect(next_watermark, &next_pinned, &empty)?;
        drop(next_gc);
        assert_eq!(parts.length(pinned_id)?, None);
        assert_eq!(parts.length(fresh_id)?, None);

        drop(fs::remove_dir_all(&directory));
        Ok(())
    }

    /// An older part (`id < watermark`) held via `Parts::hold` (e.g.
    /// `Sink::reuse`) and released between `begin_gc` and `collect` must
    /// survive that GC cycle and become collectible on the next cycle.
    #[test]
    fn begin_gc_protects_older_part_reused_and_released_during_scan() -> io::Result<()> {
        use std::collections::HashSet;

        let directory = std::env::temp_dir().join(format!(
            "wf-parts-gc-reuse-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let parts = Parts::open(directory.clone())?;
        let open_flag = AtomicBool::new(false);

        let reused = parts.stage(b"reused")?;
        let reused_id = reused.id;
        parts.commit_staged(vec![reused], &open_flag)?;
        parts.release(&[reused_id]);

        let dead = parts.stage(b"dead")?;
        let dead_id = dead.id;
        parts.commit_staged(vec![dead], &open_flag)?;
        parts.release(&[dead_id]);

        let (gc, watermark, pinned_before) = parts.begin_gc();
        assert!(reused_id < watermark);
        assert!(!pinned_before.contains(&reused_id));

        parts.hold(&[reused_id]);
        parts.release(&[reused_id]);

        let empty = HashSet::new();
        parts.collect(watermark, &pinned_before, &empty)?;
        drop(gc);
        assert_eq!(parts.length(dead_id)?, None);
        assert_eq!(parts.length(reused_id)?, Some(6));

        let (next_gc, next_watermark, next_pinned) = parts.begin_gc();
        parts.collect(next_watermark, &next_pinned, &empty)?;
        drop(next_gc);
        assert_eq!(parts.length(reused_id)?, None);

        drop(fs::remove_dir_all(&directory));
        Ok(())
    }
}
