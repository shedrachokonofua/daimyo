//! Line merge of two edits of one memory document (§11c.3).
//!
//! A session's copy of a document can start from an older version than the
//! store holds when it syncs back: another session, an API write or an
//! approved dream wrote meanwhile. Replacing the store's version with the
//! session's would undo that write. [`merge`] keeps both: every change either
//! side made to a stretch of lines the other left alone is applied, and where
//! both changed the same stretch the store's lines come first and the
//! session's lines it does not already have follow. Nothing either side wrote
//! is dropped, so a later consolidation can resolve what the union repeats.

use similar::{Algorithm, DiffTag, capture_diff_slices};

/// One side's change to the base: `base[start..end]` becomes `lines`.
struct Hunk<'a> {
    start: usize,
    end: usize,
    lines: Vec<&'a str>,
}

/// The changes that turn `base` into `other`, in base order.
fn hunks<'a>(base: &[&'a str], other: &[&'a str]) -> Vec<Hunk<'a>> {
    let mut out: Vec<Hunk<'a>> = Vec::new();
    for op in capture_diff_slices(Algorithm::Myers, base, other) {
        if op.tag() == DiffTag::Equal {
            continue;
        }
        let (old, new) = (op.old_range(), op.new_range());
        // A delete followed by an insert at the same place is one replacement.
        if let Some(last) = out.last_mut()
            && last.end == old.start
        {
            last.end = old.end;
            last.lines.extend_from_slice(&other[new]);
            continue;
        }
        out.push(Hunk {
            start: old.start,
            end: old.end,
            lines: other[new].to_vec(),
        });
    }
    out
}

/// Whether `hunk` changes the stretch `base[start..end]` or competes with it:
/// it starts inside it, or an insertion meets it at its end, or the stretch is
/// itself an insertion point where `hunk` starts. Edits to neighbouring lines
/// do not compete.
fn touches(hunk: &Hunk<'_>, start: usize, end: usize) -> bool {
    hunk.start < end || (hunk.start == end && (hunk.start == hunk.end || start == end))
}

/// `base[start..end]` with the hunks inside it applied.
fn apply<'a>(base: &[&'a str], start: usize, end: usize, hunks: &[&Hunk<'a>]) -> Vec<&'a str> {
    let mut out = Vec::new();
    let mut at = start;
    for hunk in hunks {
        out.extend_from_slice(&base[at..hunk.start]);
        out.extend_from_slice(&hunk.lines);
        at = hunk.end;
    }
    out.extend_from_slice(&base[at..end]);
    out
}

/// Splits a body into lines that each keep their trailing newline.
fn lines(text: &str) -> Vec<&str> {
    text.split_inclusive('\n').collect()
}

/// Joins lines, giving any line that lacks one a newline before another follows.
fn join(lines: &[&str]) -> String {
    let mut out = String::new();
    for line in lines {
        if !out.is_empty() && !out.ends_with('\n') {
            out.push('\n');
        }
        out.push_str(line);
    }
    out
}

/// Merges `ours` into `theirs`, both edits of `base` (§11c.3).
///
/// `base` is the version the session's copy started from (empty for a
/// document both created), `theirs` the store's current version and `ours`
/// the session's copy.
pub fn merge(base: &str, theirs: &str, ours: &str) -> String {
    if theirs == ours || ours == base {
        return theirs.to_owned();
    }
    if theirs == base {
        return ours.to_owned();
    }
    let base_lines = lines(base);
    let their_lines = lines(theirs);
    let our_lines = lines(ours);
    let their_hunks = hunks(&base_lines, &their_lines);
    let our_hunks = hunks(&base_lines, &our_lines);

    let mut out: Vec<&str> = Vec::new();
    let mut at = 0;
    let (mut t, mut o) = (0, 0);
    while t < their_hunks.len() || o < our_hunks.len() {
        // The next stretch either side changed, grown until no hunk of the
        // other side touches it: two hunks that overlap or meet conflict.
        let first_theirs = o >= our_hunks.len()
            || (t < their_hunks.len() && their_hunks[t].start <= our_hunks[o].start);
        let (mut start, mut end) = if first_theirs {
            (their_hunks[t].start, their_hunks[t].end)
        } else {
            (our_hunks[o].start, our_hunks[o].end)
        };
        let (mut t_end, mut o_end) = (t, o);
        loop {
            let mut grew = false;
            while t_end < their_hunks.len() && touches(&their_hunks[t_end], start, end) {
                if their_hunks[t_end].start < start {
                    start = their_hunks[t_end].start;
                }
                end = end.max(their_hunks[t_end].end);
                t_end += 1;
                grew = true;
            }
            while o_end < our_hunks.len() && touches(&our_hunks[o_end], start, end) {
                if our_hunks[o_end].start < start {
                    start = our_hunks[o_end].start;
                }
                end = end.max(our_hunks[o_end].end);
                o_end += 1;
                grew = true;
            }
            if !grew {
                break;
            }
        }
        out.extend_from_slice(&base_lines[at..start]);
        let theirs_part: Vec<&Hunk> = their_hunks[t..t_end].iter().collect();
        let ours_part: Vec<&Hunk> = our_hunks[o..o_end].iter().collect();
        match (theirs_part.is_empty(), ours_part.is_empty()) {
            (false, true) => out.extend(apply(&base_lines, start, end, &theirs_part)),
            (true, false) => out.extend(apply(&base_lines, start, end, &ours_part)),
            _ => {
                let their_version = apply(&base_lines, start, end, &theirs_part);
                let our_version = apply(&base_lines, start, end, &ours_part);
                let kept: Vec<&str> = our_version
                    .iter()
                    .copied()
                    .filter(|line| {
                        !their_version
                            .iter()
                            .any(|theirs| theirs.trim_end() == line.trim_end())
                    })
                    .collect();
                out.extend(their_version);
                out.extend(kept);
            }
        }
        at = end;
        t = t_end;
        o = o_end;
    }
    out.extend_from_slice(&base_lines[at..]);
    join(&out)
}

#[cfg(test)]
mod tests {
    use super::merge;

    #[test]
    fn edits_to_different_lines_both_land() {
        let base = "# Health\n- Labs: 2024 values from a sample report\n- Dental: cancelled\n";
        // The store dropped the sample's values; the session, still holding
        // the old copy, recorded the dental visit.
        let theirs = "# Health\n- Labs: none of his recorded yet\n- Dental: cancelled\n";
        let ours =
            "# Health\n- Labs: 2024 values from a sample report\n- Dental: cleaned 2026-11-20\n";
        assert_eq!(
            merge(base, theirs, ours),
            "# Health\n- Labs: none of his recorded yet\n- Dental: cleaned 2026-11-20\n"
        );
    }

    #[test]
    fn a_line_both_changed_keeps_both_versions_store_first() {
        let base = "- Mounjaro: planned\n";
        let theirs = "- Mounjaro: started 2026-11-07\n";
        let ours = "- Mounjaro: approved\n";
        assert_eq!(
            merge(base, theirs, ours),
            "- Mounjaro: started 2026-11-07\n- Mounjaro: approved\n"
        );
    }

    #[test]
    fn the_same_change_on_both_sides_appears_once() {
        let base = "a\nb\n";
        let edited = "a\nc\n";
        assert_eq!(merge(base, edited, edited), edited);
        assert_eq!(merge(base, "a\nc\nd\n", "a\nc\n"), "a\nc\nd\n");
    }

    #[test]
    fn one_side_unchanged_takes_the_other() {
        assert_eq!(merge("a\n", "a\nb\n", "a\n"), "a\nb\n");
        assert_eq!(merge("a\n", "a\n", "a\nc\n"), "a\nc\n");
    }

    #[test]
    fn two_new_documents_of_one_path_are_joined() {
        assert_eq!(
            merge("", "# Plans\n- Japan\n", "# Plans\n- Seoul"),
            "# Plans\n- Japan\n- Seoul"
        );
    }

    #[test]
    fn a_deleted_line_and_an_added_line_elsewhere_both_apply() {
        let base = "1\n2\n3\n4\n5\n";
        assert_eq!(
            merge(base, "1\n3\n4\n5\n", "1\n2\n3\n4\n5\n6\n"),
            "1\n3\n4\n5\n6\n"
        );
    }
}
