//! High-throughput batch text/diff normalization and Kahn DAG validator.
//!
//! The pure-Rust core compiles and runs unit tests with zero external crates:
//! ```bash
//! cargo test
//! ```
//! Enable the optional PyO3 Python bindings with `maturin`:
//! ```bash
//! maturin develop --release
//! ```

use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap, HashSet};

/// Normalize text for stable diffing and workflow downstream ingestion.
///
/// - Converts CRLF / CR to LF
/// - Strips zero-width format characters (`\u{200b}`, `\u{200c}`, `\u{200d}`, `\u{feff}`)
/// - Collapses consecutive horizontal whitespace and drops empty lines
pub fn normalize_text_core(input: &str) -> String {
    let normalized_nl = input.replace("\r\n", "\n").replace('\r', "\n");
    let mut out_lines: Vec<String> = Vec::new();
    for raw_line in normalized_nl.split('\n') {
        let mut line = String::with_capacity(raw_line.len());
        let mut prev_space = false;
        for ch in raw_line.chars() {
            if matches!(ch, '\u{200b}' | '\u{200c}' | '\u{200d}' | '\u{feff}') {
                continue;
            }
            if ch == ' ' || ch == '\t' {
                if !prev_space && !line.is_empty() {
                    line.push(' ');
                }
                prev_space = true;
            } else {
                line.push(ch);
                prev_space = false;
            }
        }
        let trimmed = line.trim_end().to_string();
        if !trimmed.is_empty() {
            out_lines.push(trimmed);
        }
    }
    out_lines.join("\n")
}

/// FNV-1a 64-bit hash used for dependency-free line deduplication & diff counts.
pub fn fnv1a_64(text: &str) -> u64 {
    let mut hash: u64 = 0xcbf29ce484222325;
    for byte in text.as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    hash
}

/// Summary metrics for normalized line-level incremental diffs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiffSummary {
    pub added: usize,
    pub removed: usize,
    pub unchanged: usize,
    pub before_unique: usize,
    pub after_unique: usize,
}

/// Compute normalized set-based line diff statistics between two texts.
pub fn diff_summary_core(before: &str, after: &str) -> DiffSummary {
    let norm_before = normalize_text_core(before);
    let norm_after = normalize_text_core(after);
    let set_before: HashSet<u64> = norm_before.lines().map(fnv1a_64).collect();
    let set_after: HashSet<u64> = norm_after.lines().map(fnv1a_64).collect();

    let unchanged = set_before.intersection(&set_after).count();
    let removed = set_before.difference(&set_after).count();
    let added = set_after.difference(&set_before).count();

    DiffSummary {
        added,
        removed,
        unchanged,
        before_unique: set_before.len(),
        after_unique: set_after.len(),
    }
}

/// Deterministic Kahn topological sort matching `agentflow.dag_engine.validate_and_sort_dag`.
pub fn validate_dag_core(nodes: &[(String, Vec<String>)]) -> Result<Vec<String>, String> {
    if nodes.is_empty() {
        return Err("workflow nodes must be non-empty".to_string());
    }

    let mut known: HashSet<&str> = HashSet::with_capacity(nodes.len());
    for (id, _) in nodes {
        if id.trim().is_empty() {
            return Err("node id must be non-empty".to_string());
        }
        if !known.insert(id.as_str()) {
            return Err(format!("duplicate node id: '{id}'"));
        }
    }

    let mut in_degree: HashMap<&str, usize> =
        known.iter().map(|&id| (id, 0usize)).collect();
    let mut adjacency: HashMap<&str, Vec<&str>> =
        known.iter().map(|&id| (id, Vec::new())).collect();

    for (id, deps) in nodes {
        let mut seen_deps: HashSet<&str> = HashSet::new();
        for dep in deps {
            if dep == id {
                return Err(format!("cycle detected: self-loop on node '{id}'"));
            }
            if !known.contains(dep.as_str()) {
                return Err(format!("node '{id}' depends on unknown node '{dep}'"));
            }
            if !seen_deps.insert(dep.as_str()) {
                continue;
            }
            adjacency
                .get_mut(dep.as_str())
                .expect("checked known")
                .push(id.as_str());
            *in_degree.get_mut(id.as_str()).expect("checked known") += 1;
        }
    }

    let mut heap: BinaryHeap<Reverse<&str>> = BinaryHeap::new();
    for (&id, &deg) in &in_degree {
        if deg == 0 {
            heap.push(Reverse(id));
        }
    }

    let mut order: Vec<String> = Vec::with_capacity(nodes.len());
    while let Some(Reverse(current)) = heap.pop() {
        order.push(current.to_string());
        if let Some(children) = adjacency.get(current) {
            for &child in children {
                let deg = in_degree.get_mut(child).expect("checked known");
                *deg -= 1;
                if *deg == 0 {
                    heap.push(Reverse(child));
                }
            }
        }
    }

    if order.len() != nodes.len() {
        let mut cycled: Vec<&str> = in_degree
            .iter()
            .filter_map(|(&id, &deg)| if deg > 0 { Some(id) } else { None })
            .collect();
        cycled.sort_unstable();
        return Err(format!(
            "cycle detected involving nodes: {}",
            cycled.join(", ")
        ));
    }

    Ok(order)
}

#[cfg(feature = "python")]
mod py_bindings {
    use super::*;
    use pyo3::exceptions::PyValueError;
    use pyo3::prelude::*;
    use pyo3::types::PyDict;

    #[pyfunction]
    fn normalize_text(input: &str) -> String {
        normalize_text_core(input)
    }

    #[pyfunction]
    fn batch_normalize_texts(inputs: Vec<String>) -> Vec<String> {
        inputs.iter().map(|s| normalize_text_core(s)).collect()
    }

    #[pyfunction]
    fn diff_summary<'py>(py: Python<'py>, before: &str, after: &str) -> PyResult<Bound<'py, PyDict>> {
        let stats = diff_summary_core(before, after);
        let dict = PyDict::new_bound(py);
        dict.set_item("added", stats.added)?;
        dict.set_item("removed", stats.removed)?;
        dict.set_item("unchanged", stats.unchanged)?;
        dict.set_item("before_unique", stats.before_unique)?;
        dict.set_item("after_unique", stats.after_unique)?;
        Ok(dict)
    }

    #[pyfunction]
    fn validate_dag(nodes: Vec<(String, Vec<String>)>) -> PyResult<Vec<String>> {
        validate_dag_core(&nodes).map_err(PyValueError::new_err)
    }

    #[pymodule]
    fn agent_flow_rs(m: &Bound<'_, PyModule>) -> PyResult<()> {
        m.add_function(wrap_pyfunction!(normalize_text, m)?)?;
        m.add_function(wrap_pyfunction!(batch_normalize_texts, m)?)?;
        m.add_function(wrap_pyfunction!(diff_summary, m)?)?;
        m.add_function(wrap_pyfunction!(validate_dag, m)?)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_normalize_text_strips_noise() {
        let raw = "  Hello\t\tWorld\u{200b}  \r\n\r\n   中文   测试\r\n";
        assert_eq!(normalize_text_core(raw), "Hello World\n中文 测试");
    }

    #[test]
    fn test_diff_summary_dedupes_and_counts() {
        let before = "line a\r\nline b\nline a\n";
        let after = "line b\nline c\nline d\n";
        let stats = diff_summary_core(before, after);
        assert_eq!(stats.before_unique, 2);
        assert_eq!(stats.after_unique, 3);
        assert_eq!(stats.unchanged, 1);
        assert_eq!(stats.removed, 1);
        assert_eq!(stats.added, 2);
    }

    #[test]
    fn test_validate_dag_deterministic_order() {
        let nodes = vec![
            ("c".to_string(), vec!["a".to_string(), "b".to_string()]),
            ("b".to_string(), vec![]),
            ("a".to_string(), vec![]),
            ("d".to_string(), vec!["c".to_string()]),
        ];
        let order = validate_dag_core(&nodes).expect("valid DAG");
        assert_eq!(order, vec!["a", "b", "c", "d"]);
    }

    #[test]
    fn test_validate_dag_rejects_cycle() {
        let nodes = vec![
            ("a".to_string(), vec!["c".to_string()]),
            ("b".to_string(), vec!["a".to_string()]),
            ("c".to_string(), vec!["b".to_string()]),
        ];
        let err = validate_dag_core(&nodes).expect_err("must reject cycle");
        assert!(err.contains("cycle detected"));
    }

    #[test]
    fn test_validate_dag_rejects_unknown_dep() {
        let nodes = vec![("a".to_string(), vec!["missing".to_string()])];
        let err = validate_dag_core(&nodes).expect_err("must reject missing dep");
        assert!(err.contains("unknown node"));
    }
}
