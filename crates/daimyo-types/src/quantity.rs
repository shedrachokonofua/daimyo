//! Kubernetes resource quantities (§6.1, §17).
//!
//! An `Agent` or `SandboxClass` writes CPU, memory and workspace sizes as
//! Kubernetes quantity strings (`1`, `100m`, `768Mi`, `2Gi`). Validation
//! compares them by value rather than by text, so `100m` fits under `1` and
//! `768Mi` under `2Gi`.

/// The value a non-negative Kubernetes quantity denotes, or `None` when the
/// text is not one.
///
/// Accepts the suffixes a resource request, limit or volume size may use: the
/// binary ones (`Ki`, `Mi`, `Gi`, `Ti`, `Pi`, `Ei`), the decimal ones (`n`,
/// `u`, `m`, `k`, `M`, `G`, `T`, `P`, `E`) and a decimal exponent (`1e3`,
/// `1E3`). A resource quantity must not be negative, so a sign is refused.
pub fn value(text: &str) -> Option<f64> {
    let text = text.trim();
    let split = text
        .find(|c: char| !(c.is_ascii_digit() || c == '.'))
        .unwrap_or(text.len());
    let (number, suffix) = text.split_at(split);
    let number: f64 = number.parse().ok()?;
    let scale = match suffix {
        "" => 1.0,
        "n" => 1e-9,
        "u" => 1e-6,
        "m" => 1e-3,
        "k" => 1e3,
        "M" => 1e6,
        "G" => 1e9,
        "T" => 1e12,
        "P" => 1e15,
        "E" => 1e18,
        "Ki" => 1024.0,
        "Mi" => 1024.0f64.powi(2),
        "Gi" => 1024.0f64.powi(3),
        "Ti" => 1024.0f64.powi(4),
        "Pi" => 1024.0f64.powi(5),
        "Ei" => 1024.0f64.powi(6),
        exponent => 10f64.powi(
            exponent
                .strip_prefix('e')
                .or_else(|| exponent.strip_prefix('E'))?
                .parse()
                .ok()?,
        ),
    };
    Some(number * scale)
}

#[cfg(test)]
mod tests {
    use super::value;

    #[test]
    fn the_suffixes_a_resource_quantity_uses_parse_by_value() {
        assert_eq!(value("1"), Some(1.0));
        assert_eq!(value("100m"), Some(0.1));
        assert_eq!(value("1500m"), Some(1.5));
        assert_eq!(value("1.5"), Some(1.5));
        assert_eq!(value(".5"), Some(0.5));
        assert_eq!(value("768Mi"), Some(768.0 * 1024.0 * 1024.0));
        assert_eq!(value("2Gi"), Some(2.0 * 1024.0 * 1024.0 * 1024.0));
        assert_eq!(value(" 4Gi "), Some(4.0 * 1024.0 * 1024.0 * 1024.0));
        assert_eq!(value("500M"), Some(500_000_000.0));
        assert_eq!(value("8k"), Some(8_000.0));
        assert_eq!(value("1e3"), Some(1000.0));
        assert_eq!(value("1E3"), Some(1000.0));
        assert_eq!(value("1E"), Some(1e18));
        assert_eq!(value("10n"), Some(10e-9));
    }

    #[test]
    fn text_that_is_not_a_non_negative_quantity_is_refused() {
        for refused in [
            "", " ", "cpu", "Gi", "1Ti2", "1.2.3", "-1", "-100m", "+1", "1 Gi", "1gi", "1K",
            "1mib", "1e", "1eI",
        ] {
            assert_eq!(value(refused), None, "{refused:?} must be refused");
        }
    }
}
