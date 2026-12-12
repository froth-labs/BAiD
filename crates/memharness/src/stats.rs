//! Integer statistics, so tracegen's realised rates and the replay reports are exactly
//! reproducible from their inputs on every platform (G27, G31).
//!
//! Percentiles use the nearest-rank method: the `p`-th percentile of `n` sorted values is the
//! value at rank `ceil(p * n / 100)` (1-based). It always returns one of the values, needs no
//! interpolation and so no floats.

/// The `p`-th percentile (`1..=100`) of `sorted` (ascending), by nearest rank. `None` when
/// `sorted` is empty.
pub fn percentile(sorted: &[u64], p: u64) -> Option<u64> {
    assert!((1..=100).contains(&p), "percentile {p} out of 1..=100");
    debug_assert!(sorted.is_sorted(), "percentile of unsorted values");
    let n = sorted.len() as u64;
    if n == 0 {
        return None;
    }
    let rank = (p * n).div_ceil(100).max(1);
    sorted.get(usize::try_from(rank - 1).ok()?).copied()
}

/// The median by nearest rank (the lower middle value for an even count).
pub fn median(sorted: &[u64]) -> Option<u64> {
    percentile(sorted, 50)
}

/// The mean, rounded down. `None` when empty.
pub fn mean(values: &[u64]) -> Option<u64> {
    let n = values.len() as u128;
    if n == 0 {
        return None;
    }
    let sum: u128 = values.iter().map(|&v| u128::from(v)).sum();
    u64::try_from(sum / n).ok()
}

/// `num / den` in basis points (hundredths of a percent), rounded half up. 0 when `den` is 0.
pub fn basis_points(num: u64, den: u64) -> u64 {
    if den == 0 {
        return 0;
    }
    let (num, den) = (u128::from(num), u128::from(den));
    u64::try_from((num * 10_000 + den / 2) / den).unwrap_or(u64::MAX)
}

/// `num / den` in hundredths, rounded half up (a mean with two decimals). 0 when `den` is 0.
pub fn hundredths(num: u64, den: u64) -> u64 {
    if den == 0 {
        return 0;
    }
    let (num, den) = (u128::from(num), u128::from(den));
    u64::try_from((num * 100 + den / 2) / den).unwrap_or(u64::MAX)
}

/// Basis points as a percentage with two decimals: `1234` -> `"12.34%"`.
pub fn fmt_bp(bp: u64) -> String {
    format!("{}.{:02}%", bp / 100, bp % 100)
}

/// Hundredths as a decimal with two places: `1050` -> `"10.50"`.
pub fn fmt_x100(x: u64) -> String {
    format!("{}.{:02}", x / 100, x % 100)
}

/// Microseconds as milliseconds with one decimal: `12_345` -> `"12.3 ms"` (rounded down).
pub fn fmt_us(us: u64) -> String {
    format!("{}.{} ms", us / 1_000, us % 1_000 / 100)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nearest_rank_on_known_inputs() {
        // The textbook example: 5 values; p30 is rank ceil(1.5) = 2.
        let v = [15, 20, 35, 40, 50];
        assert_eq!(percentile(&v, 5), Some(15));
        assert_eq!(percentile(&v, 30), Some(20));
        assert_eq!(percentile(&v, 40), Some(20));
        assert_eq!(percentile(&v, 50), Some(35));
        assert_eq!(percentile(&v, 100), Some(50));
        let hundred: Vec<u64> = (1..=100).collect();
        assert_eq!(percentile(&hundred, 95), Some(95));
        assert_eq!(percentile(&hundred, 99), Some(99));
        assert_eq!(median(&hundred), Some(50));
        assert_eq!(median(&[7]), Some(7));
        assert_eq!(percentile(&[], 50), None);
        // p99 of ten values is the maximum.
        let ten: Vec<u64> = (1..=10).collect();
        assert_eq!(percentile(&ten, 99), Some(10));
    }

    #[test]
    fn ratios_round_half_up() {
        assert_eq!(basis_points(1, 3), 3_333);
        assert_eq!(basis_points(2, 3), 6_667);
        assert_eq!(basis_points(0, 0), 0);
        assert_eq!(basis_points(5, 5), 10_000);
        assert_eq!(hundredths(21, 2), 1_050);
        assert_eq!(mean(&[1, 2, 4]), Some(2));
        assert_eq!(mean(&[]), None);
        assert_eq!(fmt_bp(1_234), "12.34%");
        assert_eq!(fmt_bp(5), "0.05%");
        assert_eq!(fmt_x100(1_050), "10.50");
        assert_eq!(fmt_us(12_345), "12.3 ms");
        assert_eq!(fmt_us(999), "0.9 ms");
    }
}
