//! Token counting shared by the packer and the benchmark harness (G33).
//!
//! Both must count identically, or a benchmark's "tokens per task" would not be what BAiD
//! packs. Exact tiktoken counts replace this estimate in plan T29, for both at once.

/// Rough token count of `text`: about four bytes of English per token, rounded up, and at
/// least 1 (an empty item still costs a slot in the packed context).
pub fn estimate_tokens(text: &str) -> u32 {
    u32::try_from(text.len().div_ceil(4))
        .unwrap_or(u32::MAX)
        .max(1)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn four_bytes_per_token_rounded_up_at_least_one() {
        assert_eq!(estimate_tokens(""), 1);
        assert_eq!(estimate_tokens("a"), 1);
        assert_eq!(estimate_tokens("abcd"), 1);
        assert_eq!(estimate_tokens("abcde"), 2);
        assert_eq!(estimate_tokens(&"x".repeat(400)), 100);
        // Bytes, not characters: "é" is two bytes.
        assert_eq!(estimate_tokens("ééé"), 2);
    }
}
