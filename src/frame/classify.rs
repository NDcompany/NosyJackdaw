//! TOML rule loading and host classification for Common Crawl frames.

use std::collections::HashSet;
use std::fs;
use std::path::Path;

use regex::{Regex, RegexSet};
use serde::Deserialize;

use super::FrameError;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RulesFile {
    #[serde(default)]
    filter: FilterConfig,
    #[serde(default)]
    rule: Vec<RuleConfig>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct FilterConfig {
    tlds: Option<Vec<String>>,
    #[serde(default = "default_min_labels")]
    min_labels: usize,
    #[serde(default)]
    exclude: Vec<String>,
}

impl Default for FilterConfig {
    fn default() -> Self {
        Self {
            tlds: None,
            min_labels: default_min_labels(),
            exclude: Vec::new(),
        }
    }
}

fn default_min_labels() -> usize {
    2
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RuleConfig {
    label: String,
    patterns: Vec<String>,
}

struct CompiledRule {
    label: String,
    patterns: RegexSet,
}

/// Compiled filter and labeling rules for classifying normalized hosts.
pub struct Rules {
    tlds: Option<HashSet<String>>,
    min_labels: usize,
    exclude: RegexSet,
    rules: Vec<CompiledRule>,
}

impl Rules {
    /// Load and compile rules from a TOML file.
    pub fn load(path: impl AsRef<Path>) -> Result<Self, FrameError> {
        let content = fs::read_to_string(path)?;
        Self::from_toml(&content)
    }

    /// Parse and compile rules from a TOML string.
    pub fn from_toml(input: &str) -> Result<Self, FrameError> {
        let parsed: RulesFile =
            toml::from_str(input).map_err(|e| FrameError::Rules(format!("invalid TOML: {e}")))?;

        let exclude = compile_regex_set(&parsed.filter.exclude, "filter.exclude")?;

        let tlds = parsed
            .filter
            .tlds
            .map(|list| list.into_iter().map(|t| t.to_lowercase()).collect());

        let mut rules = Vec::with_capacity(parsed.rule.len());
        for r in parsed.rule {
            let ctx = format!("rule '{}'", r.label);
            let patterns = compile_regex_set(&r.patterns, &ctx)?;
            rules.push(CompiledRule {
                label: r.label,
                patterns,
            });
        }

        Ok(Self {
            tlds,
            min_labels: parsed.filter.min_labels,
            exclude,
            rules,
        })
    }

    /// Classify a normalized host: `None` means rejected, `Some(label)` means kept.
    pub fn classify(&self, host: &str) -> Option<Option<String>> {
        if host.split('.').count() < self.min_labels {
            return None;
        }

        if let Some(ref allowed_tlds) = self.tlds {
            let tld = host.rsplit('.').next()?;
            if !allowed_tlds.contains(tld) {
                return None;
            }
        }

        if self.exclude.is_match(host) {
            return None;
        }

        if self.rules.is_empty() {
            return Some(None);
        }

        for rule in &self.rules {
            if rule.patterns.is_match(host) {
                return Some(Some(rule.label.clone()));
            }
        }

        None
    }
}

fn compile_regex_set(patterns: &[String], context: &str) -> Result<RegexSet, FrameError> {
    RegexSet::new(patterns).map_err(|err| {
        for pat in patterns {
            if let Err(pat_err) = Regex::new(pat) {
                return FrameError::Rules(format!("invalid regex '{pat}' in {context}: {pat_err}"));
            }
        }
        FrameError::Rules(format!("invalid regex set in {context}: {err}"))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bad_regex_names_offending_pattern() {
        let toml = r#"
[[rule]]
label = "broken"
patterns = ["good", "[unclosed"]
"#;
        let err = match Rules::from_toml(toml) {
            Ok(_) => panic!("expected bad regex to fail"),
            Err(e) => e,
        };
        let msg = err.to_string();
        assert!(msg.contains("[unclosed"), "unexpected error: {msg}");
    }

    #[test]
    fn unknown_field_in_rules_is_rejected() {
        let toml = r#"
[filter]
unknown_key = 123
"#;
        let err = match Rules::from_toml(toml) {
            Ok(_) => panic!("expected unknown field to fail"),
            Err(e) => e,
        };
        assert!(matches!(err, FrameError::Rules(_)));
    }

    #[test]
    fn first_matching_rule_wins_and_empty_rules_keep_all_filtered() {
        let toml = r#"
[filter]
tlds = ["in", "com"]
min_labels = 2
exclude = ["^cdn\\.", "\\.blogspot\\."]

[[rule]]
label = "restaurant"
patterns = ["restaurant", "cafe"]

[[rule]]
label = "food"
patterns = ["cafe", "bakery"]
"#;
        let rules = Rules::from_toml(toml).unwrap();
        assert_eq!(
            rules.classify("mycafe.in"),
            Some(Some("restaurant".to_string()))
        );
        assert_eq!(
            rules.classify("mybakery.com"),
            Some(Some("food".to_string()))
        );
        assert_eq!(rules.classify("cdn.mycafe.com"), None);
        assert_eq!(rules.classify("mycafe.blogspot.com"), None);
        assert_eq!(rules.classify("mycafe.org"), None);
        assert_eq!(rules.classify("unrelated.com"), None);

        let filter_only = Rules::from_toml("[filter]\ntlds = [\"in\"]\n").unwrap();
        assert_eq!(filter_only.classify("example.in"), Some(None));
        assert_eq!(filter_only.classify("example.com"), None);
    }
}
