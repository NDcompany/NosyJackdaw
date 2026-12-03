//! Thermal sensor reading for machine-safety scheduling.

use std::fs;
use std::path::PathBuf;

/// Source of the current maximum machine temperature in degrees Celsius.
pub trait Thermal {
    /// Return the highest known temperature in degrees Celsius, or `None` if unknown.
    fn max_temp_c(&self) -> Option<f64>;
}

/// Reads Linux sysfs `thermal_zone*/temp` files under a root directory.
#[derive(Debug, Clone)]
pub struct SysfsThermal {
    /// Root directory containing `thermal_zone*` subdirectories.
    pub root: PathBuf,
}

impl Default for SysfsThermal {
    fn default() -> Self {
        Self {
            root: PathBuf::from("/sys/class/thermal"),
        }
    }
}

impl SysfsThermal {
    /// Create a sysfs thermal reader rooted at `root`.
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self { root: root.into() }
    }
}

impl Thermal for SysfsThermal {
    fn max_temp_c(&self) -> Option<f64> {
        let entries = fs::read_dir(&self.root).ok()?;
        let mut max_c: Option<f64> = None;

        for entry in entries.flatten() {
            let name = entry.file_name();
            let Some(name_str) = name.to_str() else {
                continue;
            };
            if !name_str.starts_with("thermal_zone") {
                continue;
            }
            let temp_path = entry.path().join("temp");
            let Ok(raw) = fs::read_to_string(&temp_path) else {
                continue;
            };
            let Ok(millidegrees) = raw.trim().parse::<i64>() else {
                continue;
            };
            let temp_c = millidegrees as f64 / 1000.0;
            max_c = Some(match max_c {
                Some(prev) => prev.max(temp_c),
                None => temp_c,
            });
        }

        max_c
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[test]
    fn sysfs_thermal_reads_highest_and_skips_unreadable() {
        let dir = TempDir::new().unwrap();
        let z0 = dir.path().join("thermal_zone0");
        let z1 = dir.path().join("thermal_zone1");
        let z2 = dir.path().join("thermal_zone2");
        let other = dir.path().join("cooling_device0");

        fs::create_dir_all(&z0).unwrap();
        fs::create_dir_all(&z1).unwrap();
        fs::create_dir_all(z2.join("temp")).unwrap();
        fs::create_dir_all(&other).unwrap();

        fs::write(z0.join("temp"), "62500\n").unwrap();
        fs::write(z1.join("temp"), "78250\n").unwrap();
        fs::write(other.join("temp"), "99000\n").unwrap();

        let thermal = SysfsThermal::new(dir.path());
        assert_eq!(thermal.max_temp_c(), Some(78.25));
    }

    #[test]
    fn sysfs_thermal_missing_root_returns_none() {
        let dir = TempDir::new().unwrap();
        let thermal = SysfsThermal::new(dir.path().join("nonexistent"));
        assert_eq!(thermal.max_temp_c(), None);
    }
}
