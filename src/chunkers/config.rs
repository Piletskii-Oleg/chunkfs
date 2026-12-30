//! Chunk size limits shared by chunkers.
use std::fmt;

use serde::{Deserialize, Serialize};

use super::SizeParams;

/// Chunk size limits in bytes: minimum, target average and maximum, with `0 < min <= avg <= max`.
///
/// The bounds are checked on construction and on deserialization, so every value is valid.
///
/// A new chunker whose only parameters are these sizes takes a `ChunkerConfig` directly; existing
/// ones take [`SizeParams`], built with `SizeParams::from(config)`. A chunker with parameters of
/// its own keeps the sizes in a `sizes: ChunkerConfig` field of its config, and that config
/// validates only the chunker's own fields, as [`QuickCdcConfig`](super::QuickCdcConfig) does.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "Sizes")]
pub struct ChunkerConfig {
    min: usize,
    avg: usize,
    max: usize,
}

/// Sizes as read, before validation. Formats that store struct names see `ChunkerConfig`, the name
/// it is written under.
#[derive(Deserialize)]
#[serde(rename = "ChunkerConfig", deny_unknown_fields)]
struct Sizes {
    min: usize,
    avg: usize,
    max: usize,
}

impl TryFrom<Sizes> for ChunkerConfig {
    type Error = ChunkerConfigError;

    fn try_from(sizes: Sizes) -> Result<Self, Self::Error> {
        Self::new(sizes.min, sizes.avg, sizes.max)
    }
}

impl ChunkerConfig {
    /// Checks the bounds in the order `min > 0`, `min <= avg`, `avg <= max`.
    ///
    /// # Errors
    ///
    /// The first violated bound.
    pub fn new(min: usize, avg: usize, max: usize) -> Result<Self, ChunkerConfigError> {
        if min == 0 {
            Err(ChunkerConfigError::ZeroMin)
        } else if min > avg {
            Err(ChunkerConfigError::MinAboveAvg { min, avg })
        } else if avg > max {
            Err(ChunkerConfigError::AvgAboveMax { avg, max })
        } else {
            Ok(Self { min, avg, max })
        }
    }

    pub fn min(&self) -> usize {
        self.min
    }

    pub fn avg(&self) -> usize {
        self.avg
    }

    pub fn max(&self) -> usize {
        self.max
    }
}

impl From<ChunkerConfig> for SizeParams {
    fn from(config: ChunkerConfig) -> Self {
        SizeParams {
            min: config.min,
            avg: config.avg,
            max: config.max,
        }
    }
}

impl TryFrom<SizeParams> for ChunkerConfig {
    type Error = ChunkerConfigError;

    fn try_from(params: SizeParams) -> Result<Self, Self::Error> {
        Self::new(params.min, params.avg, params.max)
    }
}

/// A violated bound of [`ChunkerConfig`], with the sizes in bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ChunkerConfigError {
    ZeroMin,
    MinAboveAvg { min: usize, avg: usize },
    AvgAboveMax { avg: usize, max: usize },
}

impl fmt::Display for ChunkerConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ZeroMin => f.write_str("min must be greater than 0"),
            Self::MinAboveAvg { min, avg } => write!(f, "min {min} > avg {avg}"),
            Self::AvgAboveMax { avg, max } => write!(f, "avg {avg} > max {max}"),
        }
    }
}

impl std::error::Error for ChunkerConfigError {}

#[cfg(test)]
mod tests {
    use super::ChunkerConfigError::{AvgAboveMax, MinAboveAvg, ZeroMin};
    use super::*;

    fn config() -> ChunkerConfig {
        ChunkerConfig::new(2048, 8192, 65536).unwrap()
    }

    #[test]
    fn accepts_ordered_sizes_including_equal_bounds() {
        for (min, avg, max) in [
            (2048, 8192, 65536),
            (1, 1, 1),
            (4096, 4096, 65536),
            (2048, 65536, 65536),
        ] {
            let config = ChunkerConfig::new(min, avg, max).unwrap();
            assert_eq!((config.min(), config.avg(), config.max()), (min, avg, max));
        }
    }

    #[test]
    fn rejects_the_first_violated_bound_with_its_sizes() {
        for ((min, avg, max), error) in [
            ((0, 0, 0), ZeroMin),
            ((0, 8192, 65536), ZeroMin),
            (
                (8192, 4096, 16384),
                MinAboveAvg {
                    min: 8192,
                    avg: 4096,
                },
            ),
            (
                (2048, 65536, 8192),
                AvgAboveMax {
                    avg: 65536,
                    max: 8192,
                },
            ),
        ] {
            assert_eq!(ChunkerConfig::new(min, avg, max), Err(error));
        }
    }

    #[test]
    fn errors_name_the_violated_bound() {
        assert_eq!(ZeroMin.to_string(), "min must be greater than 0");
        let min_above_avg = MinAboveAvg {
            min: 8192,
            avg: 4096,
        };
        assert_eq!(min_above_avg.to_string(), "min 8192 > avg 4096");
        let avg_above_max = AvgAboveMax {
            avg: 65536,
            max: 8192,
        };
        assert_eq!(avg_above_max.to_string(), "avg 65536 > max 8192");
    }

    #[test]
    fn converts_to_size_params_and_back() {
        let params = SizeParams::from(config());
        let expected = SizeParams {
            min: 2048,
            avg: 8192,
            max: 65536,
        };
        assert_eq!(params, expected);
        assert_eq!(ChunkerConfig::try_from(params), Ok(config()));
    }

    #[test]
    fn rejects_invalid_size_params() {
        let zero = SizeParams {
            min: 0,
            avg: 0,
            max: 0,
        };
        assert_eq!(ChunkerConfig::try_from(zero), Err(ZeroMin));
        let unordered = SizeParams {
            min: 8192,
            avg: 4096,
            max: 16384,
        };
        let error = MinAboveAvg {
            min: 8192,
            avg: 4096,
        };
        assert_eq!(ChunkerConfig::try_from(unordered), Err(error));
    }

    #[test]
    fn serializes_as_min_avg_max_and_reads_back() {
        let json = serde_json::to_string(&config()).unwrap();
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&json).unwrap(),
            serde_json::json!({"min": 2048, "avg": 8192, "max": 65536})
        );
        assert_eq!(
            serde_json::from_str::<ChunkerConfig>(&json).unwrap(),
            config()
        );
    }

    #[test]
    fn reads_and_writes_the_same_struct_name() {
        use serde_test::{assert_tokens, Token};

        assert_tokens(
            &config(),
            &[
                Token::Struct {
                    name: "ChunkerConfig",
                    len: 3,
                },
                Token::Str("min"),
                Token::U64(2048),
                Token::Str("avg"),
                Token::U64(8192),
                Token::Str("max"),
                Token::U64(65536),
                Token::StructEnd,
            ],
        );
    }

    #[test]
    fn reading_rejects_invalid_sizes_and_names_the_bound() {
        for (json, message) in [
            (
                r#"{"min":0,"avg":8192,"max":65536}"#,
                "min must be greater than 0",
            ),
            (
                r#"{"min":8192,"avg":4096,"max":16384}"#,
                "min 8192 > avg 4096",
            ),
            (
                r#"{"min":2048,"avg":65536,"max":8192}"#,
                "avg 65536 > max 8192",
            ),
        ] {
            let error = serde_json::from_str::<ChunkerConfig>(json).unwrap_err();
            assert!(error.to_string().contains(message), "{json}: {error}");
        }
    }

    #[test]
    fn reading_rejects_negative_unknown_and_missing_fields() {
        for json in [
            r#"{"min":-1,"avg":8192,"max":65536}"#,
            r#"{"min":2048,"avg":8192,"max":65536,"mni":1}"#,
            r#"{"min":2048,"avg":8192}"#,
        ] {
            assert!(
                serde_json::from_str::<ChunkerConfig>(json).is_err(),
                "{json}"
            );
        }
    }
}
