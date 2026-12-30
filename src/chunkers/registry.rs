use super::SizeParams;
use crate::ChunkerRef;
use std::collections::BTreeMap;
use std::fmt;
use std::sync::OnceLock;

/// Failure to create a chunker by name.
#[derive(Debug, PartialEq, Eq)]
pub enum RegistryError {
    /// No factory is registered under this name.
    UnknownChunker(String),
    /// The sizes are invalid or unsupported by the selected chunker.
    InvalidConfig(String),
}

impl fmt::Display for RegistryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnknownChunker(name) => write!(f, "unknown chunker '{name}'"),
            Self::InvalidConfig(err) => err.fmt(f),
        }
    }
}

impl std::error::Error for RegistryError {}

type Factory = fn(SizeParams) -> Result<ChunkerRef, RegistryError>;

/// Built-in chunkers indexed by their case-sensitive names.
///
/// ```
/// use chunkfs::chunkers::{ChunkerRegistry, RegistryError, SizeParams};
///
/// let chunker = ChunkerRegistry::get("fixed", SizeParams::new(2048, 8192, 65536))?;
/// let chunks = chunker.lock().unwrap().chunk_data(b"hello", vec![]);
/// assert_eq!(chunks[0].length(), 5);
/// # Ok::<(), RegistryError>(())
/// ```
pub struct ChunkerRegistry {
    factories: BTreeMap<&'static str, Factory>,
}

impl ChunkerRegistry {
    fn builtins() -> &'static Self {
        static REGISTRY: OnceLock<ChunkerRegistry> = OnceLock::new();
        REGISTRY.get_or_init(|| {
            let mut registry = Self {
                factories: BTreeMap::new(),
            };
            super::register_chunkers(&mut registry);
            registry
        })
    }

    pub(super) fn register(&mut self, name: &'static str, factory: Factory) {
        assert!(
            self.factories.insert(name, factory).is_none(),
            "duplicate chunker: {name}"
        );
    }

    /// Creates a fresh chunker with the supplied minimum, average and maximum sizes.
    /// `fixed` uses the average as its chunk length. `seq` and `seq-inc` use
    /// increasing mode, while `seq-dec` uses decreasing mode. Other settings
    /// use algorithm defaults.
    ///
    /// Callers must supply sizes supported by the selected algorithm.
    /// Returns [`RegistryError::UnknownChunker`] for an unregistered name or
    /// [`RegistryError::InvalidConfig`] for invalid size ordering, zero minimum
    /// size or a configuration rejected by QuickCDC.
    pub fn get(name: &str, sizes: SizeParams) -> Result<ChunkerRef, RegistryError> {
        let factory = Self::builtins()
            .factories
            .get(name)
            .ok_or_else(|| RegistryError::UnknownChunker(name.to_owned()))?;
        if sizes.min == 0 || sizes.min > sizes.avg || sizes.avg > sizes.max {
            return Err(RegistryError::InvalidConfig(
                "expected 0 < min <= avg <= max".into(),
            ));
        }
        factory(sizes)
    }

    /// Returns registered names in alphabetical order.
    pub fn list() -> Vec<&'static str> {
        Self::builtins().factories.keys().copied().collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::chunkers::seq::{Config, OperationMode};
    use crate::chunkers::{
        FSChunker, FastChunker, LeapChunker, QuickCdcConfig, QuickChunker, RabinChunker,
        SeqChunker, SuperChunker, UltraChunker,
    };
    use crate::Chunker;
    use rand::{rngs::StdRng, RngCore, SeedableRng};

    #[test]
    fn known_names() {
        let mut data = vec![0; 256 * 1024];
        StdRng::seed_from_u64(42).fill_bytes(&mut data);
        let sizes = SizeParams::new(1024, 4096, 16384);
        let cases: [(&str, Box<dyn Chunker>); 10] = [
            ("fast", Box::new(FastChunker::new(sizes))),
            ("fixed", Box::new(FSChunker::new(sizes.avg))),
            ("leap", Box::new(LeapChunker::new(sizes))),
            (
                "quick",
                Box::new(QuickChunker::new(QuickCdcConfig::new(sizes)).unwrap()),
            ),
            ("rabin", Box::new(RabinChunker::new(sizes))),
            (
                "seq",
                Box::new(SeqChunker::new(
                    OperationMode::Increasing,
                    sizes,
                    Config::default(),
                )),
            ),
            (
                "seq-dec",
                Box::new(SeqChunker::new(
                    OperationMode::Decreasing,
                    sizes,
                    Config::default(),
                )),
            ),
            (
                "seq-inc",
                Box::new(SeqChunker::new(
                    OperationMode::Increasing,
                    sizes,
                    Config::default(),
                )),
            ),
            ("super", Box::new(SuperChunker::new(sizes))),
            ("ultra", Box::new(UltraChunker::new(sizes))),
        ];
        assert_eq!(
            ChunkerRegistry::list(),
            cases.each_ref().map(|(name, _)| *name)
        );
        let mut outputs = Vec::new();
        for (name, mut expected) in cases {
            let chunker = ChunkerRegistry::get(name, sizes).unwrap();
            let chunks = chunker.lock().unwrap().chunk_data(&data, vec![]);
            assert_eq!(chunks, expected.chunk_data(&data, vec![]), "{name}");
            if name == "seq" {
                continue;
            }
            assert!(!outputs.contains(&chunks), "indistinguishable: {name}");
            outputs.push(chunks);
        }
    }

    #[test]
    fn unknown_name() {
        assert_eq!(
            ChunkerRegistry::get("missing", SizeParams::seq_default()).unwrap_err(),
            RegistryError::UnknownChunker("missing".into())
        );
    }

    #[test]
    fn invalid_sizes() {
        for sizes in [
            SizeParams::new(0, 0, 0),
            SizeParams {
                min: 2,
                avg: 1,
                max: 3,
            },
            SizeParams {
                min: 1,
                avg: 3,
                max: 2,
            },
        ] {
            assert!(matches!(
                ChunkerRegistry::get("fixed", sizes),
                Err(RegistryError::InvalidConfig(_))
            ));
        }
    }

    #[test]
    #[cfg(target_pointer_width = "64")]
    fn invalid_quick_sizes() {
        let sizes = SizeParams::new(1024, 1 << 53, 1 << 54);
        assert_eq!(
            ChunkerRegistry::get("quick", sizes).unwrap_err(),
            RegistryError::InvalidConfig(
                QuickCdcConfig::new(sizes)
                    .validate()
                    .unwrap_err()
                    .to_string()
            )
        );
    }

    #[test]
    fn register_new_name() {
        let mut registry = ChunkerRegistry {
            factories: BTreeMap::new(),
        };
        registry.register("pairs", |sizes| Ok(FSChunker::new(sizes.avg).into()));

        let chunker = registry.factories["pairs"](SizeParams::new(1, 2, 3)).unwrap();
        let chunks = chunker.lock().unwrap().chunk_data(b"abc", vec![]);
        assert_eq!(
            chunks.iter().map(|c| c.length()).collect::<Vec<_>>(),
            [2, 1]
        );
    }

    #[test]
    #[should_panic(expected = "duplicate chunker: fixed")]
    fn duplicate_registration() {
        let mut registry = ChunkerRegistry {
            factories: BTreeMap::new(),
        };
        super::super::register_chunkers(&mut registry);
        registry.register("fixed", |_| Ok(FSChunker::default().into()));
    }
}
