use super::{ChunkerConfig, QuickCdcConfigError};
use crate::ChunkerRef;
use std::collections::BTreeMap;
use std::fmt;
use std::sync::OnceLock;

/// Failure to create a chunker by name.
#[derive(Debug, PartialEq, Eq)]
pub enum RegistryError {
    /// No factory is registered under this name.
    UnknownChunker(String),
    /// QuickCDC rejected the configuration.
    InvalidConfig(QuickCdcConfigError),
}

impl fmt::Display for RegistryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnknownChunker(name) => write!(f, "unknown chunker '{name}'"),
            Self::InvalidConfig(err) => err.fmt(f),
        }
    }
}

impl std::error::Error for RegistryError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::UnknownChunker(_) => None,
            Self::InvalidConfig(err) => Some(err),
        }
    }
}

type Factory = fn(ChunkerConfig) -> Result<ChunkerRef, RegistryError>;

/// Built-in chunkers indexed by their case-sensitive names.
///
/// ```
/// use chunkfs::chunkers::{ChunkerConfig, ChunkerRegistry};
///
/// let chunker = ChunkerRegistry::get("fixed", ChunkerConfig::new(2048, 8192, 65536)?)?;
/// let chunks = chunker.lock().unwrap().chunk_data(b"hello", vec![]);
/// assert_eq!(chunks[0].length(), 5);
/// # Ok::<(), Box<dyn std::error::Error>>(())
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
    /// `fixed` uses the average as its chunk length. `seq-inc` uses
    /// increasing mode, while `seq-dec` uses decreasing mode. Other settings
    /// use algorithm defaults.
    ///
    /// Callers must supply sizes supported by the selected algorithm.
    /// Returns [`RegistryError::UnknownChunker`] for an unregistered name or
    /// [`RegistryError::InvalidConfig`] if QuickCDC rejects the configuration.
    pub fn get(name: &str, sizes: ChunkerConfig) -> Result<ChunkerRef, RegistryError> {
        let factory = Self::builtins()
            .factories
            .get(name)
            .ok_or_else(|| RegistryError::UnknownChunker(name.to_owned()))?;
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
        let sizes = ChunkerConfig::new(1024, 4096, 16384).unwrap();
        let cases: [(&str, Box<dyn Chunker>); 9] = [
            ("fast", Box::new(FastChunker::new(sizes.into()))),
            ("fixed", Box::new(FSChunker::new(sizes.avg()))),
            ("leap", Box::new(LeapChunker::new(sizes.into()))),
            (
                "quick",
                Box::new(QuickChunker::new(QuickCdcConfig::new(sizes)).unwrap()),
            ),
            ("rabin", Box::new(RabinChunker::new(sizes.into()))),
            (
                "seq-dec",
                Box::new(SeqChunker::new(
                    OperationMode::Decreasing,
                    sizes.into(),
                    Config::default(),
                )),
            ),
            (
                "seq-inc",
                Box::new(SeqChunker::new(
                    OperationMode::Increasing,
                    sizes.into(),
                    Config::default(),
                )),
            ),
            ("super", Box::new(SuperChunker::new(sizes.into()))),
            ("ultra", Box::new(UltraChunker::new(sizes.into()))),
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
            assert!(!outputs.contains(&chunks), "indistinguishable: {name}");
            outputs.push(chunks);
        }
    }

    #[test]
    fn unknown_name() {
        assert_eq!(
            ChunkerRegistry::get("missing", ChunkerConfig::new(1024, 4096, 16384).unwrap())
                .unwrap_err(),
            RegistryError::UnknownChunker("missing".into())
        );
    }

    #[test]
    #[cfg(target_pointer_width = "64")]
    fn invalid_quick_sizes() {
        let sizes = ChunkerConfig::new(1024, 1 << 53, 1 << 54).unwrap();
        assert_eq!(
            ChunkerRegistry::get("quick", sizes).unwrap_err(),
            RegistryError::InvalidConfig(QuickCdcConfig::new(sizes).validate().unwrap_err())
        );
    }

    #[test]
    fn register_new_name() {
        let mut registry = ChunkerRegistry {
            factories: BTreeMap::new(),
        };
        registry.register("pairs", |sizes| Ok(FSChunker::new(sizes.avg()).into()));

        let chunker = registry.factories["pairs"](ChunkerConfig::new(1, 2, 3).unwrap()).unwrap();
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
