use crate::ChunkerRef;
use std::collections::BTreeMap;
use std::fmt;
use std::sync::OnceLock;

#[derive(Debug, PartialEq, Eq)]
pub struct UnknownChunker(pub String);

impl fmt::Display for UnknownChunker {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "unknown chunker '{}'", self.0)
    }
}

impl std::error::Error for UnknownChunker {}

/// Built-in chunkers indexed by their case-sensitive names.
///
/// ```
/// use chunkfs::chunkers::{ChunkerRegistry, UnknownChunker};
///
/// let chunker = ChunkerRegistry::get("fixed")?;
/// let chunks = chunker.lock().unwrap().chunk_data(b"hello", vec![]);
/// assert_eq!(chunks[0].length(), 5);
/// # Ok::<(), UnknownChunker>(())
/// ```
pub struct ChunkerRegistry {
    factories: BTreeMap<&'static str, fn() -> ChunkerRef>,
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

    pub(super) fn register(&mut self, name: &'static str, factory: fn() -> ChunkerRef) {
        assert!(
            self.factories.insert(name, factory).is_none(),
            "duplicate chunker: {name}"
        );
    }

    /// Creates a fresh chunker with default settings.
    pub fn get(name: &str) -> Result<ChunkerRef, UnknownChunker> {
        Self::builtins()
            .factories
            .get(name)
            .map(|factory| factory())
            .ok_or_else(|| UnknownChunker(name.to_owned()))
    }

    /// Returns registered names in alphabetical order.
    pub fn list() -> Vec<&'static str> {
        Self::builtins().factories.keys().copied().collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::chunkers::{
        FSChunker, FastChunker, LeapChunker, QuickChunker, RabinChunker, SeqChunker, SuperChunker,
        UltraChunker,
    };
    use crate::Chunker;
    use rand::{rngs::StdRng, RngCore, SeedableRng};

    #[test]
    fn known_names() {
        let mut data = vec![0; 256 * 1024];
        StdRng::seed_from_u64(42).fill_bytes(&mut data);
        let cases: [(&str, Box<dyn Chunker>); 8] = [
            ("fast", Box::<FastChunker>::default()),
            ("fixed", Box::<FSChunker>::default()),
            ("leap", Box::<LeapChunker>::default()),
            ("quick", Box::<QuickChunker>::default()),
            ("rabin", Box::<RabinChunker>::default()),
            ("seq", Box::<SeqChunker>::default()),
            ("super", Box::<SuperChunker>::default()),
            ("ultra", Box::<UltraChunker>::default()),
        ];
        assert_eq!(
            ChunkerRegistry::list(),
            cases.each_ref().map(|(name, _)| *name)
        );
        let mut outputs = Vec::new();
        for (name, mut expected) in cases {
            let chunker = ChunkerRegistry::get(name).unwrap();
            let chunks = chunker.lock().unwrap().chunk_data(&data, vec![]);
            assert_eq!(chunks, expected.chunk_data(&data, vec![]), "{name}");
            assert!(!outputs.contains(&chunks), "indistinguishable: {name}");
            outputs.push(chunks);
        }
    }

    #[test]
    fn unknown_name() {
        assert_eq!(
            ChunkerRegistry::get("missing").unwrap_err(),
            UnknownChunker("missing".into())
        );
    }

    #[test]
    fn register_new_name() {
        let mut registry = ChunkerRegistry {
            factories: BTreeMap::new(),
        };
        registry.register("pairs", || FSChunker::new(2).into());

        let chunker = registry.factories["pairs"]();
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
        registry.register("fixed", || FSChunker::default().into());
    }
}
