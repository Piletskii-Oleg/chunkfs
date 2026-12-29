mod registry;
pub use registry::{ChunkerRegistry, UnknownChunker};

fn register_chunkers(registry: &mut ChunkerRegistry) {
    registry.register("fast", || FastChunker::default().into());
    registry.register("fixed", || FSChunker::default().into());
    registry.register("leap", || LeapChunker::default().into());
    registry.register("quick", || QuickChunker::default().into());
    registry.register("rabin", || RabinChunker::default().into());
    registry.register("seq", || SeqChunker::default().into());
    registry.register("super", || SuperChunker::default().into());
    registry.register("ultra", || UltraChunker::default().into());
}

pub use cdc_chunkers::SizeParams;

pub use config::{ChunkerConfig, ChunkerConfigError};

pub use fast::FastChunker;
pub use fixed_size::FSChunker;
pub use leap::LeapChunker;
pub use quickcdc::{QuickCdcConfig, QuickCdcConfigError, QuickCdcStats, QuickChunker};
pub use rabin::RabinChunker;
pub use seq::SeqChunker;
pub use supercdc::SuperChunker;
pub use ultra::UltraChunker;

mod config;
mod fast;
mod fixed_size;
mod leap;
mod quickcdc;
mod rabin;
pub mod seq;
mod supercdc;
mod ultra;

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use sha3::{Digest, Sha3_256};

    use crate::chunkers::RabinChunker;
    use crate::Chunker;

    #[test]
    #[ignore]
    fn dedup_ratio() {
        let mut chunker = RabinChunker::default();

        let data = std::fs::read("linux.tar").unwrap();

        let chunks = chunker.chunk_data(&data, vec![]);

        let chunks_len = chunks.len();
        let chunks_map: HashMap<_, usize> = HashMap::from_iter(chunks.into_iter().map(|chunk| {
            let hash = Sha3_256::digest(&data[chunk.offset..chunk.offset + chunk.length]);
            let mut res = vec![0u8; hash.len()];
            res.copy_from_slice(&hash);
            (res, chunk.length)
        }));
        println!(
            "Chunk ratio (all / unique): {} / {} = {:.3}",
            chunks_len,
            chunks_map.len(),
            chunks_len as f64 / chunks_map.len() as f64
        );

        let total_chunk_size = chunks_map.iter().map(|(_, &b)| b).sum::<usize>();
        println!(
            "Data size ratio (all / unique): {} / {} = {:.3}",
            data.len(),
            chunks_map.iter().map(|(_, &b)| b).sum::<usize>(),
            data.len() as f64 / total_chunk_size as f64
        );
    }
}
