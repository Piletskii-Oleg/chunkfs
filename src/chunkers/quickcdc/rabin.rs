// Rabin fingerprints over a 48-byte sliding window (QuickCDC, section IV-A).
// The degree-53 polynomial is also used by https://github.com/restic/chunker.
pub(super) const WINDOW: usize = 48;
const DEGREE: u32 = 53;
const POLYNOMIAL: u64 = 0x3da3358b4dc173;
const MASK: u64 = (1 << DEGREE) - 1;

pub(super) struct Tables {
    reduction: [u64; 256],
    outgoing: [u64; 256],
}

impl Tables {
    pub fn new() -> Self {
        let mut tables = Self {
            reduction: [0; 256],
            outgoing: [0; 256],
        };
        for (byte, reduction) in tables.reduction.iter_mut().enumerate() {
            let mut value = (byte as u64) << DEGREE;
            for bit in (DEGREE..DEGREE + 8).rev() {
                if value & (1 << bit) != 0 {
                    value ^= POLYNOMIAL << (bit - DEGREE);
                }
            }
            *reduction = value;
        }
        for byte in 0..256 {
            let mut value = byte as u64;
            for _ in 1..WINDOW {
                value = tables.append(value, 0);
            }
            tables.outgoing[byte] = value;
        }
        tables
    }

    fn append(&self, value: u64, byte: u8) -> u64 {
        (((value << 8) | u64::from(byte)) & MASK) ^ self.reduction[(value >> (DEGREE - 8)) as usize]
    }
}

pub(super) struct Window {
    value: u64,
    bytes: [u8; WINDOW],
    cursor: usize,
}

impl Default for Window {
    fn default() -> Self {
        Self {
            value: 0,
            bytes: [0; WINDOW],
            cursor: 0,
        }
    }
}

impl Window {
    pub fn push(&mut self, byte: u8, tables: &Tables) -> u64 {
        self.value ^= tables.outgoing[self.bytes[self.cursor] as usize];
        self.value = tables.append(self.value, byte);
        self.bytes[self.cursor] = byte;
        self.cursor = (self.cursor + 1) % WINDOW;
        self.value
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn reference(bytes: &[u8]) -> u64 {
        let mut fingerprint = 0;
        for &byte in bytes {
            for bit in (0..8).rev() {
                fingerprint = (fingerprint << 1) | u64::from((byte >> bit) & 1);
                if fingerprint & (1 << DEGREE) != 0 {
                    fingerprint ^= POLYNOMIAL;
                }
            }
        }
        fingerprint
    }

    #[test]
    fn sliding_tables_match_bitwise_polynomial_division() {
        let bytes: Vec<_> = (0..1024).map(|i| ((i * 197 + i / 7) % 256) as u8).collect();
        let tables = Tables::new();
        let mut window = Window::default();
        for (i, &byte) in bytes.iter().enumerate() {
            assert_eq!(
                window.push(byte, &tables),
                reference(&bytes[(i + 1).saturating_sub(WINDOW)..=i])
            );
        }
    }
}
