/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

const C1: u64 = 0x87c3_7b91_1142_53d5;
const C2: u64 = 0x4cf5_ad43_2745_937f;

/// The first 64 bits of MurmurHash3 x64 128 with seed 0, which Airlift uses to add strings to a
/// sketch. Sketches are stored, so the result for a given input must never change.
pub fn murmur3_hash64(data: &[u8]) -> u64 {
    let mut h1 = 0u64;
    let mut h2 = 0u64;

    let mut blocks = data.chunks_exact(16);
    for block in &mut blocks {
        h1 = (h1 ^ mix_k1(read_u64(&block[..8])))
            .rotate_left(27)
            .wrapping_add(h2)
            .wrapping_mul(5)
            .wrapping_add(0x52dc_e729);
        h2 = (h2 ^ mix_k2(read_u64(&block[8..])))
            .rotate_left(31)
            .wrapping_add(h1)
            .wrapping_mul(5)
            .wrapping_add(0x3849_5ab5);
    }

    let tail = blocks.remainder();
    let (tail1, tail2) = tail.split_at(tail.len().min(8));
    h1 ^= mix_k1(read_u64(tail1));
    h2 ^= mix_k2(read_u64(tail2));

    h1 ^= data.len() as u64;
    h2 ^= data.len() as u64;
    h1 = h1.wrapping_add(h2);
    h2 = h2.wrapping_add(h1);
    mix_final(h1).wrapping_add(mix_final(h2))
}

/// Reads up to 8 bytes as a little endian number, missing bytes are zeros.
fn read_u64(bytes: &[u8]) -> u64 {
    let mut buf = [0; 8];
    buf[..bytes.len()].copy_from_slice(bytes);
    u64::from_le_bytes(buf)
}

fn mix_k1(k: u64) -> u64 {
    k.wrapping_mul(C1).rotate_left(31).wrapping_mul(C2)
}

fn mix_k2(k: u64) -> u64 {
    k.wrapping_mul(C2).rotate_left(33).wrapping_mul(C1)
}

fn mix_final(mut k: u64) -> u64 {
    k ^= k >> 33;
    k = k.wrapping_mul(0xff51_afd7_ed55_8ccd);
    k ^= k >> 33;
    k = k.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
    k ^ (k >> 33)
}

#[cfg(test)]
mod tests {
    use super::murmur3_hash64;

    #[test]
    fn known_hashes() {
        assert_eq!(murmur3_hash64(b""), 0);
        assert_eq!(murmur3_hash64(b"hello"), 0xcbd8_a7b3_41bd_9b02);
        assert_eq!(murmur3_hash64(b"hello, world"), 0x342f_ac62_3a5e_bc8e);
        assert_eq!(
            murmur3_hash64(b"The quick brown fox jumps over the lazy dog."),
            0xcd99_481f_9ee9_02c9
        );
    }
}
