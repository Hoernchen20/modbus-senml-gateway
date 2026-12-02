use std::fmt;

use crate::config::schema::{BlockConfig, DataType, WordOrder};

/// One decoded point, with what it was decoded from for debug logging.
#[derive(Debug, Clone, PartialEq)]
pub struct DecodedPoint<'a> {
    pub name: String,
    /// The point's registers in the response, in wire order.
    pub registers: &'a [u16],
    /// Value from the registers per `data_type`, before `scale`/`absolute`.
    pub raw: f64,
    /// Final value: `raw * scale`, then `abs()` if `absolute`.
    pub value: f64,
}

/// Decodes every point of `block` from its response registers. The poller
/// rejects responses whose length doesn't match `block.count`; as a second
/// line of defense a point whose registers are missing is skipped here
/// instead of panicking.
pub fn decode<'a>(block: &BlockConfig, words: &'a [u16]) -> Vec<DecodedPoint<'a>> {
    block
        .points
        .iter()
        .filter_map(|p| {
            let start = p.offset as usize;
            let registers =
                words.get(start..start.checked_add(p.data_type.word_count() as usize)?)?;
            let raw = extract_raw(words, p.offset, p.data_type, block.word_order)?;
            let mut value = raw * p.scale;
            if p.absolute {
                value = value.abs();
            }
            Some(DecodedPoint {
                name: p.name.clone(),
                registers,
                raw,
                value,
            })
        })
        .collect()
}

/// Registers formatted as `0x00E7 0x1A2B` for logs. Only formatted when the
/// log line is actually emitted.
pub struct HexWords<'a>(pub &'a [u16]);

impl fmt::Display for HexWords<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (i, word) in self.0.iter().enumerate() {
            if i > 0 {
                f.write_str(" ")?;
            }
            write!(f, "0x{word:04X}")?;
        }
        Ok(())
    }
}

fn extract_raw(
    words: &[u16],
    offset: u16,
    data_type: DataType,
    word_order: WordOrder,
) -> Option<f64> {
    let idx = offset as usize;
    Some(match data_type {
        DataType::U16 => *words.get(idx)? as f64,
        DataType::I16 => *words.get(idx)? as i16 as f64,
        DataType::U32 => combine_u32(words, idx, word_order)? as f64,
        DataType::I32 => combine_u32(words, idx, word_order)? as i32 as f64,
        DataType::F32 => f32::from_bits(combine_u32(words, idx, word_order)?) as f64,
    })
}

/// Combines two consecutive 16-bit registers into a 32-bit value per the
/// block's word order: `big_endian` means the first (lower-address) register
/// holds the high-order 16 bits, `little_endian` swaps that.
fn combine_u32(words: &[u16], idx: usize, word_order: WordOrder) -> Option<u32> {
    let pair = words.get(idx..idx.checked_add(2)?)?;
    let (first, second) = (pair[0], pair[1]);
    let (hi, lo) = match word_order {
        WordOrder::BigEndian => (first, second),
        WordOrder::LittleEndian => (second, first),
    };
    Some(((hi as u32) << 16) | (lo as u32))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::schema::{Function, PointConfig};

    fn point(offset: u16, data_type: DataType, scale: f64, absolute: bool) -> PointConfig {
        PointConfig {
            name: "p".to_string(),
            offset,
            data_type,
            scale,
            absolute,
            unit: "unit".to_string(),
            decimals: None,
        }
    }

    fn block(word_order: WordOrder, points: Vec<PointConfig>) -> BlockConfig {
        BlockConfig {
            function: Function::Holding,
            start: 0,
            count: 8,
            word_order,
            points,
        }
    }

    fn decode_one(word_order: WordOrder, words: &[u16], p: PointConfig) -> f64 {
        decode(&block(word_order, vec![p]), words)[0].value
    }

    #[test]
    fn u16_decodes_unsigned() {
        let v = decode_one(
            WordOrder::BigEndian,
            &[65535],
            point(0, DataType::U16, 1.0, false),
        );
        assert_eq!(v, 65535.0);
    }

    #[test]
    fn i16_decodes_signed() {
        // 0xFFFF as i16 is -1.
        let v = decode_one(
            WordOrder::BigEndian,
            &[0xFFFF],
            point(0, DataType::I16, 1.0, false),
        );
        assert_eq!(v, -1.0);
    }

    #[test]
    fn u32_big_endian_high_word_first() {
        // 0x0001_0000 = 65536, high word first.
        let v = decode_one(
            WordOrder::BigEndian,
            &[0x0001, 0x0000],
            point(0, DataType::U32, 1.0, false),
        );
        assert_eq!(v, 65536.0);
    }

    #[test]
    fn u32_little_endian_swaps_words() {
        // Same registers as above, but little_endian reads the low word first.
        let v = decode_one(
            WordOrder::LittleEndian,
            &[0x0001, 0x0000],
            point(0, DataType::U32, 1.0, false),
        );
        assert_eq!(v, 1.0);
    }

    #[test]
    fn i32_decodes_negative() {
        let v = decode_one(
            WordOrder::BigEndian,
            &[0xFFFF, 0xFFFF],
            point(0, DataType::I32, 1.0, false),
        );
        assert_eq!(v, -1.0);
    }

    #[test]
    fn f32_decodes_ieee754() {
        let bits = 1.5f32.to_bits();
        let hi = (bits >> 16) as u16;
        let lo = (bits & 0xFFFF) as u16;
        let v = decode_one(
            WordOrder::BigEndian,
            &[hi, lo],
            point(0, DataType::F32, 1.0, false),
        );
        assert_eq!(v, 1.5);
    }

    #[test]
    fn scale_multiplies_raw_value() {
        let v = decode_one(
            WordOrder::BigEndian,
            &[1000],
            point(0, DataType::U16, 0.1, false),
        );
        assert!((v - 100.0).abs() < f64::EPSILON);
    }

    #[test]
    fn absolute_false_leaves_negative_untouched() {
        let v = decode_one(
            WordOrder::BigEndian,
            &[0xFF9C], // -100 as i16
            point(0, DataType::I16, 1.0, false),
        );
        assert_eq!(v, -100.0);
    }

    #[test]
    fn absolute_true_flips_negative_to_positive() {
        let v = decode_one(
            WordOrder::BigEndian,
            &[0xFF9C], // -100 as i16
            point(0, DataType::I16, 1.0, true),
        );
        assert_eq!(v, 100.0);
    }

    #[test]
    fn negative_scale_then_absolute_is_positive() {
        // scale flips the sign first, then .abs() is applied after.
        let v = decode_one(
            WordOrder::BigEndian,
            &[100],
            point(0, DataType::U16, -1.0, true),
        );
        assert_eq!(v, 100.0);
    }

    #[test]
    fn multiple_points_in_one_block() {
        let block = block(
            WordOrder::BigEndian,
            vec![
                point(0, DataType::U16, 1.0, false),
                point(1, DataType::U16, 1.0, false),
            ],
        );
        let values: Vec<f64> = decode(&block, &[10, 20]).iter().map(|d| d.value).collect();
        assert_eq!(values, vec![10.0, 20.0]);
    }

    #[test]
    fn short_response_skips_missing_points_without_panicking() {
        let block = block(
            WordOrder::BigEndian,
            vec![
                point(0, DataType::U16, 1.0, false),
                point(1, DataType::U32, 1.0, false),
                point(3, DataType::F32, 1.0, false),
            ],
        );
        // Only 2 of the 5 registers: the u32 at offset 1 is cut in half.
        let decoded = decode(&block, &[7, 8]);
        assert_eq!(decoded.len(), 1);
        assert_eq!(decoded[0].value, 7.0);
        assert!(decode(&block, &[]).is_empty());
    }

    #[test]
    fn decoded_point_carries_its_registers_and_unscaled_value() {
        let block = block(
            WordOrder::BigEndian,
            vec![
                point(0, DataType::U16, 1.0, false),
                point(1, DataType::I16, -0.1, true),
            ],
        );
        let decoded = decode(&block, &[0x0001, 0x00E7]);
        assert_eq!(decoded[1].registers, &[0x00E7]);
        assert_eq!(decoded[1].raw, 231.0);
        assert!((decoded[1].value - 23.1).abs() < 1e-9);
    }

    #[test]
    fn f32_point_registers_are_both_words_in_wire_order() {
        let block = block(
            WordOrder::LittleEndian,
            vec![point(2, DataType::F32, 1.0, false)],
        );
        // 1.5f32 = 0x3FC0_0000, low word first.
        let decoded = decode(&block, &[0, 0, 0x0000, 0x3FC0]);
        assert_eq!(decoded[0].registers, &[0x0000, 0x3FC0]);
        assert_eq!(decoded[0].value, 1.5);
    }

    #[test]
    fn hex_words_format() {
        assert_eq!(HexWords(&[0x00E7, 0x1A2B]).to_string(), "0x00E7 0x1A2B");
        assert_eq!(HexWords(&[]).to_string(), "");
    }
}
