//! The Rust port of `packages/shared/src/imageDimensions.ts`.

#![forbid(unsafe_code)]

use serde_json::{Value, json};

const NULL_ARG: &str = "TypeError: Cannot read properties of null (reading 'length')";
const NO_BUFFER: &str = "TypeError: First argument to DataView constructor must be an ArrayBuffer";

type Dims = (u32, u32);

/// Port of `readImageDimensions` (`packages/shared/src/imageDimensions.ts:9`).
pub fn read_image_dimensions(bytes: Value) -> Result<Option<Value>, String> {
    let b = match &bytes {
        Value::Null => return Err(NULL_ARG.into()),
        Value::Object(o) => match o.get("$bytes") {
            Some(Value::Array(items)) => items
                .iter()
                .map(|v| v.as_u64().unwrap_or(0) as u8)
                .collect::<Vec<u8>>(),
            _ => return Ok(None),
        },
        // A plain JS array indexes like bytes but has no buffer: reaching DataView throws.
        Value::Array(items) => {
            let at = |i: usize| items.get(i).and_then(Value::as_u64).unwrap_or(u64::MAX);
            let is = |pairs: &[(usize, u64)]| pairs.iter().all(|&(i, v)| at(i) == v);
            let n = items.len();
            let png = n >= 24
                && is(&[
                    (0, 0x89),
                    (1, 0x50),
                    (2, 0x4e),
                    (3, 0x47),
                    (12, 0x49),
                    (13, 0x48),
                    (14, 0x44),
                    (15, 0x52),
                ]);
            let gif = n >= 10 && is(&[(0, 0x47), (1, 0x49), (2, 0x46), (3, 0x38)]);
            let webp = n >= 16
                && is(&[
                    (0, 0x52),
                    (1, 0x49),
                    (2, 0x46),
                    (3, 0x46),
                    (8, 0x57),
                    (9, 0x45),
                    (10, 0x42),
                    (11, 0x50),
                ]);
            let jpeg = n >= 4 && is(&[(0, 0xff), (1, 0xd8)]);
            return if png || gif || webp || jpeg {
                Err(NO_BUFFER.into())
            } else {
                Ok(None)
            };
        }
        _ => return Ok(None),
    };
    let dims = read_png(&b)
        .or_else(|| read_gif(&b))
        .or_else(|| read_webp(&b))
        .or_else(|| read_jpeg(&b));
    Ok(dims
        .filter(|&(w, h)| w > 0 && h > 0)
        .map(|(width, height)| json!({ "width": width, "height": height })))
}

fn be16(b: &[u8], i: usize) -> u32 {
    u32::from(u16::from_be_bytes([b[i], b[i + 1]]))
}
fn le16(b: &[u8], i: usize) -> u32 {
    u32::from(u16::from_le_bytes([b[i], b[i + 1]]))
}
fn u16_at(b: &[u8], i: usize, little: bool) -> u32 {
    if little { le16(b, i) } else { be16(b, i) }
}
fn u32_at(b: &[u8], i: usize, little: bool) -> u32 {
    let a = [b[i], b[i + 1], b[i + 2], b[i + 3]];
    if little {
        u32::from_le_bytes(a)
    } else {
        u32::from_be_bytes(a)
    }
}

fn read_png(b: &[u8]) -> Option<Dims> {
    if b.len() < 24 || b[..4] != [0x89, 0x50, 0x4e, 0x47] || &b[12..16] != b"IHDR" {
        return None;
    }
    let dims = (u32_at(b, 16, false), u32_at(b, 20, false));
    let len = b.len() as u64;
    let mut offset = 8u64;
    while offset + 8 <= len {
        let o = offset as usize;
        let end = offset + 12 + u64::from(u32_at(b, o, false));
        let kind = &b[o + 4..o + 8];
        if end > len || kind == b"IDAT" {
            break;
        }
        if kind == b"eXIf" {
            if !tiff_orientation_swaps_axes(b, offset + 8, end - 4) {
                break;
            }
            return Some((dims.1, dims.0));
        }
        offset = end;
    }
    Some(dims)
}

fn read_gif(b: &[u8]) -> Option<Dims> {
    if b.len() < 10 || b[..4] != *b"GIF8" {
        return None;
    }
    Some((le16(b, 6), le16(b, 8)))
}

fn read_webp(b: &[u8]) -> Option<Dims> {
    if b.len() < 16 || b[..4] != *b"RIFF" || b[8..12] != *b"WEBP" {
        return None;
    }
    match &b[12..16] {
        b"VP8 " => (b.len() >= 30).then(|| (le16(b, 26) & 0x3fff, le16(b, 28) & 0x3fff)),
        b"VP8L" => (b.len() >= 25).then(|| {
            let packed = u32_at(b, 21, true);
            ((packed & 0x3fff) + 1, ((packed >> 14) & 0x3fff) + 1)
        }),
        b"VP8X" => (b.len() >= 30).then(|| {
            let u24 =
                |i: usize| u32::from(b[i]) | u32::from(b[i + 1]) << 8 | u32::from(b[i + 2]) << 16;
            (u24(24) + 1, u24(27) + 1)
        }),
        _ => None,
    }
}

fn read_jpeg(b: &[u8]) -> Option<Dims> {
    if b.len() < 4 || b[0] != 0xff || b[1] != 0xd8 {
        return None;
    }
    let mut offset = 2usize;
    let mut rotated = false;
    let mut frame: Option<Dims> = None;
    while offset + 9 <= b.len() {
        if b[offset] != 0xff {
            break;
        }
        let marker = b[offset + 1];
        if marker == 0xff {
            offset += 1;
            continue;
        }
        if (0xc0..=0xcf).contains(&marker) && ![0xc4, 0xc8, 0xcc].contains(&marker) {
            frame = frame.or(Some((be16(b, offset + 7), be16(b, offset + 5))));
        }
        if marker == 0xd9 || marker == 0xda {
            break;
        }
        if marker == 0x01 || (0xd0..=0xd7).contains(&marker) {
            offset += 2;
            continue;
        }
        let length = be16(b, offset + 2) as usize;
        if marker == 0xe1 && !rotated {
            rotated =
                exif_orientation_swaps_axes(b, offset as u64 + 4, (offset + 2 + length) as u64);
        }
        if let (Some((w, h)), true) = (frame, rotated) {
            return Some((h, w));
        }
        if length < 2 {
            break;
        }
        offset += 2 + length;
    }
    frame
}

fn exif_orientation_swaps_axes(b: &[u8], start: u64, end: u64) -> bool {
    let end = end.min(b.len() as u64);
    if end < start + 14 || &b[start as usize..start as usize + 4] != b"Exif" {
        return false;
    }
    tiff_orientation_swaps_axes(b, start + 6, end)
}

fn tiff_orientation_swaps_axes(b: &[u8], tiff: u64, end: u64) -> bool {
    if end < tiff + 8 {
        return false;
    }
    let t = tiff as usize;
    let little = b[t] == 0x49 && b[t + 1] == 0x49;
    if !little && !(b[t] == 0x4d && b[t + 1] == 0x4d) {
        return false;
    }
    let ifd = tiff + u64::from(u32_at(b, t + 4, little));
    if ifd + 2 > end {
        return false;
    }
    let entries = u64::from(u16_at(b, ifd as usize, little));
    for i in 0..entries {
        let entry = ifd + 2 + i * 12;
        if entry + 12 > end {
            return false;
        }
        let e = entry as usize;
        if u16_at(b, e, little) == 0x0112 {
            let orientation = u16_at(b, e + 8, little);
            return (5..=8).contains(&orientation);
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    fn dims(bytes: &[u8]) -> Option<Value> {
        read_image_dimensions(json!({ "$bytes": bytes })).unwrap()
    }

    #[test]
    fn reads_gif_and_rejects_zero_sizes() {
        assert_eq!(
            dims(b"GIF89a\x40\x01\xf0\x00\0\0\0\0"),
            Some(json!({"width": 320, "height": 240}))
        );
        assert_eq!(dims(b"GIF89a\0\0\xf0\x00\0\0\0\0"), None);
    }

    #[test]
    fn null_throws_and_other_values_are_null() {
        assert!(
            read_image_dimensions(Value::Null)
                .unwrap_err()
                .starts_with("TypeError")
        );
        assert_eq!(read_image_dimensions(json!("x")).unwrap(), None);
        assert!(read_image_dimensions(json!([0xff, 0xd8, 0, 0])).is_err());
    }
}
