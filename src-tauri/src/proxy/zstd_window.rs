/// Passthrough eligibility only. The caller must already have decoded and
/// validated the entire body. Unrecognized frames take the plaintext path.
pub(crate) fn fits_gateway_window(compressed: &[u8]) -> bool {
    use zstd::zstd_safe::{find_frame_compressed_size, get_frame_content_size};

    const MAX_FRAMES: usize = 4096;
    const MAX_WINDOW_LOG: u8 = 23; // 8 MiB
    let mut rest = compressed;
    for _ in 0..MAX_FRAMES {
        let Ok(len) = find_frame_compressed_size(rest) else {
            return false;
        };
        let Some((frame, tail)) = rest.split_at_checked(len) else {
            return false;
        };
        // RFC 8878 §3.1.1.1. Require standard magic and clear unused/reserved bits.
        let &[0x28, 0xb5, 0x2f, 0xfd, flags, next, ..] = frame else {
            return false;
        };
        if flags & 0x18 != 0 {
            return false;
        }
        if flags & 0x20 != 0 {
            // Single segment: the frame content size is the window size.
            if !matches!(get_frame_content_size(frame), Ok(Some(n)) if n <= (1u64 << MAX_WINDOW_LOG)) {
                return false;
            }
        } else {
            // Window_Descriptor is monotonic: exponent + 10, then 3 mantissa
            // bits. Compare encoded values to include exactly 8 MiB, not 9 MiB.
            if next > (MAX_WINDOW_LOG - 10) << 3 {
                return false;
            }
        }
        if tail.is_empty() {
            return true;
        }
        rest = tail;
    }
    false
}

#[cfg(test)]
mod tests {
    use super::fits_gateway_window;

    // One raw byte, no declared content size.
    fn streaming(window: u8) -> [u8; 10] {
        [0x28, 0xb5, 0x2f, 0xfd, 0, window, 9, 0, 0, b'x']
    }

    #[test]
    fn unknown_content_size_uses_window_descriptor() {
        assert!(fits_gateway_window(&streaming(0x68)));
        assert!(!fits_gateway_window(&streaming(0x69)));
        assert!(!fits_gateway_window(&streaming(0x70)));
        let mut declared = streaming(0x70).to_vec();
        declared[4] = 0x40;
        declared.splice(6..6, [0, 0]); // 256 bytes, still a 16 MiB window
        declared.splice(8.., [3, 8, 0, b'x']); // last RLE block
        assert!(!fits_gateway_window(&declared));
    }

    #[test]
    fn checks_each_frame_in_order() {
        let small = streaming(0x68);
        let large = streaming(0x70);
        assert!(fits_gateway_window(&[small, small].concat()));
        assert!(!fits_gateway_window(&[small, large].concat()));
        assert!(!fits_gateway_window(&[large, small].concat()));
    }

    #[test]
    fn single_segment_limit_is_per_frame_not_total() {
        let single = |mib: u32| {
            let mut frame = vec![0x28, 0xb5, 0x2f, 0xfd, 0xa0];
            frame.extend_from_slice(&(mib << 20).to_le_bytes());
            // Each RLE block represents 128 KiB.
            for i in 1..=mib * 8 {
                let last = u8::from(i == mib * 8);
                frame.extend_from_slice(&[2 | last, 0, 16, b'x']);
            }
            frame
        };
        assert!(fits_gateway_window(&single(8).repeat(2)));
        assert!(!fits_gateway_window(&single(16)));
    }

    #[test]
    fn rejects_truncated_or_unrecognized_frames_and_limits_work() {
        let frame = streaming(0x68);
        for end in 0..frame.len() {
            assert!(!fits_gateway_window(&frame[..end]));
        }
        assert!(!fits_gateway_window(&frame.repeat(2)[..19]));
        assert!(!fits_gateway_window(&[0x50, 0x2a, 0x4d, 0x18, 0, 0, 0, 0]));
        assert!(!fits_gateway_window(&frame.repeat(4097)));
    }
}
