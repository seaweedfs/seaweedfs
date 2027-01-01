//! Image decoding with a size bound, and the JPEG EXIF orientation auto-fix
//! that matches Go's `FixJpgOrientation`.
//!
//! The fix reads the EXIF orientation tag from JPEG data and rotates/flips the image
//! to normalize it to orientation 1 (top-left). If EXIF parsing fails or
//! orientation is already normal, returns the original data unchanged.

use std::io::Cursor;

use image::{
    DynamicImage, GenericImageView, ImageDecoder, ImageFormat, ImageReader, ImageResult, RgbaImage,
};
use tokio::sync::{Semaphore, SemaphorePermit};

/// Bounds the picture that is decoded for a transformation. A larger one is
/// stored and served as it is. Matches Go's `maxDecodePixels`.
const MAX_DECODE_PIXELS: u64 = 1 << 26;

/// Pictures are decoded at the same time up to a sum of `MAX_DECODE_PIXELS`, so
/// the largest one gets its turn. Those of up to `SMALL_DECODE_PIXELS` have a sum
/// of their own and do not wait for larger ones. Matches Go's `smallDecodes` and
/// `largeDecodes`.
const SMALL_DECODE_PIXELS: u64 = 1 << 24;
static SMALL_DECODES: Semaphore = Semaphore::const_new(MAX_DECODE_PIXELS as usize);
static LARGE_DECODES: Semaphore = Semaphore::const_new(MAX_DECODE_PIXELS as usize);

/// Checks the size in the header before decoding, and waits for its turn. The
/// caller keeps the permit as long as it needs the picture or what it made of it.
/// Without a format it is guessed from the data.
pub async fn decode_image(
    data: &[u8],
    format: Option<ImageFormat>,
) -> ImageResult<(DynamicImage, SemaphorePermit<'static>)> {
    let decoder = || {
        let cursor = Cursor::new(data);
        match format {
            Some(format) => ImageReader::with_format(cursor, format),
            None => ImageReader::new(cursor).with_guessed_format()?,
        }
        .into_decoder()
    };
    let (width, height) = decoder()?.dimensions();
    let pixels = u64::from(width) * u64::from(height);
    if pixels > MAX_DECODE_PIXELS {
        return Err(image::ImageError::Limits(
            image::error::LimitError::from_kind(image::error::LimitErrorKind::DimensionError),
        ));
    }
    let decodes = if pixels <= SMALL_DECODE_PIXELS {
        &SMALL_DECODES
    } else {
        &LARGE_DECODES
    };
    let turn = decodes
        .acquire_many(pixels as u32)
        .await
        .expect("the semaphores of the decodes are never closed");
    Ok((DynamicImage::from_decoder(decoder()?)?, turn))
}

/// EXIF orientation tag values.
/// See: <http://sylvana.net/jpegcrop/exif_orientation.html>
const TOP_LEFT_SIDE: u32 = 1;
const TOP_RIGHT_SIDE: u32 = 2;
const BOTTOM_RIGHT_SIDE: u32 = 3;
const BOTTOM_LEFT_SIDE: u32 = 4;
const LEFT_SIDE_TOP: u32 = 5;
const RIGHT_SIDE_TOP: u32 = 6;
const RIGHT_SIDE_BOTTOM: u32 = 7;
const LEFT_SIDE_BOTTOM: u32 = 8;

/// Fix JPEG orientation based on EXIF data.
///
/// Reads the EXIF orientation tag and applies the appropriate rotation/flip
/// to normalize the image to orientation 1 (top-left). Re-encodes as JPEG.
///
/// Returns the original data unchanged if:
/// - EXIF data cannot be parsed
/// - No orientation tag is present
/// - Orientation is already 1 (normal)
/// - Image decoding or re-encoding fails
pub async fn fix_jpg_orientation(data: &[u8]) -> Vec<u8> {
    // Parse EXIF data
    let orientation = match read_exif_orientation(data) {
        Some(o) => o,
        None => return data.to_vec(),
    };

    // Orientation 1 means normal — no transformation needed
    if orientation == TOP_LEFT_SIDE {
        return data.to_vec();
    }

    // Determine rotation angle and flip mode
    let (angle, flip_horizontal) = match orientation {
        TOP_RIGHT_SIDE => (0, true),
        BOTTOM_RIGHT_SIDE => (180, false),
        BOTTOM_LEFT_SIDE => (180, true),
        LEFT_SIDE_TOP => (-90, true),
        RIGHT_SIDE_TOP => (-90, false),
        RIGHT_SIDE_BOTTOM => (90, true),
        LEFT_SIDE_BOTTOM => (90, false),
        _ => return data.to_vec(),
    };

    // Decode the image
    let (src_image, _turn) = match decode_image(data, Some(ImageFormat::Jpeg)).await {
        Ok(decoded) => decoded,
        Err(_) => return data.to_vec(),
    };

    // Apply rotation then flip (matching Go's flip(rotate(img, angle), flipMode))
    let transformed = flip_horizontal_if(rotate(src_image, angle), flip_horizontal);

    // Re-encode as JPEG
    let mut buf = Cursor::new(Vec::new());
    match transformed.write_to(&mut buf, ImageFormat::Jpeg) {
        Ok(_) => buf.into_inner(),
        Err(_) => data.to_vec(),
    }
}

/// Read the EXIF orientation tag from JPEG data.
/// Returns None if EXIF cannot be parsed or orientation tag is not present.
fn read_exif_orientation(data: &[u8]) -> Option<u32> {
    let exif_reader = exif::Reader::new();
    let mut cursor = Cursor::new(data);
    let exif_data = exif_reader.read_from_container(&mut cursor).ok()?;

    let orientation_field = exif_data.get_field(exif::Tag::Orientation, exif::In::PRIMARY)?;
    match orientation_field.value {
        exif::Value::Short(ref v) if !v.is_empty() => Some(v[0] as u32),
        _ => orientation_field.value.get_uint(0),
    }
}

/// Rotate an image by the given angle (counter-clockwise, in degrees).
/// Matches Go's rotate function.
fn rotate(img: DynamicImage, angle: i32) -> DynamicImage {
    let (width, height) = img.dimensions();

    match angle {
        90 => {
            // 90 degrees counter-clockwise
            let new_w = height;
            let new_h = width;
            let mut out = RgbaImage::new(new_w, new_h);
            for y in 0..new_h {
                for x in 0..new_w {
                    out.put_pixel(x, y, img.get_pixel(new_h - 1 - y, x));
                }
            }
            DynamicImage::ImageRgba8(out)
        }
        -90 => {
            // 90 degrees clockwise (or 270 counter-clockwise)
            let new_w = height;
            let new_h = width;
            let mut out = RgbaImage::new(new_w, new_h);
            for y in 0..new_h {
                for x in 0..new_w {
                    out.put_pixel(x, y, img.get_pixel(y, new_w - 1 - x));
                }
            }
            DynamicImage::ImageRgba8(out)
        }
        180 | -180 => {
            let mut out = RgbaImage::new(width, height);
            for y in 0..height {
                for x in 0..width {
                    out.put_pixel(x, y, img.get_pixel(width - 1 - x, height - 1 - y));
                }
            }
            DynamicImage::ImageRgba8(out)
        }
        _ => img,
    }
}

/// Flip the image horizontally if requested.
/// In Go, flipMode 2 == FlipHorizontal. We simplify since only horizontal flip is used.
fn flip_horizontal_if(img: DynamicImage, do_flip: bool) -> DynamicImage {
    if !do_flip {
        return img;
    }
    let (width, height) = img.dimensions();
    let mut out = RgbaImage::new(width, height);
    for y in 0..height {
        for x in 0..width {
            out.put_pixel(x, y, img.get_pixel(width - 1 - x, y));
        }
    }
    DynamicImage::ImageRgba8(out)
}

/// Returns true if the given MIME type or file name extension indicates a JPEG file.
pub fn is_jpeg(mime_type: &str, filename: &str) -> bool {
    if mime_type == "image/jpeg" {
        return true;
    }
    let lower = filename.to_lowercase();
    lower.ends_with(".jpg") || lower.ends_with(".jpeg")
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    /// An 8x4 PNG whose header names another size.
    pub(crate) fn png_declaring(width: u32, height: u32) -> Vec<u8> {
        let mut buf = Cursor::new(Vec::new());
        DynamicImage::new_luma8(8, 4)
            .write_to(&mut buf, ImageFormat::Png)
            .unwrap();
        let mut data = buf.into_inner();
        data[16..20].copy_from_slice(&width.to_be_bytes());
        data[20..24].copy_from_slice(&height.to_be_bytes());
        let crc = crc32fast::hash(&data[12..29]);
        data[29..33].copy_from_slice(&crc.to_be_bytes());
        data
    }

    /// An 8x4 JPEG with EXIF orientation 6 whose header names another size.
    fn jpeg_declaring(width: u16, height: u16) -> Vec<u8> {
        let mut buf = Cursor::new(Vec::new());
        DynamicImage::new_rgb8(8, 4)
            .write_to(&mut buf, ImageFormat::Jpeg)
            .unwrap();
        let mut data = buf.into_inner();
        let sof = data.windows(2).position(|w| w == [0xff, 0xc0]).unwrap();
        data[sof + 5..sof + 7].copy_from_slice(&height.to_be_bytes());
        data[sof + 7..sof + 9].copy_from_slice(&width.to_be_bytes());
        let exif = b"\xff\xe1\x00\x22Exif\x00\x00MM\x00\x2a\x00\x00\x00\x08\x00\x01\x01\x12\x00\x03\x00\x00\x00\x01\x00\x06\x00\x00\x00\x00\x00\x00";
        data.splice(2..2, exif.iter().copied());
        data
    }

    async fn is_over_bound(data: &[u8]) -> bool {
        matches!(
            decode_image(data, None).await,
            Err(image::ImageError::Limits(_))
        )
    }

    #[tokio::test]
    async fn test_decode_is_bounded_by_the_header() {
        let bound = MAX_DECODE_PIXELS as u32;
        assert!(is_over_bound(&png_declaring(bound + 1, 1)).await);
        assert!(is_over_bound(&png_declaring(1, bound + 1)).await);
        assert!(is_over_bound(&png_declaring(8193, 8192)).await);
        assert!(!is_over_bound(&png_declaring(8, 4)).await);

        let large = jpeg_declaring(8193, 8192);
        assert!(is_over_bound(&large).await);
        assert!(fix_jpg_orientation(&large).await == large);
        let fixed = fix_jpg_orientation(&jpeg_declaring(8, 4)).await;
        assert_eq!(
            decode_image(&fixed, None).await.unwrap().0.dimensions(),
            (4, 8)
        );
    }

    #[tokio::test]
    async fn test_decodes_wait_for_their_turn() {
        let all = MAX_DECODE_PIXELS as u32;
        let held = LARGE_DECODES.acquire_many(all).await.unwrap();

        let small = jpeg_declaring(8, 4);
        assert!(fix_jpg_orientation(&small).await != small);

        let large = jpeg_declaring(4104, 4096);
        let mut gone = Box::pin(fix_jpg_orientation(&large));
        let mut next = Box::pin(fix_jpg_orientation(&large));
        assert!(futures::poll!(gone.as_mut()).is_pending());
        assert!(futures::poll!(next.as_mut()).is_pending());
        drop(gone);
        drop(held);
        next.await;

        // Nothing keeps its turn.
        drop(LARGE_DECODES.acquire_many(all).await.unwrap());
        drop(SMALL_DECODES.acquire_many(all).await.unwrap());
    }

    #[tokio::test]
    async fn test_non_jpeg_data_returned_unchanged() {
        let data = b"not a jpeg file at all";
        let result = fix_jpg_orientation(data).await;
        assert_eq!(result, data);
    }

    #[tokio::test]
    async fn test_jpeg_without_exif_returned_unchanged() {
        // Create a minimal JPEG without EXIF data
        let img = DynamicImage::ImageRgba8(RgbaImage::new(2, 2));
        let mut buf = Cursor::new(Vec::new());
        img.write_to(&mut buf, ImageFormat::Jpeg).unwrap();
        let jpeg_data = buf.into_inner();

        let result = fix_jpg_orientation(&jpeg_data).await;
        // Should return data unchanged (no EXIF orientation tag)
        // Just verify it's still valid JPEG
        assert!(!result.is_empty());
        assert_eq!(&result[0..2], &[0xFF, 0xD8]); // JPEG magic bytes
    }

    #[test]
    fn test_is_jpeg() {
        assert!(is_jpeg("image/jpeg", ""));
        assert!(is_jpeg("", "/3,abc.jpg"));
        assert!(is_jpeg("", "/3,abc.JPEG"));
        assert!(is_jpeg("application/octet-stream", "/3,abc.JPG"));
        assert!(!is_jpeg("image/png", "/3,abc.png"));
        assert!(!is_jpeg("", "/3,abc.png"));
    }

    #[test]
    fn test_rotate_180() {
        // Create a 2x2 image with distinct pixel colors
        let mut img = RgbaImage::new(2, 2);
        img.put_pixel(0, 0, image::Rgba([255, 0, 0, 255])); // red top-left
        img.put_pixel(1, 0, image::Rgba([0, 255, 0, 255])); // green top-right
        img.put_pixel(0, 1, image::Rgba([0, 0, 255, 255])); // blue bottom-left
        img.put_pixel(1, 1, image::Rgba([255, 255, 0, 255])); // yellow bottom-right
        let dynamic = DynamicImage::ImageRgba8(img);

        let rotated = rotate(dynamic, 180);
        let (w, h) = rotated.dimensions();
        assert_eq!((w, h), (2, 2));
        // After 180 rotation: top-left should be yellow, top-right should be blue
        assert_eq!(rotated.get_pixel(0, 0), image::Rgba([255, 255, 0, 255]));
        assert_eq!(rotated.get_pixel(1, 0), image::Rgba([0, 0, 255, 255]));
        assert_eq!(rotated.get_pixel(0, 1), image::Rgba([0, 255, 0, 255]));
        assert_eq!(rotated.get_pixel(1, 1), image::Rgba([255, 0, 0, 255]));
    }

    #[test]
    fn test_rotate_90_ccw() {
        // Create 3x2 image (width=3, height=2)
        let mut img = RgbaImage::new(3, 2);
        img.put_pixel(0, 0, image::Rgba([1, 0, 0, 255]));
        img.put_pixel(1, 0, image::Rgba([2, 0, 0, 255]));
        img.put_pixel(2, 0, image::Rgba([3, 0, 0, 255]));
        img.put_pixel(0, 1, image::Rgba([4, 0, 0, 255]));
        img.put_pixel(1, 1, image::Rgba([5, 0, 0, 255]));
        img.put_pixel(2, 1, image::Rgba([6, 0, 0, 255]));
        let dynamic = DynamicImage::ImageRgba8(img);

        let rotated = rotate(dynamic, 90);
        let (w, h) = rotated.dimensions();
        // 90 CCW: width=3,height=2 -> new_w=2, new_h=3
        assert_eq!((w, h), (2, 3));
        // Top-right (2,0) should move to top-left (0,0) in CCW 90
        assert_eq!(rotated.get_pixel(0, 0)[0], 3);
        assert_eq!(rotated.get_pixel(1, 0)[0], 6);
    }

    #[test]
    fn test_rotate_neg90_cw() {
        // Create 3x2 image
        let mut img = RgbaImage::new(3, 2);
        img.put_pixel(0, 0, image::Rgba([1, 0, 0, 255]));
        img.put_pixel(1, 0, image::Rgba([2, 0, 0, 255]));
        img.put_pixel(2, 0, image::Rgba([3, 0, 0, 255]));
        img.put_pixel(0, 1, image::Rgba([4, 0, 0, 255]));
        img.put_pixel(1, 1, image::Rgba([5, 0, 0, 255]));
        img.put_pixel(2, 1, image::Rgba([6, 0, 0, 255]));
        let dynamic = DynamicImage::ImageRgba8(img);

        let rotated = rotate(dynamic, -90);
        let (w, h) = rotated.dimensions();
        assert_eq!((w, h), (2, 3));
        // -90 (CW 90): top-left (0,0) should go to top-right
        assert_eq!(rotated.get_pixel(0, 0)[0], 4);
        assert_eq!(rotated.get_pixel(1, 0)[0], 1);
    }

    #[test]
    fn test_flip_horizontal() {
        let mut img = RgbaImage::new(2, 1);
        img.put_pixel(0, 0, image::Rgba([10, 0, 0, 255]));
        img.put_pixel(1, 0, image::Rgba([20, 0, 0, 255]));
        let dynamic = DynamicImage::ImageRgba8(img);

        let flipped = flip_horizontal_if(dynamic, true);
        assert_eq!(flipped.get_pixel(0, 0)[0], 20);
        assert_eq!(flipped.get_pixel(1, 0)[0], 10);
    }

    #[test]
    fn test_flip_horizontal_noop() {
        let mut img = RgbaImage::new(2, 1);
        img.put_pixel(0, 0, image::Rgba([10, 0, 0, 255]));
        img.put_pixel(1, 0, image::Rgba([20, 0, 0, 255]));
        let dynamic = DynamicImage::ImageRgba8(img);

        let not_flipped = flip_horizontal_if(dynamic, false);
        assert_eq!(not_flipped.get_pixel(0, 0)[0], 10);
        assert_eq!(not_flipped.get_pixel(1, 0)[0], 20);
    }
}
