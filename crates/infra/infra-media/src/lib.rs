use anyhow::{bail, Context, Result};
use async_zip::{tokio::write::ZipFileWriter, Compression, ZipEntryBuilder};
use axum::body::Body;
use futures_util::io::AsyncWriteExt;
use image::{
    codecs::jpeg::JpegEncoder, codecs::webp::WebPEncoder, imageops::FilterType, ImageFormat,
    ImageReader, Rgb, RgbImage,
};
use infra_neon_storage::NeonStorageClient;
use std::io::Cursor;
use tokio_util::io::ReaderStream;
use wedding_core::upload_limits::MAX_IMAGE_DIMENSION;

pub struct ProcessedMedia {
    pub thumb_webp: Vec<u8>,
    pub width: u32,
    pub height: u32,
    pub blurhash: String,
}

#[derive(Debug, Clone)]
pub struct ZipEntrySpec {
    pub filename: String,
    pub object_key: String,
}

/// Decodes an image safely while rejecting decompression bombs (> 6000x6000).
pub fn decode_bounded(bytes: &[u8]) -> Result<image::DynamicImage> {
    let reader = ImageReader::new(Cursor::new(bytes))
        .with_guessed_format()
        .context("Failed to guess image format")?;
    let (w, h) = reader
        .into_dimensions()
        .context("Failed to read image header dimensions")?;
    if w == 0 || h == 0 || w > MAX_IMAGE_DIMENSION || h > MAX_IMAGE_DIMENSION {
        bail!("Image dimensions {w}x{h} exceed safe limit ({MAX_IMAGE_DIMENSION}px)");
    }

    let reader = ImageReader::new(Cursor::new(bytes))
        .with_guessed_format()
        .context("Failed to re-open image reader")?;
    let img = reader.decode().context("Failed to decode image pixels")?;
    Ok(img)
}

/// Generates a 480px WebP thumbnail (EXIF/GPS stripped by re-encoding) + BlurHash string.
pub fn process_image_to_webp_thumb(bytes: &[u8], max_dim: u32) -> Result<ProcessedMedia> {
    let img = decode_bounded(bytes)?;
    let width = img.width();
    let height = img.height();

    let resized = if width > max_dim || height > max_dim {
        img.resize(max_dim, max_dim, FilterType::Triangle)
    } else {
        img
    };

    let rgba_small = resized.resize(32, 32, FilterType::Nearest).to_rgba8();
    let bh = blurhash::encode(
        4,
        3,
        rgba_small.width(),
        rgba_small.height(),
        rgba_small.as_raw(),
    )
    .unwrap_or_else(|_| "L6PZfSi_.AyE_3t7t7R**0o#DgR4".to_string());

    let mut out = Vec::new();
    let encoder = WebPEncoder::new_lossless(&mut out);
    resized
        .write_with_encoder(encoder)
        .context("Failed to encode WebP thumbnail")?;

    Ok(ProcessedMedia {
        thumb_webp: out,
        width,
        height,
        blurhash: bh,
    })
}

/// Generates a clean warm-toned sample film JPEG for demo event seeding.
pub fn generate_sample_film_jpeg(
    width: u32,
    height: u32,
    top_rgb: [u8; 3],
    bottom_rgb: [u8; 3],
    accent_rgb: [u8; 3],
) -> Result<Vec<u8>> {
    let mut img = RgbImage::new(width, height);
    let cx = width as f32 * 0.62;
    let cy = height as f32 * 0.36;
    let radius = (width.min(height) as f32) * 0.24;

    for y in 0..height {
        let t = y as f32 / height.max(1) as f32;
        for x in 0..width {
            let dx = x as f32 - cx;
            let dy = y as f32 - cy;
            let dist = (dx * dx + dy * dy).sqrt();
            let glow = (1.0 - (dist / radius).min(1.0)).powf(2.0) * 0.65;

            let grain = (((x.wrapping_mul(374761393) ^ y.wrapping_mul(668265263)) & 0x0f) as f32
                - 7.5)
                * 0.8;

            let r = (top_rgb[0] as f32 * (1.0 - t) + bottom_rgb[0] as f32 * t) * (1.0 - glow)
                + accent_rgb[0] as f32 * glow
                + grain;
            let g = (top_rgb[1] as f32 * (1.0 - t) + bottom_rgb[1] as f32 * t) * (1.0 - glow)
                + accent_rgb[1] as f32 * glow
                + grain;
            let b = (top_rgb[2] as f32 * (1.0 - t) + bottom_rgb[2] as f32 * t) * (1.0 - glow)
                + accent_rgb[2] as f32 * glow
                + grain;

            img.put_pixel(
                x,
                y,
                Rgb([
                    r.clamp(0.0, 255.0) as u8,
                    g.clamp(0.0, 255.0) as u8,
                    b.clamp(0.0, 255.0) as u8,
                ]),
            );
        }
    }

    let mut out = Vec::new();
    let mut enc = JpegEncoder::new_with_quality(&mut out, 82);
    enc.encode_image(&img)
        .context("Failed to encode sample film JPEG")?;
    Ok(out)
}

pub fn format_extension(format: ImageFormat) -> &'static str {
    match format {
        ImageFormat::WebP => "webp",
        ImageFormat::Png => "png",
        _ => "jpg",
    }
}

/// Streams a ZIP archive directly from Neon Object Storage into an Axum HTTP Body with O(1) RAM.
/// Uses `Compression::Stored` because JPEG/WebP images are already compressed.
pub fn stream_zip_from_s3(storage: NeonStorageClient, entries: Vec<ZipEntrySpec>) -> Body {
    let (writer, reader) = tokio::io::duplex(64 * 1024);

    tokio::spawn(async move {
        let mut zip_writer = ZipFileWriter::with_tokio(writer);
        for entry in entries {
            match storage.get_byte_stream(&entry.object_key).await {
                Ok(mut byte_stream) => {
                    let builder = ZipEntryBuilder::new(entry.filename.into(), Compression::Stored);
                    match zip_writer.write_entry_stream(builder).await {
                        Ok(mut entry_writer) => {
                            let mut failed = false;
                            while let Some(chunk_res) = byte_stream.next().await {
                                match chunk_res {
                                    Ok(chunk) => {
                                        if let Err(e) = entry_writer.write_all(&chunk).await {
                                            tracing::warn!(error = %e, "ZIP client disconnected during stream");
                                            failed = true;
                                            break;
                                        }
                                    }
                                    Err(e) => {
                                        tracing::warn!(error = %e, key = %entry.object_key, "S3 stream error during ZIP");
                                        failed = true;
                                        break;
                                    }
                                }
                            }
                            if failed {
                                break;
                            }
                            if let Err(e) = entry_writer.close().await {
                                tracing::warn!(error = %e, "Failed closing ZIP entry");
                                break;
                            }
                        }
                        Err(e) => {
                            tracing::warn!(error = %e, "Failed opening ZIP entry stream");
                            break;
                        }
                    }
                }
                Err(e) => {
                    tracing::warn!(error = %e, key = %entry.object_key, "Skipping missing object in ZIP export");
                }
            }
        }
        if let Err(e) = zip_writer.close().await {
            tracing::warn!(error = %e, "Failed finalizing ZIP archive stream");
        }
    });

    Body::from_stream(ReaderStream::new(reader))
}
