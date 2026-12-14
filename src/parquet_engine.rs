use std::collections::hash_map::DefaultHasher;
use std::collections::HashMap;
use std::hash::{Hash, Hasher};
use std::fs::File;
use std::io::Cursor;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use anyhow::{anyhow, Context, Result};
use arrow_array::{
    Array, BinaryArray, GenericListArray, Int32Array, Int64Array, LargeBinaryArray,
    LargeStringArray, StringArray, StructArray,
};
use arrow_schema::DataType;
use image::{ImageFormat, Rgba, RgbaImage};
use lru::LruCache;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ProjectionMask;
use rayon::prelude::*;
use serde::Serialize;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum MaskKind {
    InstancesList,
    InstBinary,
    None,
}

#[derive(Debug, Clone, Serialize)]
pub struct RowMeta {
    pub row: usize,
    pub id: Option<String>,
    pub patient: Option<String>,
    pub tissue: Option<i64>,
    pub source_split: Option<String>,
    pub n_nuclei: Option<usize>,
}

#[derive(Debug, Clone, Serialize)]
pub struct DatasetInfo {
    pub id: String,
    pub name: String,
    pub folder: String,
    pub path: String,
    pub num_rows: usize,
    pub num_row_groups: usize,
    pub file_size_mb: f64,
    pub mask_kind: MaskKind,
    pub columns: Vec<String>,
    pub tissues: Vec<i64>,
    pub patients: Vec<String>,
}

#[derive(Clone)]
pub struct RenderedMasks {
    pub contour_png: Arc<Vec<u8>>,
    pub fill_png: Arc<Vec<u8>>,
    pub n_nuclei: usize,
    pub width: u32,
    pub height: u32,
}

pub struct ParquetDataset {
    pub info: DatasetInfo,
    pub path: PathBuf,
    pub rg_offsets: Vec<(usize, usize)>, // (start_row, row_count)
    pub image_col_idx: Option<usize>,
    pub mask_col_idx: Option<usize>,
    pub rows: Vec<RowMeta>,
    // In-memory LRU caches (ZERO disk extraction!)
    image_cache: Mutex<LruCache<usize, Arc<Vec<u8>>>>,
    mask_cache: Mutex<LruCache<usize, RenderedMasks>>,
}

impl ParquetDataset {
    pub fn open(path: &Path, id: String) -> Result<Self> {
        let file = File::open(path).with_context(|| format!("Cannot open {}", path.display()))?;
        let file_size_mb = (file.metadata()?.len() as f64) / (1024.0 * 1024.0);
        let builder = ParquetRecordBatchReaderBuilder::try_new(file)?;
        let metadata = builder.metadata().clone();
        let arrow_schema = builder.schema().clone();

        let num_row_groups = metadata.num_row_groups();
        let mut rg_offsets = Vec::with_capacity(num_row_groups);
        let mut cursor = 0usize;
        for rg_idx in 0..num_row_groups {
            let cnt = metadata.row_group(rg_idx).num_rows() as usize;
            rg_offsets.push((cursor, cnt));
            cursor += cnt;
        }
        let num_rows = cursor;

        let columns: Vec<String> = arrow_schema.fields().iter().map(|f| f.name().clone()).collect();
        let image_col_idx = arrow_schema.fields().iter().position(|f| f.name() == "image");
        let (mask_col_idx, mask_kind) = if let Some(idx) = arrow_schema.fields().iter().position(|f| f.name() == "instances") {
            (Some(idx), MaskKind::InstancesList)
        } else if let Some(idx) = arrow_schema.fields().iter().position(|f| f.name() == "inst") {
            (Some(idx), MaskKind::InstBinary)
        } else {
            (None, MaskKind::None)
        };

        // Fast lightweight metadata scan: ONLY read tiny scalar/list columns (skip giant image/mask blobs!)
        let mut meta_root_indices = Vec::new();
        for want in ["id", "patient", "tissue", "source_split", "categories"] {
            if let Some(i) = arrow_schema.fields().iter().position(|f| f.name() == want) {
                meta_root_indices.push(i);
            }
        }

        let mut rows: Vec<RowMeta> = (0..num_rows)
            .map(|r| RowMeta {
                row: r,
                id: None,
                patient: None,
                tissue: None,
                source_split: None,
                n_nuclei: None,
            })
            .collect();

        if !meta_root_indices.is_empty() && num_rows > 0 {
            let mask = ProjectionMask::roots(builder.parquet_schema(), meta_root_indices.clone());
            let reader = builder.with_projection(mask).with_batch_size(1024).build()?;
            let mut row_i = 0usize;
            for batch_res in reader {
                let batch = batch_res?;
                let n = batch.num_rows();
                let id_col = batch.column_by_name("id");
                let pat_col = batch.column_by_name("patient");
                let tis_col = batch.column_by_name("tissue");
                let spl_col = batch.column_by_name("source_split");
                let cat_col = batch.column_by_name("categories");

                for i in 0..n {
                    let rm = &mut rows[row_i];
                    if let Some(c) = id_col {
                        rm.id = read_string_at(c.as_ref(), i);
                    }
                    if let Some(c) = pat_col {
                        rm.patient = read_string_at(c.as_ref(), i);
                    }
                    if let Some(c) = tis_col {
                        rm.tissue = read_i64_at(c.as_ref(), i);
                    }
                    if let Some(c) = spl_col {
                        rm.source_split = read_string_at(c.as_ref(), i);
                    }
                    if let Some(c) = cat_col {
                        rm.n_nuclei = read_list_len_at(c.as_ref(), i);
                    }
                    row_i += 1;
                }
            }
        }

        let mut tissues: Vec<i64> = rows.iter().filter_map(|r| r.tissue).collect();
        tissues.sort_unstable();
        tissues.dedup();

        let mut patients: Vec<String> = rows.iter().filter_map(|r| r.patient.clone()).collect();
        patients.sort();
        patients.dedup();

        let folder = path
            .parent()
            .and_then(|p| p.file_name())
            .map(|s| s.to_string_lossy().to_string())
            .unwrap_or_default();
        let name = path
            .file_name()
            .map(|s| s.to_string_lossy().to_string())
            .unwrap_or_else(|| "unknown.parquet".into());

        let info = DatasetInfo {
            id,
            name,
            folder,
            path: path.to_string_lossy().to_string(),
            num_rows,
            num_row_groups,
            file_size_mb: (file_size_mb * 10.0).round() / 10.0,
            mask_kind,
            columns,
            tissues,
            patients,
        };

        Ok(Self {
            info,
            path: path.to_path_buf(),
            rg_offsets,
            image_col_idx,
            mask_col_idx,
            rows,
            image_cache: Mutex::new(LruCache::new(NonZeroUsize::new(512).unwrap())),
            mask_cache: Mutex::new(LruCache::new(NonZeroUsize::new(256).unwrap())),
        })
    }

    fn locate_row_group(&self, row: usize) -> Result<(usize, usize)> {
        if row >= self.info.num_rows {
            return Err(anyhow!("Row {} out of bounds (num_rows={})", row, self.info.num_rows));
        }
        let idx = self.rg_offsets.partition_point(|&(start, cnt)| start + cnt <= row);
        let (start, _) = self.rg_offsets[idx];
        Ok((idx, row - start))
    }

    pub fn get_image_bytes(&self, row: usize) -> Result<Arc<Vec<u8>>> {
        if let Some(hit) = self.image_cache.lock().unwrap().get(&row).cloned() {
            return Ok(hit);
        }
        let col_idx = self.image_col_idx.ok_or_else(|| anyhow!("No 'image' column in parquet"))?;
        let (rg_idx, local_offset) = self.locate_row_group(row)?;
        let (rg_start, rg_cnt) = self.rg_offsets[rg_idx];

        let file = File::open(&self.path)?;
        let builder = ParquetRecordBatchReaderBuilder::try_new(file)?;
        let mask = ProjectionMask::roots(builder.parquet_schema(), [col_idx]);
        let reader = builder
            .with_projection(mask)
            .with_row_groups(vec![rg_idx])
            .with_batch_size(rg_cnt.max(1))
            .build()?;

        let mut target: Option<Arc<Vec<u8>>> = None;
        let mut cur = rg_start;
        // Cache entire row group (if <= 128 rows, e.g. PanNuke 100 rows/rg) so next 99 images serve in <0.1ms!
        let cache_whole_rg = rg_cnt <= 128;
        let mut to_cache: Vec<(usize, Arc<Vec<u8>>)> = Vec::new();

        for batch_res in reader {
            let batch = batch_res?;
            let col = batch.column(0);
            for i in 0..batch.num_rows() {
                let abs_row = cur + i;
                if cache_whole_rg || abs_row == row {
                    if let Some(bytes) = extract_image_bytes_at(col.as_ref(), i) {
                        let arc = Arc::new(bytes);
                        if abs_row == row {
                            target = Some(arc.clone());
                        }
                        to_cache.push((abs_row, arc));
                    }
                }
            }
            cur += batch.num_rows();
        }

        if !to_cache.is_empty() {
            let mut lru = self.image_cache.lock().unwrap();
            for (r, b) in to_cache {
                lru.put(r, b);
            }
        }
        target.ok_or_else(|| anyhow!("Failed to read image at row {} (rg={}, local={})", row, rg_idx, local_offset))
    }

    pub fn get_rendered_masks(&self, row: usize) -> Result<RenderedMasks> {
        if let Some(hit) = self.mask_cache.lock().unwrap().get(&row).cloned() {
            return Ok(hit);
        }
        let col_idx = self.mask_col_idx.ok_or_else(|| anyhow!("No mask column in parquet"))?;
        let (rg_idx, local_offset) = self.locate_row_group(row)?;
        let (_, rg_cnt) = self.rg_offsets[rg_idx];

        let file = File::open(&self.path)?;
        let builder = ParquetRecordBatchReaderBuilder::try_new(file)?;
        let mask = ProjectionMask::roots(builder.parquet_schema(), [col_idx]);
        let reader = builder
            .with_projection(mask)
            .with_row_groups(vec![rg_idx])
            .with_batch_size(rg_cnt.max(1))
            .build()?;

        let mut seen = 0usize;
        let mut rendered: Option<RenderedMasks> = None;
        for batch_res in reader {
            let batch = batch_res?;
            let n = batch.num_rows();
            if local_offset >= seen && local_offset < seen + n {
                let idx_in_batch = local_offset - seen;
                let col = batch.column(0);
                rendered = Some(match self.info.mask_kind {
                    MaskKind::InstancesList => {
                        let mask_blobs = extract_instances_list_at(col.as_ref(), idx_in_batch)?;
                        render_from_instance_pngs(&mask_blobs, || self.get_image_dims(row))?
                    }
                    MaskKind::InstBinary => {
                        let raw = extract_image_bytes_at(col.as_ref(), idx_in_batch)
                            .ok_or_else(|| anyhow!("Missing 'inst' bytes at row {}", row))?;
                        render_from_label_blob(&raw)?
                    }
                    MaskKind::None => return Err(anyhow!("Dataset has no masks")),
                });
                break;
            }
            seen += n;
        }

        let out = rendered.ok_or_else(|| anyhow!("Row {} not found in row group {}", row, rg_idx))?;
        self.mask_cache.lock().unwrap().put(row, out.clone());
        Ok(out)
    }

    fn get_image_dims(&self, row: usize) -> Result<(u32, u32)> {
        let bytes = self.get_image_bytes(row)?;
        let img = image::load_from_memory(&bytes)?;
        Ok((img.width(), img.height()))
    }
}

fn read_string_at(arr: &dyn Array, i: usize) -> Option<String> {
    if arr.is_null(i) {
        return None;
    }
    if let Some(a) = arr.as_any().downcast_ref::<StringArray>() {
        return Some(a.value(i).to_string());
    }
    if let Some(a) = arr.as_any().downcast_ref::<LargeStringArray>() {
        return Some(a.value(i).to_string());
    }
    None
}

fn read_i64_at(arr: &dyn Array, i: usize) -> Option<i64> {
    if arr.is_null(i) {
        return None;
    }
    if let Some(a) = arr.as_any().downcast_ref::<Int64Array>() {
        return Some(a.value(i));
    }
    if let Some(a) = arr.as_any().downcast_ref::<Int32Array>() {
        return Some(a.value(i) as i64);
    }
    None
}

fn read_list_len_at(arr: &dyn Array, i: usize) -> Option<usize> {
    if arr.is_null(i) {
        return None;
    }
    if let Some(a) = arr.as_any().downcast_ref::<GenericListArray<i32>>() {
        return Some(a.value(i).len());
    }
    if let Some(a) = arr.as_any().downcast_ref::<GenericListArray<i64>>() {
        return Some(a.value(i).len());
    }
    None
}

fn extract_binary_at(arr: &dyn Array, i: usize) -> Option<Vec<u8>> {
    if arr.is_null(i) {
        return None;
    }
    if let Some(a) = arr.as_any().downcast_ref::<BinaryArray>() {
        return Some(a.value(i).to_vec());
    }
    if let Some(a) = arr.as_any().downcast_ref::<LargeBinaryArray>() {
        return Some(a.value(i).to_vec());
    }
    None
}

fn extract_image_bytes_at(arr: &dyn Array, i: usize) -> Option<Vec<u8>> {
    if arr.is_null(i) {
        return None;
    }
    if let Some(b) = extract_binary_at(arr, i) {
        return Some(b);
    }
    if let Some(st) = arr.as_any().downcast_ref::<StructArray>() {
        if let Some(bytes_col) = st.column_by_name("bytes") {
            return extract_binary_at(bytes_col.as_ref(), i);
        }
    }
    None
}

fn extract_instances_list_at(arr: &dyn Array, i: usize) -> Result<Vec<Vec<u8>>> {
    let sub: arrow_array::ArrayRef = match arr.data_type() {
        DataType::List(_) => arr
            .as_any()
            .downcast_ref::<GenericListArray<i32>>()
            .ok_or_else(|| anyhow!("Expected ListArray"))?
            .value(i),
        DataType::LargeList(_) => arr
            .as_any()
            .downcast_ref::<GenericListArray<i64>>()
            .ok_or_else(|| anyhow!("Expected LargeListArray"))?
            .value(i),
        other => return Err(anyhow!("Unsupported instances type: {:?}", other)),
    };
    let mut out = Vec::with_capacity(sub.len());
    for k in 0..sub.len() {
        if let Some(b) = extract_image_bytes_at(sub.as_ref(), k) {
            out.push(b);
        }
    }
    Ok(out)
}

fn render_from_instance_pngs<F>(blobs: &[Vec<u8>], fallback_dims: F) -> Result<RenderedMasks>
where
    F: FnOnce() -> Result<(u32, u32)>,
{
    if blobs.is_empty() {
        let (w, h) = fallback_dims().unwrap_or((256, 256));
        let empty = encode_rgba_png(&RgbaImage::new(w, h))?;
        let arc = Arc::new(empty);
        return Ok(RenderedMasks {
            contour_png: arc.clone(),
            fill_png: arc,
            n_nuclei: 0,
            width: w,
            height: h,
        });
    }

    // Parallel decode all individual instance masks using Rayon!
    let decoded: Vec<(u32, u32, Vec<u8>)> = blobs
        .par_iter()
        .filter_map(|b| {
            let img = image::load_from_memory(b).ok()?.to_luma8();
            let (w, h) = img.dimensions();
            Some((w, h, img.into_raw()))
        })
        .collect();

    if decoded.is_empty() {
        let (w, h) = fallback_dims().unwrap_or((256, 256));
        let empty = encode_rgba_png(&RgbaImage::new(w, h))?;
        let arc = Arc::new(empty);
        return Ok(RenderedMasks {
            contour_png: arc.clone(),
            fill_png: arc,
            n_nuclei: 0,
            width: w,
            height: h,
        });
    }

    let (w, h) = (decoded[0].0, decoded[0].1);
    let len = (w as usize) * (h as usize);
    let mut label_map = vec![0u32; len];
    for (idx, (mw, mh, raw)) in decoded.iter().enumerate() {
        if *mw != w || *mh != h {
            continue;
        }
        let lid = (idx + 1) as u32;
        for (dst, &v) in label_map.iter_mut().zip(raw.iter()) {
            if v > 0 {
                *dst = lid;
            }
        }
    }
    render_label_map(&label_map, w, h, decoded.len())
}

fn render_from_label_blob(raw: &[u8]) -> Result<RenderedMasks> {
    // 1. Check numpy .npy magic (\x93NUMPY)
    if raw.len() > 10 && &raw[0..6] == b"\x93NUMPY" {
        if let Ok((labels, w, h)) = parse_simple_npy_2d(raw) {
            let n_nuc = count_nonzero_unique(&labels);
            return render_label_map(&labels, w, h, n_nuc);
        }
    }
    // 2. Decode as PNG/TIFF (supports 16-bit uint16 Lizard instance maps and 8-bit maps!)
    let dyn_img = image::load_from_memory(raw)?;
    let (w, h) = (dyn_img.width(), dyn_img.height());
    let labels: Vec<u32> = match dyn_img {
        image::DynamicImage::ImageLuma16(g) => g.into_raw().into_iter().map(|v| v as u32).collect(),
        image::DynamicImage::ImageLumaA16(g) => g.pixels().map(|p| p[0] as u32).collect(),
        image::DynamicImage::ImageRgb16(g) => g.pixels().map(|p| p[0] as u32).collect(),
        other => other.to_luma8().into_raw().into_iter().map(|v| v as u32).collect(),
    };
    let n_nuc = count_nonzero_unique(&labels);
    render_label_map(&labels, w, h, n_nuc)
}

fn parse_simple_npy_2d(raw: &[u8]) -> Result<(Vec<u32>, u32, u32)> {
    let major = raw[6];
    let (hdr_len, hdr_start) = if major == 1 {
        (u16::from_le_bytes([raw[8], raw[9]]) as usize, 10usize)
    } else {
        (u32::from_le_bytes([raw[8], raw[9], raw[10], raw[11]]) as usize, 12usize)
    };
    let hdr = std::str::from_utf8(&raw[hdr_start..hdr_start + hdr_len])?;
    let data = &raw[hdr_start + hdr_len..];

    // Parse shape: (H, W)
    let sh_pos = hdr.find("'shape':").ok_or_else(|| anyhow!("No shape in npy"))?;
    let lp = hdr[sh_pos..].find('(').ok_or_else(|| anyhow!("No ("))? + sh_pos + 1;
    let rp = hdr[lp..].find(')').ok_or_else(|| anyhow!("No )"))? + lp;
    let dims: Vec<usize> = hdr[lp..rp]
        .split(',')
        .filter_map(|s| s.trim().parse::<usize>().ok())
        .collect();
    if dims.len() < 2 {
        return Err(anyhow!("Not 2D npy"));
    }
    let (h, w) = (dims[0] as u32, dims[1] as u32);
    let n = (h as usize) * (w as usize);

    let out: Vec<u32> = if hdr.contains("<u2") || hdr.contains("<i2") {
        data.chunks_exact(2).take(n).map(|c| u16::from_le_bytes([c[0], c[1]]) as u32).collect()
    } else if hdr.contains("<i4") || hdr.contains("<u4") {
        data.chunks_exact(4).take(n).map(|c| u32::from_le_bytes([c[0], c[1], c[2], c[3]])).collect()
    } else if hdr.contains("<i8") || hdr.contains("<u8") {
        data.chunks_exact(8).take(n).map(|c| u64::from_le_bytes([c[0], c[1], c[2], c[3], c[4], c[5], c[6], c[7]]) as u32).collect()
    } else if hdr.contains("|u1") || hdr.contains("|i1") {
        data.iter().take(n).map(|&b| b as u32).collect()
    } else {
        return Err(anyhow!("Unsupported npy dtype: {}", hdr));
    };
    Ok((out, w, h))
}

fn count_nonzero_unique(labels: &[u32]) -> usize {
    let mut vals: Vec<u32> = labels.iter().copied().filter(|&v| v > 0).collect();
    vals.sort_unstable();
    vals.dedup();
    vals.len()
}

// High-contrast, colorblind-safe crisp palette for distinct adjacent nuclei
const PALETTE: [[u8; 3]; 10] = [
    [16, 224, 150],  // emerald
    [56, 189, 248],  // sky
    [251, 191, 36],  // amber
    [244, 114, 182], // rose
    [167, 139, 250], // violet
    [52, 211, 153],  // mint
    [251, 146, 60],  // orange
    [96, 165, 250],  // blue
    [232, 121, 249], // fuchsia
    [163, 230, 53],  // lime
];

fn render_label_map(labels: &[u32], w: u32, h: u32, n_nuclei: usize) -> Result<RenderedMasks> {
    let wu = w as usize;
    let hu = h as usize;
    let mut contour = RgbaImage::new(w, h);
    let mut fill = RgbaImage::new(w, h);

    for y in 0..hu {
        let row_off = y * wu;
        for x in 0..wu {
            let v = labels[row_off + x];
            if v == 0 {
                continue;
            }
            let col = PALETTE[(v as usize) % PALETTE.len()];
            let is_edge = (x == 0 || labels[row_off + x - 1] != v)
                || (x + 1 == wu || labels[row_off + x + 1] != v)
                || (y == 0 || labels[row_off - wu + x] != v)
                || (y + 1 == hu || labels[row_off + wu + x] != v);

            if is_edge {
                contour.put_pixel(x as u32, y as u32, Rgba([0, 238, 155, 245]));
                fill.put_pixel(x as u32, y as u32, Rgba([col[0], col[1], col[2], 235]));
            } else {
                fill.put_pixel(x as u32, y as u32, Rgba([col[0], col[1], col[2], 110]));
            }
        }
    }

    let (c_png, f_png) = rayon::join(|| encode_rgba_png(&contour), || encode_rgba_png(&fill));
    Ok(RenderedMasks {
        contour_png: Arc::new(c_png?),
        fill_png: Arc::new(f_png?),
        n_nuclei,
        width: w,
        height: h,
    })
}

fn encode_rgba_png(img: &RgbaImage) -> Result<Vec<u8>> {
    let mut buf = Cursor::new(Vec::with_capacity(8192));
    img.write_to(&mut buf, ImageFormat::Png)?;
    Ok(buf.into_inner())
}

pub fn discover_parquets(target: &Path) -> Vec<PathBuf> {
    if target.is_file() {
        return vec![target.to_path_buf()];
    }
    let mut out = Vec::new();
    for entry in walkdir::WalkDir::new(target).max_depth(3).into_iter().flatten() {
        let p = entry.path();
        if p.is_file() && p.extension().and_then(|e| e.to_str()).map(|e| e.eq_ignore_ascii_case("parquet")).unwrap_or(false) {
            out.push(p.to_path_buf());
        }
    }
    out.sort();
    out
}

pub fn dataset_id_for_path(path: &Path) -> String {
    let mut h = DefaultHasher::new();
    path.to_string_lossy().hash(&mut h);
    if let Ok(meta) = std::fs::metadata(path) {
        meta.len().hash(&mut h);
        if let Ok(mt) = meta.modified() {
            if let Ok(dur) = mt.duration_since(std::time::UNIX_EPOCH) {
                dur.as_secs().hash(&mut h);
                dur.subsec_nanos().hash(&mut h);
            }
        }
    }
    format!("ds_{:016x}", h.finish())
}

pub struct DatasetCatalog {
    pub datasets: Vec<Arc<ParquetDataset>>,
    pub by_id: HashMap<String, Arc<ParquetDataset>>,
}

impl DatasetCatalog {
    pub fn from_path(target: &Path) -> Result<Self> {
        Self::from_paths(&[target.to_path_buf()])
    }

    pub fn from_paths(targets: &[PathBuf]) -> Result<Self> {
        let mut files: Vec<PathBuf> = Vec::new();
        for t in targets {
            for p in discover_parquets(t) {
                if !files.iter().any(|x| x == &p) {
                    files.push(p);
                }
            }
        }
        if files.is_empty() {
            return Err(anyhow!("No .parquet files found in selected path(s)"));
        }
        let mut datasets = Vec::new();
        let mut by_id = HashMap::new();
        for p in &files {
            let id = dataset_id_for_path(p);
            match ParquetDataset::open(p, id.clone()) {
                Ok(ds) => {
                    let arc = Arc::new(ds);
                    by_id.insert(id, arc.clone());
                    datasets.push(arc);
                }
                Err(e) => eprintln!("[WARN] Skipping {}: {}", p.display(), e),
            }
        }
        if datasets.is_empty() {
            return Err(anyhow!("Failed to open any .parquet files"));
        }
        Ok(Self { datasets, by_id })
    }

    pub fn with_appended(existing: Option<&DatasetCatalog>, new_paths: &[PathBuf]) -> Result<Self> {
        let mut all_paths: Vec<PathBuf> = Vec::new();
        if let Some(ex) = existing {
            for d in &ex.datasets {
                all_paths.push(d.path.clone());
            }
        }
        for p in new_paths {
            for f in discover_parquets(p) {
                if !all_paths.iter().any(|x| x == &f) {
                    all_paths.push(f);
                }
            }
        }
        Self::from_paths(&all_paths)
    }
}
