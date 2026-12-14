# MorphoView

[English](#english) | [中文说明](#中文说明)

---

<a id="english"></a>
## English

**MorphoView** is an ultra-fast, single-binary, 100% offline **Rust** viewer for image & nuclear-mask **Apache Parquet** datasets (such as Hugging Face pathology benchmarks: PanNuke, Lizard/CoNIC, MoNuSeg, MoNuSAC, and general vision Parquet tables).

Zero MongoDB, zero Python runtime, zero pre-extraction to disk, zero telemetry, zero commercial upsells.

### Key Features
- **Single ~10 MB Executable**: Drop one or multiple `.parquet` files or folders onto `morphoview.exe` / the browser window, or pick multiple files from the native OS dialog.
- **Zero Disk Extraction**: Reads Parquet footers & scalar metadata only on open (`~1.1s` for 10 files / 13,243 images), then streams raw image bytes and renders nuclear masks on-demand in memory with LRU caching.
- **Full Codec & Schema Support**:
  - `SNAPPY`, `ZSTD`, `GZIP` Parquet compression;
  - Hugging Face `struct<bytes, path>` + `list<struct>` instance mask arrays (PanNuke, MoNuSeg, MoNuSAC);
  - Raw `binary` image + uint8/uint16 PNG or `.npy` label maps (Lizard/CoNIC).
- **Multi-Core Mask Rendering (`rayon`)**: Instant toggle between **Raw**, **1-px Instance Contour**, **Translucent Multi-Color Fill**, and **Side-by-Side Split**, with live opacity slider, zoom/pan lightbox, and keyboard shortcuts (`Space`, `←/→`, `Esc`).
- **Bilingual UI (`EN / 中文`) & Portable History**: One-click instant Chinese/English UI toggle persisted in browser storage, plus automatic recent history saved in `morphoview_history.json` beside the executable.
- **Privacy First**: Strictly `127.0.0.1` loopback, zero external CDN assets, zero analytics/cookies.

### Quick Start

**Option 1: Prebuilt Windows Binary (Recommended)**
Download `MorphoView-v1.0.1-windows-x86_64.exe` from [GitHub Releases](https://github.com/henry-97/MorphoView/releases) and double-click to launch (`http://127.0.0.1:10866`, auto-switches port if busy, and automatically exits & releases the port 10s after the last browser tab closes).

**Option 2: Build from Source (Rust 1.80+)**
```bash
git clone https://github.com/henry-97/MorphoView.git
cd MorphoView
cargo build --release

# Launch cleanly with Welcome & History UI
./target/release/morphoview

# Or open one or more Parquet files / directories directly
./target/release/morphoview --port 10866 "/path/to/dataset.parquet"
```

### License
Licensed under the **GNU General Public License v3.0 (GPL-3.0)** — see [LICENSE](LICENSE).

---

<a id="中文说明"></a>
## 中文说明

**MorphoView** 是一款基于 **Rust** 编写的单文件、零依赖、100% 离线高速 **Parquet 图像与细胞核掩膜浏览器**（原生适配 PanNuke、Lizard/CoNIC、MoNuSeg、MoNuSAC 等 Hugging Face 病理数据集及通用视觉 Parquet 文件）。

**无 MongoDB、无 Python 环境、不解压碎图落盘、零 Cookie/遥测弹窗、零商业推广按钮。**

### 核心特性
- **单文件仅 ~10 MB**：打开即用，不主动扫描硬盘；支持一次性拖入**单个或多个 `.parquet` 文件**（拖到 `morphoview.exe` 或浏览器窗口），或通过页面内系统多选文件/文件夹对话框零拷贝打开。
- **自动保存历史路径**：所有打开过的本地文件与文件夹自动记录在同目录 `morphoview_history.json` 中，下次启动首页与顶栏一键秒开，也可随时删除单条记录。
- **零解压流式加载**：打开时仅读取 Parquet 页脚与轻量元数据（10 个文件共 13,243 张图仅需 ~1.1 秒），翻到哪一页才用 Rust `rayon` 全核按需内存解码原图与核轮廓，配内存 LRU 缓存。
- **全格式兼容**：原生支持 `SNAPPY` / `ZSTD` / `GZIP` 压缩，自动识别 Hugging Face `struct<bytes>` + `instances` 掩膜列表与 Lizard `binary` + `inst`（16 位 PNG / `.npy`）标签图。
- **专注科研看图体验**：
  - 支持 **原图 / 1px 实例核轮廓 / 多彩半透明填充 / 原图标注并排对比**、实时透明度滑块、列数调节、深浅色主题与 **中/英文界面一键切换**、组织/关键词过滤；
  - 点击放大支持 **滚轮缩放、左键拖拽平移、`Space` 瞬切核标注、`←/→` 翻图、`Esc` 关闭**。

### 快速开始

- **直接下载使用（推荐）**：前往 [GitHub Releases](https://github.com/henry-97/MorphoView/releases) 下载单文件 `MorphoView-v1.0.1-windows-x86_64.exe`，双击即开（默认 `10866`，端口被占自动顺延；关闭全部浏览器窗口 10 秒后自动退出并释放端口，也可直接关命令行窗或按 `Ctrl+C` 立即停止）。
- **源码编译（Rust 1.80+）**：`cargo build --release`

### 更多中文文档
- 使用手册与快捷键：[docs/使用指南.md](docs/使用指南.md)
- 技术架构与实测性能：[docs/架构与性能说明.md](docs/架构与性能说明.md)

### 开源协议
本项目采用 **GNU General Public License v3.0 (GPL-3.0)** 协议开源，详见 [LICENSE](LICENSE)。
