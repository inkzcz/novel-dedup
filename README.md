# Novel Duplicate Finder (`novel-dedup`)

面向 NAS（极空间 ZOS / 群晖 DSM / 飞牛 fnOS / 威联通 / Unraid 等）设计的轻量级 **`.txt` 纯文本小说可视化查重与安全隔离清理** Docker 应用。交互体验参考 Video Duplicate Finder（Web 界面分组可视化对比 + 智能推荐保留 + 安全批量移动）。

> **纯粹轻量**：100% 基于 Python 3.11+ 标准库构建，**零第三方运行时依赖、零爬虫依赖、零视频/图像处理依赖、零外部 CDN 依赖**（局域网纯离线秒开，导出 `.tar` 镜像仅 ~43MB）。

---

## 核心特性

1. **中文小说与论坛文本专项清洗**
   - 自动识别 `UTF-8`、`UTF-8-BOM`、`GB18030 (GBK/GB2312)`、`UTF-16` 编码；
   - 计算指纹前自动剥离空白符、零宽字符，以及 Discuz! 常见的 `本帖最后由 ... 于 ... 编辑`、`本主题由 ... 审核通过/移动/高亮`、`下载附件 (...) 保存到相册` 等版务干扰行（兼容简繁体与行内粘连，并对无换行超长单行做 $O(1)$ 首尾窗口截断防正则回溯）。
2. **双模式重复识别 + 离线简繁通配 + 防传递误删保护**
   - **纯本地离线简繁通配查重**：内置 2,499 组繁简汉字、港台常见异体字（如 `後/裏/臺/劍/發/乾/著/瞭`）及繁体引号（`「」『』`）对称归一化映射（按需懒加载并在空闲时卸载，0 常驻内存开销，**绝不修改原始小说文件**，列表与对比弹窗仍保留真实路径、原文件名及原简繁字形摘要）；
   - **完全重复组（含 100% 无损包含子集）**：清洗与可选简繁归一化后正文 `SHA-256` 100% 一致的副本，以及组内所有重复项均 **100% 完全包含于推荐保留项**的无损旧版/子集，统一归入「完全重复组」（支持底部一键勾选全部“完全重复”项安全清理）；
   - **高相似 / 新旧包含组**：基于跨进程确定性 `64-bit BLAKE2b` 内容定义切块（CDC，抗局部增删偏移）+ 探针子串复核，精准识别存在部分差异或非 100% 包含的连载/校对版本；
   - **智能推荐保留与星型覆盖校验**：每组优先推荐保留**有效字数最多、无解码乱码、UTF-8 编码、文件名不含 `(1)/副本/copy`** 的版本，并强制校验组内每个重复项均被该组推荐保留项直接覆盖，杜绝 `A-C-B` 残缺传递误删。
3. **10 万+ 大规模书库低内存引擎与断点续传**
   - 采用 `SlimEntry` 紧凑内存模型 + SQLite 批量事务持久化指纹仓（每 500 文件或 15 秒批量提交，严禁逐文件写盘/`fsync`），消除周期性滚雪球重聚类；
   - **原子快照与中断恢复**：页面刷新或容器意外重启后自动恢复上次扫描结果与未完成状态；支持选择 **「接着断点继续扫描」**（基于 `size + mtime_ns` 秒级跳过未变更已扫文件、自动剔除已清理/已删文件）或 **「重新全量扫描」**。
4. **类 VDF 单页 WebUI、TXT 全文直开对比与零永久删除安全隔离**
   - 支持直接在新标签页打开完整 `.txt` 原文（自动将 `GB18030/GBK/UTF-16` 转为 `UTF-8` 展示防乱码，不修改磁盘原文件），并提供**全屏双栏 TXT 全文并排对比阅读器**（支持独立标签页 `/compare` 全屏对比、左右同步滚动、差异行高亮、一键跳至首处差异/短版末尾、章节对齐跳转与跨简繁全文检索）；
   - **绝不直接永久删除**：批量清理时按**原相对目录结构**移动至隔离回收目录（同名冲突自动附加时间戳防覆盖），提供实时移动进度条与标准六十进制计时（`59s -> 1m 00s`），记录 `.jsonl` + `.log` 双格式审计日志并支持**网页一键无损还原**。

---

## 快速部署

### 方式一：Docker Compose 启动（推荐通用 NAS / Linux）

1. 克隆仓库并进入目录：
   ```bash
   git clone https://github.com/inkzcz/novel-dedup.git
   cd novel-dedup
   ```
2. 编辑 `docker-compose.yml`：
   - 若直接本地源码构建：取消 `build:` 注释并注释掉 `pull_policy: never`；
   - 将 `volumes:` 中的两个宿主机路径分别修改为你的**小说根目录**与**隔离回收目录**（两目录不可相同）：
     ```yaml
     volumes:
       - /your/nas/path/to/novels:/data/novels
       - /your/nas/path/to/quarantine:/data/quarantine
     ```
3. 启动服务：
   ```bash
   docker compose up -d --build
   ```
4. 浏览器访问 `http://<NAS局域网IP>:8080`。

---

### 方式二：导出离线 `.tar` 镜像包导入极空间（ZOS）

适合不方便在 NAS 上直接联网构建的场景，可在 Windows 开发机上一键导出带版本号的离线镜像包：

```powershell
# 构建 Intel/AMD x86_64 架构镜像（适用于极空间 Z4Pro / Z423 / Z4S / T2S / P8 等）
powershell -ExecutionPolicy Bypass -File .\export_image.ps1

# 若极空间为 ARM 架构（如 Z2Pro / Z2S / Q2C 等），指定 -Arch arm64：
powershell -ExecutionPolicy Bypass -File .\export_image.ps1 -Arch arm64
```

脚本会自动读取 `app.py` 中的版本号并生成 `novel-dedup-v<版本号>-amd64.tar`（仅包含单一版本标签 `novel-dedup:v<版本号>`，避免导入极空间后出现 `latest` 与版本号两个重复镜像）：
1. 将生成的 `.tar` 上传至极空间个人空间；
2. 打开极空间 **Docker -> 镜像 -> 本地镜像 -> 从极空间导入**；
3. 使用 `docker-compose.yml`（通过极空间 Compose 编辑器的「查询路径」填入小说目录和隔离目录真实路径）或直接在图形向导中添加容器：
   - 挂载卷 1：小说文件夹 -> `/data/novels`（读写）
   - 挂载卷 2：隔离回收文件夹 -> `/data/quarantine`（读写）
   - 端口映射：`8080:8080`
   - 内存限制：建议 `512MB` ~ `1024MB`（若开启极空间「性能限制」，请勿保留过低的默认 128MB/256MB 挡位）。

---

### 方式三：本地 Python 直接运行（免 Docker）

需要 Python 3.11 或更高版本（无需 `pip install` 任何第三方包）：

```bash
python app.py --scan-dir ./novels --quarantine-dir ./quarantine --port 8080
```

---

## 环境变量说明

| 环境变量 | 默认值 | 说明 |
| :--- | :--- | :--- |
| `HOST` | `0.0.0.0` | HTTP 服务监听地址 |
| `PORT` | `8080` | HTTP 服务监听端口 |
| `SCAN_DIR` | `/data/novels` | 待扫描的 `.txt` 小说根目录 |
| `QUARANTINE_DIR` | `/data/quarantine` | 安全隔离回收根目录（同时默认承载 `.dedup_state/` 状态快照库） |
| `STATE_DIR` | `<QUARANTINE_DIR>/.dedup_state` | 可选自定义扫描状态、断点 SQLite 指纹库与运行历史持久化目录 |
| `DEFAULT_CONTAINMENT_THRESHOLD` | `0.80` | WebUI 默认新旧版包含度阈值（`0.50` ~ `0.99`） |
| `DEFAULT_SIMILARITY_THRESHOLD` | `0.75` | WebUI 默认整体相似度阈值（`0.50` ~ `0.99`） |
| `DEFAULT_MIN_CHARS` | `80` | 参与高相似/包含聚类的最低有效字数（低于此值仅做 100% 完全重复匹配） |
| `ENABLE_TRAD_TO_SIMP` | `1` | 是否默认开启离线简体/繁体归一化查重（`1`/`true` 开启，`0`/`false` 关闭；亦支持通过 `--enable-t2s` / `--disable-t2s`、WebUI 开关或 `POST /api/scan/start` 中的 `enable_t2s` 参数按次覆盖） |
| `MAX_FILE_SIZE_MB` | `50` | 单个 `.txt` 最大扫描体积上限（MB），超出将安全跳过防爆内存 |
| `IDLE_CACHE_TTL_SEC` | `600` | 无任务空闲达到该秒数（默认 10 分钟）后自动卸载内存分组快照与繁简转换表并调用 `malloc_trim` 归还物理页（磁盘快照完整保留，下次打开页面透明重载；设 `0` 禁用） |
| `APP_VERSION` | `1.6.0` | WebUI 顶部显示的服务版本号 |

---

## 结果查询与“按相似度排序”接口说明

`GET /api/scan/results` 在保持无参调用 100% 向后兼容的基础上，支持候选集预过滤与多维确定性排序参数：

```http
GET /api/scan/results?sort_by=similarity&order=desc&group_type=all&min_similarity=0.80&q=关键词
```

- `sort_by`（可选，默认 `default`）：
  - `default`：原有默认排序（完全重复组优先 -> 可释放空间 -> 最大有效字数）；
  - `similarity`：**按组最高相似度/包含度 (`max_similarity`) 排序**；
  - `bytes` / `chars` / `count`：按可释放空间 / 最大有效字数 / 组内文件数排序。
- `order`（可选，默认 `desc`）：`desc`（从高到低，默认相似度高在前）或 `asc`（从低到高）。
- `group_type`（可选，默认 `all`）：`all` | `exact` | `similar`。
- `min_similarity`（可选，`0.0` ~ `1.0`）：过滤最低相似度阈值。
- `q`（可选）：按文件名、相对路径或首尾摘要关键字预过滤。
- **同分确定性 Tie-Breaker 规则**（避免排序结果顺序抖动）：当主排序分值相同时，固定依次按 `完全重复组优先 -> 可释放字节降序 -> 最大有效字数降序 -> 组内文件数降序 -> 推荐保留项相对路径字典序升序` 决出唯一全序。
- **手动释放空闲缓存接口**：`POST /api/cache/release` 可在空闲态立即卸载内存分组列表并回收空闲堆页（`GET /api/health` 亦返回实时 `rss_mb` 与 `groups_cached_in_ram` 状态）。

---

## 持久化与安全审计文件说明

服务运行期间不会改动任何未勾选的小说原文件，持久化数据统一存放在 `<QUARANTINE_DIR>` 下：
- `<QUARANTINE_DIR>/<原相对子目录>/<文件名>.txt`：被安全移入隔离区的重复文件（同名自动追加时间戳防覆盖）；
- `<QUARANTINE_DIR>/cleanup_operations.jsonl` & `.log`：隔离移动与一键还原的完整审计日志；
- `<QUARANTINE_DIR>/.dedup_state/fingerprint_cache.sqlite3`：批量持久化的确定性切块指纹库（用于断点续传）；
- `<QUARANTINE_DIR>/.dedup_state/scan_state.json` & `scan_groups_snapshot.json`：原子写入的扫描状态与最新分组快照；
- `<QUARANTINE_DIR>/.dedup_state/scan_history.jsonl` & `.log`：扫描启动、断点续扫、阶段快照与异常中断恢复历史记录。

---

## License

[MIT License](./LICENSE)
