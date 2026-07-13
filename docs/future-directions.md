# s3-lsm — Future Directions (TODO / spike backlog)

> 2026-07-11 腦力激盪。這些是 s3-lsm 之後或並行的進階實驗方向，源自
> [db-hardware-evolution-research](../../docs/research/db-hardware-evolution-research-2026-07.md)。
> 每項標可做性（★=需特殊硬體，★★★★★=純軟體白送）+ impress 點 + spike scope + kill criteria。
> **不要一次開多個**——s3-lsm 主線收完再挑一個。

## Tier A — s3-lsm 的直接延伸（先做這些）

### A1. S3 Express OLTP：延遲下限實驗 ★★★★★
現在建在 S3 Standard（commit 下限 ~200ms）。換 backend 到 S3 Express One Zone（個位數 ms），量「完全零磁碟 OLTP」可行邊界。
- impress：實測 WeSQL/WarpStream 押注的前沿——物件儲存能不能扛 OLTP、界線在哪
- spike：加一個 S3ExpressStore backend + 延遲/成本對照量測（延續 Phase 3 FINDINGS）
- kill：若 Express 溢價讓成本論證崩掉且延遲沒明顯改善 → 記錄結論即止
- cost cap：真 S3 Express $15

### A2. Time-travel / branching as first-class ★★★★★
s3-lsm 的不可變 manifest 天然支持 copy-on-write branch（Neon 那套）。實作 branch + point-in-time restore。
- impress：「不可變 manifest 讓 Neon 級的 branch/PITR 幾乎免費——我實作證明了」
- spike：manifest 加 parent 指標 + branch/restore API + 測試
- kill：若發現需要重寫 GC/compaction 才能支持 → 太大，退回 backlog

### A3. Crash-consistency property testing ★★★★☆
把 Phase 1 的單點 SIGKILL crash 測試系統化：property-based，在所有 commit 時點注入 crash，驗證 recovery 不變量。
- impress：verification engineering 展示——「我不是測幾個 case，我證明了 recovery 不變量在任意 crash 時點成立」
- spike：hypothesis + 可注入的 crash seam 在每個 IO 邊界
- 純軟體，是 verification-engineering-roadmap 的實踐

## Tier B — 你的 ML×storage 獨特交集（最稀有，別人複製不了）

### B1. Learned Index ★★★★☆（強烈推薦當獨立 spike repo）
小 ML 模型（RMI）取代 zone map/稀疏索引預測 key 位置。接進 SSTable 讀路徑。
- impress：**只有你做得出的組合**——storage 工程師不碰 ML、MLE 不碰內核。履歷交集直接變代碼
- spike：RMI over 排序 key → 量 learned index vs zone map 的讀放大/記憶體/在什麼分布下贏
- kill：若 learned index 在真實 workload 從不贏 zone map → 那個「為什麼不贏」本身是 finding，寫下來即止
- 陷阱：別變成「訓練一個模型」的玩具，重點是量測它贏/輸的**條件**

### B2. Learned cache admission ★★★★☆
ML 決定哪些 data 該留熱層（NVMe/RAM）vs 下沉 S3。接進未來的分層邏輯。
- impress：又一個 ML×storage 交集，且直接對應研究的「記憶體是快取、S3 是地基」分層趨勢
- spike：用 access log 訓一個 admission policy，量 vs LRU/LFU 的命中率

### B3. Vector-native storage（一石二鳥，但 scope 大）★★★★☆
為 embedding 隨機讀設計的儲存（Lance 那類）。**同時餵求職線和 culture AI 主線**（文化資產向量檢索）。
- impress：接研究的「Parquet 繼任者 / ML 資料格式」+ 你的主線
- 警告：scope 較大，別在 s3-lsm 沒收完前開

### B4. 向量庫的 LSM 課題：tombstone / GC / rebuild≈compaction ★★★★☆
ANN 索引（HNSW）的刪除跟 LSM 一樣難（刪節點破圖）→ 實務全是標記刪除＋定期重建 = tombstone + compaction 同構。s3-lsm 的 Phase 2 知識直接遷移。
- impress：量兩個沒人量的生產問題——(1) **GDPR 刪除請求後「標刪但仍可檢索到」的窗口有多長**（合規視角，殺手級）；(2) 增量插入 vs 全量重建的品質衰減/成本曲線（= tiered vs leveled 的 write amplification 分析同構）
- spike：拿一個開源 ANN 庫（hnswlib/Qdrant）注入刪除 workload，量檢索殘留窗口與重建成本
- kill：若主流庫已內建可驗證的硬刪除且窗口趨近零 → 記錄結論即止
- 相鄰：比 B3 薄很多，可當 B3 的先導 spike；也回饋 kb-benchmark 的 vector 臂

## Tier C — 需硬體或更前沿（記錄，暫不開）

### C1. 輕量編碼欄式格式 ★★★★☆
延續 ColumnStore。實作 mini 版 Vortex/FastLanes（ALP/FSST + SIMD），量解碼吞吐 vs Parquet+zstd。
- impress：「量測為什麼 Parquet 在 NVMe 時代不夠、繼任者賭什麼」
- 陷阱：SIMD 在 Python 出不了真數字，要碰 Rust/C（也是加分）

### C2. Computational storage / pushdown ★★★☆☆
實作一個 pushdown proxy，過濾/聚合下推到「儲存端」（模擬 S3 Select / computational SSD）。量省多少網路傳輸。
- impress：接研究的 PushdownDB（S3 Select 縮短查詢 6.7×）

### C3. GPU-accelerated scan/join ★★★☆☆
CPU 壓縮格式過濾 + GPU join，量 PCIe 瓶頸。跟 llama-serve 的 GPU 經驗疊。
- 需 spot GPU（L4/A10G）

### C4. CXL memory tiering（模擬）★★☆☆☆
無真 CXL 硬體時用 NUMA + 人為延遲模擬分層記憶體，量 DB 在其下的行為。真硬體 2026 仍稀少。

### C5. Disaggregated memory over RDMA ★☆☆☆☆
buffer pool 放遠端記憶體，量 RDMA 延遲影響。需 RDMA 網路，可做性最低。

## 挑選建議

- **最連貫**：A1（S3 Express）——s3-lsm Phase 3 天然延伸，幾乎零額外 scope 碰真前沿
- **最稀有**：B1（Learned Index）——你的指紋，獨立 spike repo
- **一石二鳥**：B3（Vector-native）——同時餵主線，但等 s3-lsm 收完
- 一次只開一個，每個都設 kill criteria

## 狀態（2026-07-12）

- s3-lsm Phase 2 已收（cdb9122 pushed）→ **B1 Learned Index spike 前置已滿足、解鎖待排**（Alan 已拍板 Phase 2 後開）
- B4 新增（向量庫 tombstone/GC）：kb-benchmark 支線的 storage 側切入點，可當 B3 先導
- 全表仍維持「一次只開一個」紀律，A1 依賴 Phase 3 真 S3 量測（Alan 手動）
