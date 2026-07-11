# Spec: s3-lsm — Object-Storage-Native LSM Storage Engine

> Status: not started
> 預算：Phase 0 = 1 週末（spike）、Phase 1 = 1–2 週末、Phase 2 = 1–2 週末、Phase 3 = 1 週末
> 前身：[LSMTree](https://github.com/a8356555/LSMTree)（寫路徑 v1）、[ColumnStore](https://github.com/a8356555/ColumnStore)（讀路徑 v1）——兩者假設本地磁碟

## 命題（README 第一屏）

> 「我 2025 年寫的 LSMTree 假設本地磁碟。硬體研究顯示這個假設過期了（NVMe 停滯、網路 10x、S3 成為最便宜且最耐久的層）——所以 v2 把整個引擎重建在物件儲存上，並量測代價。」

要證明的判斷力：
- LSM 寫路徑 + 列式讀路徑的第一性原理（繼承 v1）
- **物件儲存的物理如何翻轉引擎設計**：延遲下限 → commit 協定、請求計費 → 批次策略、不可變物件 → compaction 即複寫
- Table format 核心機制的自製版：conditional-write 原子 manifest commit（= Iceberg snapshot 機制的精髓）

## 技術決策（預定，可被 ADR 推翻）

- 語言：Python 3.11+（可完成性優先；Rust port 是 backlog stretch）
- 本地開發：MinIO（docker-compose）；量測跑真 S3（成本上限 $10，見 cost cap）
- 不依賴現成 LSM/table-format 庫；S3 client 用 boto3

## Phase 0 — Spike：conditional write 可行性（1 週末，go/no-go）

風險最高的假設先驗證：
1. S3 `PUT If-None-Match: *` / `If-Match: <etag>` 的 CAS 語意在 **MinIO 與真 S3** 上行為一致
2. 用 CAS 實作「兩個併發 writer 搶 commit manifest，恰好一個成功」
3. 量測：PUT/GET 延遲分布（p50/p99）、CAS 失敗重試成本

產出：`docs/spike-conditional-writes.md`（數字 + go/no-go 結論）。**不是生產代碼，可丟棄。**

## Phase 1 — Walking Skeleton（1–2 週末）

端到端最薄切片：`put(k,v)` → MemTable → flush 成 SSTable 到 MinIO → manifest CAS commit → `get(k)` 走 manifest → SSTable。

必做：
- MemTable：sorted dict 即可（skiplist 是 v1 已證明過的東西，不重做）
- SSTable：**排序 KV 分 block + block index + 每 block min/max（zone map）**，一個 object 一個 SSTable
- Manifest：JSON 列出 live SSTables + sequence number，commit = 寫新 manifest object + CAS 交換指標
- Crash recovery 測試：flush 途中 kill，重啟後資料不重不漏（manifest 沒 commit 的 SSTable = 不存在）
- 併發 commit 測試：兩個 writer 同時 flush，恰好一個 CAS 成功、另一個重試後成功

**明確不做**（Phase 1）：delete/tombstone、compaction、WAL、cache、range scan。

驗收：`pytest` 綠 + docker-compose up 後 README quickstart 5 行可跑通 put/get/crash-recovery demo。

## Phase 2 — 讀寫路徑補完（1–2 週末）

- Tombstone + delete
- **Compaction**：先 tiered；leveled 做成可切換策略（對照量測用）。注意物件儲存下 compaction = 讀舊 objects + 寫新 object + manifest swap，**舊 object 的清理需要延遲刪除**（讀者可能還拿著舊 manifest）——這是一個 ADR
- 讀路徑：bloom filter（per SSTable）+ zone map pruning + range scan
- WAL 問題的 ADR：物件儲存上每筆寫一個 object 太貴 → 選項：批次 WAL object / 犧牲單筆 durability 換批次 commit / 前置一個本地 buffer。**這是本 repo 最精彩的取捨，認真寫**（對應 Turbopuffer 的 200ms commit 設計）

## Phase 3 — FINDINGS（1 週末，本 repo 的價值核心）

量測並解讀（每項都要「預期 vs 實測 vs 解釋」）：
1. Commit 延遲分布：MinIO vs 真 S3（呼應研究：S3 metadata p50~10ms）
2. 讀延遲：manifest 快取命中 vs 未命中；zone map pruning 對 range scan 的 I/O 節省比例
3. **成本模型**：$/100 萬次寫入 vs flush batch size 的曲線（S3 PUT $0.005/千次）——「batch size 是成本參數不只是效能參數」
4. Tiered vs leveled 在物件儲存上的讀寫放大實測——與 v1 本地磁碟版對照：**哪些結論翻轉了、為什麼**
5. 對照表：本地 LSMTree v1 vs s3-lsm（延遲/吞吐/成本/耐久性）

**Hero artifact**（README 第一屏）：一張雙軸圖——「flush batch size vs 寫入延遲 vs $/百萬寫入」，直觀呈現「batch size 在物件儲存上是成本參數」這個反直覺點。

**生產系統連結（每個 finding 硬性要求，範例）**：
- commit 延遲分布 → 「這解釋了 Turbopuffer 為什麼承諾 200ms 而非 20ms」
- 一致性讀下限 → 「這就是 Turbopuffer 文件裡 ~10ms floor 的複現」
- WAL 批次取捨 → 「WarpStream 的 P99 <1s 與 AutoMQ 的本地 WAL 混合設計，就是這條曲線上的兩個不同選點」
- manifest CAS → 「Iceberg 的 snapshot commit 在 catalog 層做同一件事；S3 Tables 把它下放到儲存層」

**Writeup 題目方向**：「我把 2025 年寫的 LSM tree 搬上 S3，這些設計決策翻轉了」

## 必交付 Artifacts（overview 規範）

- SPEC.md（本文件）、FINDINGS.md、CI（pytest + lint）
- ADR 至少：①SSTable 佈局（row-block vs columnar）②manifest commit 協定 ③compaction 下的舊物件清理 ④WAL/durability 取捨
- Non-goals：不是生產 DB、無分散式 compaction、無跨 key transaction、無 Iceberg 相容性、無 secondary index

## Cost cap

真 S3 量測預算 **$10**（預估：百萬級請求 + <10GB 儲存 ≪ $10）。超過即停，檢討量測設計。

## 面試防守題（完成後必須能答）

- 為什麼 conditional write 之前大家不在 S3 上做 DB？（2024 年才有 CAS 原語）
- 你的 commit 延遲下限是什麼決定的？能繞過嗎？（Turbopuffer/WeSQL 的答案）
- Compaction 在物件儲存上跟本地磁碟有什麼本質不同？（不可變、延遲刪除、請求費）
- 為什麼 RocksDB 不能直接改 backend 成 S3？（假設 mmap/低延遲隨機讀的地方全會爆）
- 你的引擎適合什麼 workload、絕對不適合什麼？
