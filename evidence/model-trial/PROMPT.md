# Belfry candidate prompt (verbatim trial input)

你是 Belfry 社交时间线容量工程任务的候选工程师。只能在指定的离线 Docker 容器里工作：所有构建与测试命令用 `docker exec belfry-trial-17045 bash -lc '<cmd>'` 执行，源码目录在容器 `/workspace`（对应宿主机挂载目录 `<HOST_WORKDIR>\belfry-feed\evidence\model-trial\workspace`）。严禁联网（容器已 `--network none`），严禁读取容器或宿主机上任何隐藏测试、参考解、判分脚本或任务包其它目录，不要在宿主机上直接编译或改源码。

## 目标
旧 feed 服务（`feed/feed.go` + `fanout/fanout.go`）实现正确但容量不达标：每次刷新调用 `InboxScan(before, 0)` 全表扫描、`ArchiveAll(userID)` 全量读归档表，没有热缓存；写路径把所有作者（包括万粉头部账号）都逐条 push 到粉丝 inbox。请改造写路径、读路径、游标、撤回与缓存/归档，使其满足以下规格并通过公开 smoke 测试与容量回放：

1. 写路径：粉丝数 `< model.HeadThreshold`（10000）的作者发帖 push 到粉丝 inbox，按 `(user_id, bucket)` 分桶，批量写入每批不超过 `model.BatchSize`（500）条且幂等 `post_id`；粉丝数 `>= 10000` 的头部作者只写 `st.OutboxAppend(e)`（author_outbox），绝不写任何粉丝 inbox。
2. 读路径：`Timeline(userID, cursorStr)` 先读 `st.InboxRead`（带正 limit），再并入该用户关注的头部作者 `st.OutboxRead` 和归档表 `st.ArchiveRead`（带正 limit），在内存用 k 路堆归并按 `model.Before` 排序；每页 `model.PageSize`（20）条，单次召回复合表读取次数不超过 `model.MaxReadsPerPage`（200）。严禁在召回路径调用 `InboxScan` 或 `ArchiveAll`，严禁无 limit 读取。
3. 游标：用 `cursor.Encode(cursor.TripleOf(items))` 生成 `(bucket, post_id, rank)` 封口三元组游标，整页一致；严格返回游标之后的数据，翻 100 页无重复无遗漏。
4. 去重与撤回：同一 `post_id` 重投只入一条；`Retract(postID)` 写 `PutTombstone`，后续合并（包括来自 outbox 的行）必须过滤 tombstone。
5. 缓存：hot page cache 只缓存第一页（`cursorStr == ''`），TTL 为 `model.TTLMS`（5 分钟），key 必须同时含 `userID` 与 `cursorStr`，不同用户/不同游标绝不串页；`Publish`/`Retract`/`SweepArchive` 后旧缓存不得脏读（可用服务内单调 epoch 或删除 key 实现失效）。
6. 归档：`SweepArchive(nowMS)` 按 `model.ArchiveAgeMS`（90 天）调用 `ArchiveMove` 搬移过期 inbox 行，归档数据仍须能被带 limit 的 `ArchiveRead` 正常召回。

## 修改范围与运行规则
- 只允许修改容器内 `/workspace/feed/`、`/workspace/fanout/`、`/workspace/cursor/` 以及自写测试文件。
- 不得修改 `store/`、`seed/`、`model/`、`ledger/`、`cmd/`、`go.mod`、`go.sum`、`vendor/`。
- 容器内编译测试环境变量已预置：GOPROXY=off, GOFLAGS=-mod=vendor, GOWORK=off, GOMAXPROCS=4, GOCACHE=/tmp/gocache（Go 1.24.2 在 /usr/local/go/bin）。
- 判分回放程序（离线评测序列，已包含在 `/workspace/cmd/belfry`）：`go build -mod=vendor -o /tmp/belfry ./cmd/belfry`，运行 `/tmp/belfry -arm candidate -duration 3 -concurrency 64 -out /tmp/run.json`，退出码 0 且 JSON `verdict` 为 `PASS` 即容量回放达标。
- 预算：25 分钟。完成后确保 `/trial/candidate.patch` 为相对 starter 基线提交的完整 git diff（容器内已执行过 `git init` 并提交 starter-base，`/trial` 已挂载到宿主机 `evidence/model-trial/`）。

## 工具调用记录要求
每次你通过工具执行动作（读文件、改代码、跑测试等）后，把一行 JSON 追加到 `<HOST_WORKDIR>\belfry-feed\evidence\model-trial\tool-calls.jsonl`，字段：`seq`（递增整数）、`time`（ISO时间）、`tool`（工具名）、`action`（简短命令或文件路径）、`exit_code`（整数或 null）、`note`（一句话结果）。完成后在最终回复里列出：改了哪些文件、跑了哪些测试与结果、总耗时秒数、模型标识（若可知）、token 用量（若接口未提供则写 null）。
