# Destination Event Relay

同一结构化基础设施事件往往同时进入运行日志和使用记录，但两个目的地并不需要同一组字段。嵌入式 `Relay.emit(dict)` 对每个 `Destination` 单独按精确字典键路径选字段，允许重命名输出，随后追加一条 JSONL；未列字段不复制。规则只放行 JSON 标量（含显式 null、有限浮点数及有符号 64 位整数），不会整个放行对象或数组。

缺失必需字段、选中不支持的值、选不到任何字段时，当前目的地在落盘前拒绝。各目的地单独返回 `Delivery`，一个目的地拒绝或打开/写入文件失败不阻断其他目的地。接口接收已结构化的事件，不解析自由文本或检测标量中的敏感串；标量的业务可见性由配置方负责。基线面向同一进程内顺序使用，没有跨目的地事务、持久重投、fsync 或多写者协调；I/O 错误不承诺回滚已写字节。

## 本地运行

Python 3.9+，仅标准库；自制事件写入临时目录。

```sh
python3 -m unittest discover -s tests -v
python3 demo.py
```

可核对：正常事件在 ops 有 cluster、在 usage 无 cluster，两边都无 token；第二次缺 cluster 只阻止 ops 落盘。

## 有限额的本地归档缓冲（RetainedDestination）

`RetainedDestination(name, path, fields, *, readers, max_bytes, preview_bytes)` 与普通 `Destination` 一起传给 `Relay`，把投影后的事件保存在独占空目录 `path` 内。写入按投影行（紧凑 ASCII JSON 加一个 LF）计量 `max_bytes`，单条超过 64 KiB 返回 `record_too_large`；同时最多保留 8192 条。每个归档器独立用 `read_archive(reader, limit)`（`limit` 1–64）从自己的确认位点之后拉取，`ack(reader, seq)` 确认连续前缀。**一条记录被所有 `readers` 确认后才退出可归档日志并立刻归还写入额度**；写不进时返回 `retention_full`（不占序号、不挤掉未确认记录），I/O 失败返回 `sink_error`，两者都不影响同一 `Relay` 的其他目的地。`DurableRelay` 直接写目标文件，构造时遇到这种新目的地直接抛 `ValueError`。

```python
from pathlib import Path
from tempfile import TemporaryDirectory
from event_relay import (Delivery, Destination, Field, HistoryGap,
                         PreviewLimit, Relay, RetainedDestination)

with TemporaryDirectory() as tmp:
    root = Path(tmp)
    archive = RetainedDestination(
        "archive", root / "archive", [Field(("kind",), "kind", True)],
        readers=("cold", "warm"), max_bytes=64 * 1024, preview_bytes=64 * 1024)
    mirror = Destination("mirror", root / "mirror.jsonl",
                         [Field(("kind",), "kind", True)])
    relay = Relay([archive, mirror])

    def write(event):
        result = relay.emit(event)
        # retention_full / sink_error 都没有占用序号：归档器确认、腾出额度后，
        # 用同一个事件原样重试即可；其他目的地（这里是 mirror）照常收到事件。
        if result[0].status in ("retention_full", "sink_error"):
            result = relay.emit(event)
        assert result[0].status == "written"
        return result

    write({"kind": "evt-1"})
    write({"kind": "evt-2"})
    for reader in ("cold", "warm"):
        for seq, payload in archive.read_archive(reader, 64):
            archive.ack(reader, seq)   # 只能确认本归档器实际拉到过的序号

    # 值班排障：固定打开时刻的一页，后续写入与确认都不会改变它。
    page = archive.open_preview(0, max_bytes=4096)
    try:
        for seq, payload in page:      # (seq, payload)，payload 是投影后的字典
            ...
    finally:
        page.close()                   # 读完或不再需要时立即归还预览额度

    # 起点已经被归档确认挤出日志时，从 first_available 继续而不是从头重试。
    try:
        archive.open_preview(0, max_bytes=4096)
    except HistoryGap as gap:
        page = archive.open_preview(gap.first_available - 1, max_bytes=4096)
        page.close()
    except PreviewLimit:
        pass   # 已打开两页或预览字节额度不足：先关闭旧预览再请求
```

要点：

- **何时重试写入**：`retention_full` 表示按当前共同确认位置装不下，等任一归档器确认并腾出空间后重试同一事件；`sink_error` 是本地 I/O 失败，记录从未取得序号、读者也看不到它，稍后重试即可。两种失败都不会拦住同一 `Relay` 里的普通目的地。
- **怎样从历史缺口继续**：`open_preview(after, ...)` 的 `after` 不能超过最后一个已接收序号；若 `after + 1` 已退出可归档日志，抛 `HistoryGap`，其 `first_available` 就是当前最早可读序号（日志为空时等于下一条将分配的序号）。用 `after = first_available - 1` 重新打开即可，不要盲目从 0 重试。
- **何时关闭预览**：预览在打开时把整页复制到目录内的私有暂存文件，按请求的 `max_bytes` 占用 `preview_bytes` 总额度（最多同时两页）；已经打开的页看不到后续写入，也不会被归档确认缩短。迭代结束不等于释放额度——读完或排查结束应显式 `close()`（可重复调用，也支持 `with`），关闭最后一页后目录占用立刻缩减。额度或个数不足、或第一条可见记录就放不进这一页时抛 `PreviewLimit`；`HistoryGap` 与 `PreviewLimit` 都是 `ValueError`，失败不占任何额度。
- **目录与序号**：日志按约 4 MiB 分段放在 `path/log`，预览暂存放在 `path/staging`；共同确认点之后的整段直接删除，跨越确认点的段把存活前缀压缩回段首。普通文件长度之和始终不超过 `max_bytes + 当前预览额度 + 8 MiB`。序号、各归档器进度和预览都只在本次实例内有效，构造时要求目录为空、使用期间由该实例独占。

## 可恢复投递（DurableRelay）

`DurableRelay(state_path, destinations, *, max_pending=256)` 在本地 JSON 状态库中为每个事件登记**逐目标义务**：`submit(event_id, event)` 先落状态、后碰目标文件，`drain(destination_name, limit=None)` 只推进指定目标并严格按提交顺序追加 `{"event_id": ..., "payload": ...}` 行（payload 仅含该目标 `Field` 选中的字段）。目标文件追加与状态确认之间任意时刻退出都安全：重开时自动区分未写、尾部不完整（只清理能归属到本 relay 的残行）与已写未确认（不重复追加）；无法归属的损坏直接抛 `StateStoreError`，绝不静默截断。

```python
from pathlib import Path
from tempfile import TemporaryDirectory
from event_relay import (BackpressureError, Destination,
                        DurableRelay, EventConflict, Field)

with TemporaryDirectory() as tmp:
    root = Path(tmp)
    ops = Destination("ops", root / "ops.jsonl", [
        Field(("kind",), "kind", True), Field(("routing", "cluster"), "cluster", True)])
    usage = Destination("usage", root / "usage.jsonl", [
        Field(("kind",), "kind", True), Field(("usage", "count"), "count")])

    # 同一 state_path + 同名同路径目标即可跨进程重开，未完成义务自动恢复
    with DurableRelay(root / "relay.json", [ops, usage]) as relay:
        try:
            relay.submit("evt-1", {"kind": "done", "routing": {"cluster": "blue"},
                                   "usage": {"count": 3}})
        except EventConflict:
            pass            # 同 ID 不同事件：原事件与进度原样保留
        except BackpressureError:
            pass            # 待办义务达 max_pending；先 drain 释放容量再重试
        for name in ("ops", "usage"):
            for result in relay.drain(name):
                if result.status == "sink_error":
                    relay.drain(name)      # 可重试 I/O 错误：义务保留，稍后重投
                elif result.status in ("missing_field", "invalid_value",
                                       "empty_projection"):
                    break                  # 策略阻塞且是队首：修正 Field 规则后，
                    # 重开 relay（传入新规则）再 drain；未写事件按当前规则重新投影，
                    # 已完整落盘的行不会改写，且后续事件不能越过该队首
```

要点：

- `submit` 对相同 ID + 相同规范事件返回 `already_registered`（幂等，不增容量、不写文件）；相同 ID + 不同事件抛 `EventConflict`。所有输入校验（ID 为 1–128 个可见 ASCII、事件为有限深度 JSON、规范编码 ≤ 64 KiB、无 NaN/Infinity）均在任何持久化之前完成。
- 已完成事件释放 `max_pending` 容量，但身份永久保留以阻止旧 ID 复用；义务总数超限的新 ID 抛 `BackpressureError` 且不产生部分状态。
- 一个目标的失败不影响其他目标；单个目标内部队首未成功前不会越过它写入后续事件。
- 状态库损坏、目标文件与状态无法一致解释、目标名称/路径身份不匹配抛 `StateStoreError`（与可重试的 `sink_error` 区分）；状态库旁的 `.lock` 通过 `flock` 保证同时只有一个写者。
- 状态库与目标文件都应放在本地文件系统；本组件不引入网络服务、守护进程或第三方依赖。

## 双源封账与探测超时（correlate_windows）

运行日志里探测的**发起**与**完成**来自两个独立源，可能乱序到达，重试可能复用同一关联键，采集器也可能声明一段数据丢失。`correlate_windows(windows, feed, alert_destination, coverage_destination, *, timeout, scratch_dir)` 在既有 `Destination` 契约之上实时分析这条单程事实流，向两份各自配置 `Field` 的 `Destination` 追加输出：

- **超时事件**（面向值班方）：完整窗内确实未完成的发起，字段 `window_start, window_end, key, start_t, start_seq, deadline`。
- **覆盖事件**（面向采集监控方）：每个观测窗恰好一条，字段 `window_start, window_end, status, start_gap, finish_gap`，`status` 为 `complete` / `gap` / `unsealed`。

```python
from pathlib import Path
from tempfile import TemporaryDirectory
from event_relay import Destination, Field, correlate_windows

with TemporaryDirectory() as tmp:
    root = Path(tmp)
    alerts = Destination("alerts", root / "alerts.jsonl", [
        Field(("window_start",), "window_start", True),
        Field(("window_end",), "window_end", True),
        Field(("key",), "key", True),
        Field(("start_t",), "start_t", True),
        Field(("start_seq",), "start_seq", True),
        Field(("deadline",), "deadline", True)])
    coverage = Destination("coverage", root / "coverage.jsonl", [
        Field(("window_start",), "window_start", True),
        Field(("window_end",), "window_end", True),
        Field(("status",), "status", True),
        Field(("start_gap",), "start_gap", True),
        Field(("finish_gap",), "finish_gap", True)])

    feed = iter([
        {"type": "start", "key": "probe-A", "t": 10},
        {"type": "finish", "key": "probe-A", "t": 15},
        {"type": "start", "key": "probe-B", "t": 20},
        {"type": "watermark", "source": "start", "t": 100},   # 仅一源到窗尾
        {"type": "watermark", "source": "finish", "t": 100},  # 两源到齐 → 封账
        {"type": "start", "key": "probe-C", "t": 150},        # 窗二，EOF 前未封账
    ])
    results = correlate_windows([(0, 100), (100, 200)], feed, alerts, coverage,
                                timeout=10, scratch_dir=root)
    # 窗一 complete：probe-B 未完成 → 一条超时；probe-A 已配对。
    # 窗二 unsealed：只有覆盖事件，绝无告警。
```

要点：

- **封账**：两源水位都到达窗尾才封账。一份输入若同时封账多个窗，按窗起点顺序处理，且都在向 `feed` 取下一项之前完成两类交付（迭代器不可回退）。
- **精确配对**：完整窗内按 `(完成时间, 到达号)` 处理完成，每次消耗 `(发起时间, 到达号)` 最小且满足 `发起时间 <= 完成时间 <= 截止时间` 的未配对发起。逆序到达、同键重试、同一时刻多次发起都各自独立；截止时刻的完成仍有效。
- **缺口门控**：`gap` 只影响真正相交的窗（刚好相接不算）。命中任一源缺口即为 `gap` 窗：**不发任何告警**，只写覆盖事件；完整窗才尝试超时告警。
- **`status` 语义**：封账且无缺口 `complete`，封账但有缺口 `gap`；正常 EOF 时仍未封账的为 `unsealed`，即使已报告缺口也不升级为封账。EOF 不是水位推进，也不产生告警。

### 三种“异常”互不等价

- **单源尚未封账**（另一个水位未到窗尾）：该窗在 EOF 时只写 `unsealed` 覆盖事件，**不告警**。这不代表采集缺失，只代表证据尚不完整。
- **明确缺口**（`gap`）：该窗写 `gap` 覆盖事件，**不告警**，因为“未看到完成”可能只是数据丢失，不能据此断定探测超时。
- **目标写入失败**（`sink_error`）：覆盖文件写不进去，不等于源证据不完整也不改变 `status`；反过来覆盖文件写得进去，也不能让缺口窗发出告警。两类交付分别尝试，彼此不阻断，也不因一个失败停止后续窗。

因此**不能用告警数为零推断采集正常**：要结合覆盖事件区分 `complete`（真正没有超时）、`gap`（证据有缺口）与 `unsealed`（尚无完整性承诺）。

## 分区单投与本地换目的地（PartitionRelay）

生产方已给事件划好分区、且一组本地采集文件可以互相接手分区时，`PartitionRelay(destinations, capacities, eligible)` 把同一分区只交给当前负责它的一个目的地：1–8 个名称、路径互不重复的 `Destination`，`capacities` 限定每个目标最多负责的分区数（1–32），`eligible` 给出 1–32 个分区各自非空、无重复的候选目标。分区集合、目标与容量在实例期间固定，运维可用新的资格表预演和切换；构造及更新均采用入参当时的值。构造时按平局规则（分区名升序排列各自目标名，取目标名序列字典序最小）为全部分区找出完整分配；找不到完整分配抛 `NoPlacement`（`ValueError` 子类），入参不合法抛 `ValueError`，两者都不改变路由。

```python
from pathlib import Path
from tempfile import TemporaryDirectory
from event_relay import Destination, Field, NoPlacement, PartitionRelay

with TemporaryDirectory() as tmp:
    root = Path(tmp)
    sinks = {name: Destination(name, root / f"{name}.jsonl",
                               [Field(("tag",), "tag", True)]) for name in "abcd"}
    relay = PartitionRelay(
        [sinks[name] for name in "abcd"],
        {"a": 1, "b": 1, "c": 2, "d": 1},
        {"alpha": {"a", "b"}, "beta": {"b", "c"},
         "gamma": {"a", "c"}, "steady": {"d"}})

    assert relay.emit("alpha", {"tag": "before"}).destination == "a"  # 初始 alpha→a

    # 运维预演：alpha 失去 a 的资格。迁移最少的完整方案是 alpha→b、beta→c、
    # gamma/steady 不动；预演不写文件、不占名额、不改路由，返回的映射可自由修改。
    updated = {"alpha": {"b"}, "beta": {"b", "c"}, "gamma": {"a", "c"}, "steady": {"d"}}
    assert relay.plan(updated) == {"alpha": "b", "beta": "c", "gamma": "c", "steady": "d"}
    assert relay.emit("alpha", {"tag": "still-a"}).destination == "a"  # 预演后仍走旧路

    # 资格收得太紧（alpha、beta 都只剩 b）时预演与切换都报 NoPlacement，路由不变。
    try:
        relay.begin_rebalance({"alpha": {"b"}, "beta": {"b"},
                               "gamma": {"a", "c"}, "steady": {"d"}})
    except NoPlacement:
        pass

    # 受理切换后立即返回目标映射；advance_rebalance 推进切换，不等待文件写入。
    relay.begin_rebalance(updated)
    while not relay.advance_rebalance():
        pass   # 有待迁分区的旧写入未结束；这些分区期间拒绝新写入（handoff_busy）

    # 切换完成后 alpha 由 b 负责；曾被拒绝的事件由生产方决定是否重试。
    assert relay.emit("alpha", {"tag": "after"}).destination == "b"
    assert [line for line in (root / "a.jsonl").read_text().splitlines()] \
        == ['{"tag":"before"}', '{"tag":"still-a"}']
    assert (root / "b.jsonl").read_text().splitlines() == ['{"tag":"after"}']
```

要点：

- **单投与拒绝**：`emit(partition, event)` 只对当前负责该分区的目标调用一次 `deliver` 并直接返回这次的 `Delivery`；无效分区或非字典事件抛 `ValueError`，写失败如实返回、不改派别的目标。同一分区、同一文件同时最多一项写入；目标有写入占用时新请求立即返回该目标的 `Delivery`——同分区 `partition_busy`、不同分区 `sink_busy`。一处 `deliver` 阻塞不影响其他空闲目标的写入与运维操作。
- **何时由生产方重试**：`handoff_busy`（分区等待切换，先推进或等切换完成）、`partition_busy`、`sink_busy` 都表示本次未写入，中继不保存事件，稍后以同一事件重试即可；`sink_error` 是可重试的本地 I/O 失败；`missing_field` / `invalid_value` / `empty_projection` 是事件与 `Field` 规则不符，需先修正事件或规则再重试。
- **切换语义**：`begin_rebalance` 返回后，需要迁移的分区在到达新目标前返回旧目标的 `handoff_busy`（优先于 `partition_busy`/`sink_busy`）；已被受理的写入继续写到它拿到的旧目标，写成功或 `sink_error` 都算结束，切换不重发。等待中的分区仍占旧目标的一个名额，推进不会把任何目标挤出配置容量——满容量的相互换位在一次推进里整体完成，所有待迁分区的旧写入结束后下一次推进必定完成。已到达新目标的分区、目标不变且文件空闲的分区照常真实交付。
- **运维接口**：`plan(eligible)` 只预演（不写文件、不占名额、不改路由）；`begin_rebalance(eligible)` 受理并立即返回同一映射，失败的开始不会留下待推进的切换；`advance_rebalance()` 在全部分区就位或没有进行中的切换时返回 `True`。切换期间再调 `plan` / `begin_rebalance` 抛 `RebalanceInProgress`（`RuntimeError` 子类）。单进程内允许多个生产线程和一个运维线程；无跨进程恢复。


其余约束：

- 输入非法或违反水位承诺抛 `WindowInputError`（`ValueError` 子类），`reason` 为 `invalid_input` / `behind_watermark` / `watermark_regression`。出错项不产生输出、停止读入，**已交付的窗保持原样**（逐字节不变）。
- 仅使用 `scratch_dir` 下的本次临时目录做磁盘暂存（`sqlite3`）：不把输入整体读入内存，不要求倒带，也不把告警积攒到 EOF。正常结束与输入错误都会清理本次暂存，绝不删除调用方文件；无需跨进程恢复。
- 返回值按窗起点排列：`{"window_start", "coverage": Delivery, "alerts": {status: 次数}}`，`alerts` 只含本窗实际尝试的非零计数。

## 三卷冷归档（ColdArchive）

`ColdArchive(catalog_dir, volumes, *, stream_id)` 给一个 `RetainedDestination` 流接上可补卷的本地冷归档。`volumes` 是恰好三个卷名到**绝对**目录路径的映射，三个卷目录与账本目录 `catalog_dir` 互不重叠；卷名与 `stream_id` 都是 1–64 个不含空格的可见 ASCII 字符。首次使用时四个目录已存在且卷目录为空；重开必须复用同一账本目录、同一 `stream_id` 与同一组卷名/路径，否则抛 `ValueError` 且不动已有归档。卷离线时路径允许缺失，账本所在文件系统被视为可靠。

每份封存批按字节位置切成三块（s0/s1/s2），每块在两个卷上各存一份并在账本中登记 SHA-256；任意两个卷合起来都含全部三块，所以**再失去任意一个卷仍能逐字节还原**，而每个卷只承担约三分之二的批字节（加不超过 2 KiB 头）。完整性只认账本里的哈希——能解析 JSON、文件大小一致都不算证据；卷被截断或换成等长坏字节时，损坏的那份副本直接判失效，从另一份健康副本读取。

```python
from pathlib import Path
from tempfile import TemporaryDirectory
from event_relay import (ColdArchive, ColdArchiveError, Field, Relay,
                         RetainedDestination)

with TemporaryDirectory() as tmp:
    root = Path(tmp)
    retained = RetainedDestination(
        "retained", root / "retained",
        [Field(("n",), "n", True), Field(("p",), "p")],
        readers=("cold",), max_bytes=64 * 1024 * 1024, preview_bytes=4096)
    relay = Relay([retained])
    volumes = {f"v{i}": root / f"vol{i}" for i in range(3)}
    for path in volumes.values():
        path.mkdir()
    archive = ColdArchive(root / "catalog", volumes, stream_id="stream-1")

    for index in range(1, 100):
        relay.emit({"n": index, "p": "payload", "secret": "never-archived"})

    # 每次拉一页（limit 1–64）、封存连续后缀、确认到本页最后一个序号。
    while True:
        try:
            last = archive.archive(retained, "cold", 64)
        except ColdArchiveError as error:
            if error.reason == "degraded":
                # 数据此刻仍可导出，但某个封存批已扛不住再丢一个卷：
                # 源空间没有释放。先恢复/补齐卷，再用同一页重试即可。
                archive.repair("v1")
                continue
            if error.reason == "source_ack_failed":
                continue          # 批已发布；重试只复用数据并重新确认
            if error.reason == "capacity_full":
                break             # 8192 条 / 256 MiB 总量到顶，需另开流
            raise                 # sink_error：卷或账本 I/O 故障，可原样重试
        if last is None:
            break

    # 导出已封存闭区间，返回行数；目标经同目录临时文件原子替换落盘。
    try:
        rows = archive.restore(1, 99, root / "export.jsonl")
    except ColdArchiveError as error:
        if error.reason == "unrecoverable":
            # 两个卷同时失效等场景：请求区间无法校验还原。
            # 已有目标文件逐字节不变，原本不存在的目标也不会留下半份结果。
            ...
        else:                    # sink_error：目标目录不可写，排障后重试
            raise
```

要点：

- **`archive(source, reader, limit=64)`**：经 `source.read_archive` 拉一页，把页中新的连续后缀作为一份封存批发布，整页处理完才 `source.ack` 到最后一个序号并返回它；空页返回 `None`。重拉到已封存序号时先按哈希核对投影一致再复用旧批，投影不同报 `source_conflict`，断档报 `source_gap`，两者都不会推进确认、也不会覆盖历史已确认的冷数据。
- **能导出 ≠ 能确认**：本页涉及的每个封存批都必须还能承受再丢任意一个卷（每块在两个卷上都有健康副本）才允许确认源；保护不足就报 `degraded` 且不确认，即使数据此刻读得出来。发布新批要求三个卷全部在线；卷不可用或写失败报 `sink_error`，新序号不会进入可导出范围。`source.ack` 抛 `OSError` 报 `source_ack_failed`，已发布批保留，重开后重拉不重复写、不重复归档。
- **`restore(first, last, target)`**：按序导出已封存闭区间的原始投影 JSONL（键排序、分隔符 `,`/`:`、显式 null、禁非有限浮点、每行一个 LF），返回行数。超出封存范围、`target` 落在归档目录内或参数非法抛 `ValueError`；区间无法校验还原报 `unrecoverable`，目标临时写入/发布失败报 `sink_error`——两种失败下已有目标逐字节不变，不存在的目标不会出现半份文件。归档别处的故障不影响能还原的区间。
- **`repair(volume)`**：在原路径补齐该卷应承担的块，数据只来自其余冷卷（源记录已回收也没关系），可先把坏卷换成空目录，也可直接修受损目录；它不改写其他卷、不改已封存序号与内容。凑不齐所需健康副本报 `unrecoverable`，写卷失败报 `sink_error`，排障后可重试；补齐后无需重新归档旧数据。
- **重启语义**：账本（`identity.json` + 只追加的 `journal.jsonl`）是唯一提交点，卷文件先写临时名再改名、最后才登记账本；发布与确认之间退出，重开后已完整登记的批依旧可导出，未登记的孤儿文件在下一次操作时被清扫，账本最后一行被截断会被安全忽略。账本目录不保存任何完整投影副本，总量不超过 16 MiB；每个卷内普通文件长度之和不超过各已发布批 `ceil(2 * 批投影行字节数 / 3) + 2 KiB` 之和。导出与补卷均按块流式处理，不要求把整个归档读进内存。
- **受控错误统一为 `ColdArchiveError`**，其 `reason` 取 `source_conflict` / `source_gap` / `degraded` / `source_ack_failed` / `capacity_full` / `sink_error` / `unrecoverable`；配置非法与重开身份不一致仍是 `ValueError`。单归档上限 8192 条、256 MiB 原始投影行，沿用源每条 64 KiB、每页最多 64 条的界限。

