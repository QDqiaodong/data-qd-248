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

