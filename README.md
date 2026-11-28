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
