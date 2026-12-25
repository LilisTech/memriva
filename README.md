# memriva-sdk

Memriva 的 Rust 客户端库与官方二进制分发：源码目录仅含客户端接口、协议编解码与子进程通信，不包含引擎实现。

## SDK 引入

```toml
[dependencies]
memriva-sdk = { git = "https://github.com/LilisTech/memriva", branch = "main" }
```

## 最小用法

```rust
use memriva_sdk::{MemrivaClient, MemrivaProcessConfig};
use std::sync::Arc;

let config = MemrivaProcessConfig::new(binary_path, data_root, "default");
let client: Arc<MemrivaClient> = MemrivaClient::spawn(&config)?;
```

命令名、参数与说明可用 `memriva_sdk::generated::help` 在运行时查询。

## 二进制下载

可执行文件见仓库 [Releases](../../releases)，最新二进制固定下载地址：`https://github.com/LilisTech/memriva/releases/latest/download/memriva.exe`（发布说明附 SHA-256 校验值）。

## 许可

见 [LICENSE](LICENSE)。
