# `rust_ext` — PyO3 可选加速扩展

该 crate 为 `agent-flow-engine` 提供两类热点操作的可选 Rust 加速实现：

- `normalize_text` / `batch_normalize_texts`：高吞吐批量文本清洗（去除零宽字符、CRLF/CR 归一化、空白折叠）
- `diff_summary`：基于 FNV-1a 64-bit 哈希的无依赖行级去重 diff 统计
- `validate_dag`：与 Python 版 `validate_and_sort_dag` 语义一致的 Kahn 拓扑排序与环检测器

## 编译与验证方式

### 1. 纯 Rust 核心类型检查与单元测试（零外部依赖，离线可跑）

```bash
cd rust_ext
cargo check --offline --all-targets
cargo test --offline
```

> 本机验证状态（Windows `rustc 1.93.0` / `cargo 1.93.0`，`stable-x86_64-pc-windows-msvc`）：
> - `cargo check --offline --all-targets` 已通过（0 错误 / 0 警告，含 `#[cfg(test)]` 单元测试目标）。
> - 本机未安装 Visual Studio C++ Build Tools（`PATH` 上的 `link.exe` 指向 Git 自带 `C:\Program Files\Git\usr\bin\link.exe`），因此本机未完成二进制链接与 `cargo test` 运行，亦未安装 `maturin` 构建 PyO3 wheel。在 Linux（见仓库 `.github/workflows/ci.yml`）或已安装 MSVC Build Tools 的 Windows 环境执行上述命令即可完成链接与测试。

### 2. 构建 PyO3 Python 扩展模块（需安装 `maturin` 并可访问 crates.io 下载 `pyo3 0.22`）

```bash
pip install maturin
cd rust_ext
maturin develop --release
```

编译安装成功后，`agentflow.dag_engine.rust_extension_available()` 会自动返回 `True`，并透明加速文本清洗与 DAG 校验；未安装时主程序完全回退至纯 Python 标准库实现，无任何运行报错。
