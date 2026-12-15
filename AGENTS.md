# AGENTS.md

## 项目

- **名称**：pallas-plugin-maa
- **类型**：Pallas-Bot 4.0 官方扩展（NoneBot 插件包）
- **Python**：3.12+
- **依赖**：`uv` · 运行时依赖 [Pallas-Bot](https://github.com/PallasBot/Pallas-Bot) `>=4.0`

## 本地开发

```bash
uv sync --group dev
uv run ruff check src/
uv run ruff format --check src/
```

与本体联调：在本体仓库执行 `uv pip install -e ../Pallas-Plugin-Maa`，或在扩展仓根目录 `uv.toml` 中配置 `pallas-bot` 的 path 源。

## 约定

- 仅改 `src/`；通过 `pallas-bot` 公开 API（`src.features` / `src.platform`）访问内核，勿反向依赖本体 `src/plugins`。
- 分片协调在插件 `on_startup` 调用 `register_*_coord()`（见本体 `src/features/plugin_coord/`）。
- 提交前 `ruff check` + `ruff format --check` 通过。
- 维护 `CHANGELOG.md`（[Keep a Changelog](https://keepachangelog.com/zh-CN/1.1.0/)）：日常改动记入 `## [Unreleased]`，面向用户、一行一点；版本号与 CHANGELOG 归档随本次功能/修复提交，不单独创建 `chore(release)` 提交。
- 发版：在 `main` 上同步 `pyproject.toml` 版本并归档 `CHANGELOG.md`，打签名 annotated tag `vX.Y.Z`（message 用提交标题）并 push `main` + tag，由 `publish-pypi.yml` 触发 PyPI 发布。
