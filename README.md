# Work妈咪（Work Mommy）

**一人公司的数字部门。**

把 AI Agent 当员工来管：建档、定岗、派活、回执、验收、审批。不是又一个多 Agent 聊天窗口。

> 协作框架给你员工，我们给你人事部。

![截图](docs/screenshot.png)

## 它解决什么

一个人同时用几个 AI 之后，真正的问题不是"模型够不够强"：

- 这件事派给谁？谁接了？交没交？
- 这一步能不能让它自己拍板？不能的话，该找谁批？
- 昨天做到哪了，今天该往哪打？

Work妈咪 把这些做成文件，放在你自己电脑上：`org.json` 是编制，`tasks.json` 是任务，`approvals.json` 是审批，`conversation.json` 是对话。全是本地文件，直接看、直接改、直接备份。

## 有什么（v0.1）

| 模块 | 一句话 |
|---|---|
| 编制 `org.json` | 部门 / 岗位 / 职责 / 汇报线 / 在职与待岗 |
| 派活 | 说人话 → 选人 → 建任务卡 → 总线私信 → 对话流留痕（内置规则路由，可换总指挥 Agent） |
| 任务卡 | 编号 WM-MMDD-NN，有 owner、状态、进度流水、验收人 |
| 验收 | Agent 交活 → 待验收 → **你点「验收」才算完**。AI 不能自己盖章 |
| 待拍板 | 不可逆的事进审批箱，人批了才动 |
| 总线 `bus/` | 本地 MCP 消息总线：Agent 拿 token 入编，私信派活、回执叫醒 |
| 待你处理 | 等验收 / 超 2 小时没动静 / 超 24 小时没人接 / 待拍板 |
| 对话流 · 公告板 | 老板、总指挥、员工的来龙去脉都在 |

## 快速开始

需要 Python 3.10+ 和 Node.js 18+。仓库自带一份 demo 数据（三个示例员工：总指挥 / 写手 / 审核）。

```bash
# 1. 启动总线（默认 3721）
node bus/server.js

# 2. 启动工作台（默认 3900）
python workbench/app.py

# 3. 浏览器打开
http://127.0.0.1:3900
```

想跑通「派活 → 员工接活 → 交活 → 你验收」整条链路，再开一个示例员工：

```bash
python bus/workers/demo_worker.py --id writer
```

然后在页面输入框里说一句「写一篇……初稿」，回车 → 任务卡出现 → 几秒后自己变成「待验收」→ 你点「验收」。

想重置 demo 数据：`python scripts/seed_demo.py --force`

环境变量：`PORT`（3900）/ `HOST`（127.0.0.1）/ `WORKMOMMY_DATA`（数据目录）/ `BUS_URL`（http://127.0.0.1:3721）/ `BUS_TOKEN`（默认读 `bus/data/agents.json` 的 director）。

> 本地版没有登录鉴权，默认只绑 127.0.0.1；不要直接绑 0.0.0.0 暴露到公网。

## 仓库结构

```
bus/          本地 MCP 消息总线（server.js + guard.js + agents.json）
  workers/    示例员工 worker（demo_worker.py + bus_client.py）
workbench/    工作台（app.py 纯标准库 + index.html 单页 + data/ demo）
docs/         架构说明 + 截图
scripts/      seed_demo.py（demo 数据）、oss_scan.py（开源前脱敏扫描）
```

## 设计原则

1. **组织是一等公民**：编制是文件不是界面，改文件就改组织。
2. **不可逆必须人批**：删文件、对外发送、花钱、上线，AI 只能提，不能自己盖。
3. **AI 不能宣布完成**：最终验收章只能人点。
4. **数据在你手里**：全本地文件，不注册不联网也能跑。
5. **协议优先（MCP）**：Agent 可换、大脑可换，组织不塌。

## 状态

v0.1 骨架（2026-12）。计划中：编制编辑/入职向导、审批分级（L1 静默 / L2 人批）、准入校验、手机端。

## License

MIT
