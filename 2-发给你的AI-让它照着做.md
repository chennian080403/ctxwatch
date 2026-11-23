# 给你的 AI：装好 ctxwatch 上下文与 Token 监控（照这份做）

你（读这份文档的 AI）的任务：在**这台电脑**上把 `ctxwatch` 装好、跑通、并验证它真能报警。人只负责把压缩包丢给你、按提示给授权；解压、放文件、建软链、跑自检、试跑演示全部你自己做完，不要让人敲命令。

---

## 0. 先查环境（不问人，自己查）

| 要查的 | 怎么查 | 不满足怎么办 |
|---|---|---|
| 系统 | `uname -s` | 只支持 macOS / Linux（Windows 走 WSL，原生 Windows 不支持：脚本用了 `fcntl` 文件锁） |
| Python | `python3 -V` 或 `python3.11 -V` 等逐个试 | 必须 **3.9 ≤ 版本 ≤ 3.13**。太低（2.x / 3.6）找系统包管理器装新版；用 `pyenv`、`uv python`、Homebrew 装都行 |
| 命令目录 | `echo $PATH`、`ls -d ~/.local/bin` | 没有 `~/.local/bin` 就 `mkdir -p ~/.local/bin`；该目录不在 PATH 里就写进 `~/.zshrc` 或 `~/.bashrc` 的 `export PATH="$HOME/.local/bin:$PATH"` |
| 被监控的 AI 工具 | `ls -d ~/.pi ~/.claude` | **一个都没有也能装**：没有会话数据时只跑自检和示例数据，等人接上 Pi / Claude Code 后再监控 |
| 是否已装过 | `command -v ctxwatch`、`ls -d ~/.local/share/ctxwatch` | 已存在就先备份旧目录到 `~/.local/share/ctxwatch.bak-pi-$(date +%Y%m%d%H%M)`，别直接覆盖 |

查完先用一句话向人汇报结论（系统 / Python 版本 / PATH 是否就绪 / 有无可监控的会话来源），有问题先修完再往下走。

---

## 1. 它是什么、为什么值得装（装之前你得先懂原理，不然排错方向全错）

`ctxwatch` 是一个**单文件 Python 命令行工具**，不联网、不调模型、不需要任何第三方库。

**它干三件事：**

1. **算上下文还剩多少**：读 Pi（`--mode json` 事件流 + 会话文件）和 Claude Code 的对话记录（`~/.claude/projects/**/*.jsonl`），从每次模型调用的 `input + cacheRead + cacheWrite`（Pi）/ `input_tokens + cache_read_input_tokens + cache_creation_input_tokens`（Claude）算出「这次调用把上下文撑到多满」，再跟上限（模型的 `contextWindow`）比，得到**剩余百分比**。
2. **提前提醒**：剩余 ≤ `--warn`（默认 25%）立刻报警；≤ `--critical`（默认 10%）再报一次。报警会写 `alerts.jsonl`、更新 `summary.md`、打到 stderr、往任务目录的 `上下文提醒.txt` 里写一行；macOS 上还会弹系统通知。作用就是**在 AI 自己撑爆、开始胡写之前，提醒人「该交接上下文了」**。
3. **抓 Token 异常**（防烧钱）：
   - `spike`：本次 total 是该任务前面调用中位数的 3 倍以上（或单次超过 20 万 token）→ 一次性烧爆；
   - `duplicate`：同一段 prompt 在 300 秒内又调一次 → 无意义重复调用；
   - `retry`：同一个 prompt 报错后重试又报错、重试次数超过 3 次、`auto_retry_start/end` 显示自动重试失败 → **死循环重试在烧钱**。

**设计底线（别改，改了就不是这个工具了）：**

- **零依赖**：只用 Python 标准库。装的时候不要 `pip install` 任何东西，装上依赖反而是错的。
- **只报告、不动手**：它绝不压缩上下文、不杀进程、不切模型、不改任何人的配置。看到报警要采取行动的是人，不是它。
- **多 Bot 并存安全**：写状态用 `fcntl` 文件锁 + 「临时文件 + `os.replace`」原子替换，日志用 `O_APPEND` 追加，几十个任务同时跑不会写坏。

---

## 2. 安装：放哪、怎么建软链

参考脚本就在本文件夹 `3-参考脚本（作者机器上在跑的，AI照着改）/` 里，两个文件：

- `ctxwatch.py`：本体（单文件，逻辑全在里面）
- `ctxwatch`：bash 包装脚本，顺着软链找到真实目录后 `exec python3 ctxwatch.py "$@"`（所以随便建软链都不会失效）

**标准位置（Mac / Linux 一致）：**

```bash
mkdir -p ~/.local/share/ctxwatch ~/.local/bin
cp 3-参考脚本*/ctxwatch.py 3-参考脚本*/ctxwatch ~/.local/share/ctxwatch/
chmod +x ~/.local/share/ctxwatch/ctxwatch ~/.local/share/ctxwatch/ctxwatch.py
ln -sf ~/.local/share/ctxwatch/ctxwatch ~/.local/bin/ctxwatch
```

要点：

- **本体只有一份**（`~/.local/share/ctxwatch/`），`~/.local/bin/ctxwatch` 只放软链。别把 `ctxwatch.py` 和 `ctxwatch` 复制到 `~/.local/bin` 里再改，那样以后升级要改两处。
- 软链用**绝对路径**写（`ln -sf ~/.local/share/ctxwatch/ctxwatch ~/.local/bin/ctxwatch`）。
- 如果对方机器上 `~/.local/bin` 不在 PATH，按第 0 步加 PATH，然后 `hash -r` 或重开终端。
- 想放别处也可以（比如 `~/tools/ctxwatch/`），只要软链指过去；包装脚本 `ctxwatch` 会自动解析真实路径。

---

## 3. 验证：三步，全过才算装好

**第一步，命令能跑：**

```bash
ctxwatch --help
ctxwatch check --help
```

看到子命令列表（`start / watch / scan / check / status / tokens / alerts / stop / list`）和下面带「例：」的用法说明就对了。报 `command not found` → 是 PATH 或软链问题，回第 2 步。

**第二步，用假数据跑通一次（不碰任何人的真实会话）：**

```bash
T=$(mktemp -d)
cat > "$T/s.jsonl" <<'EOF'
{"type":"message_end","message":{"role":"user","content":[{"type":"text","text":"你好"}]},"timestamp":"2026-01-01T00:00:00Z"}
{"type":"message_end","message":{"role":"assistant","content":[{"type":"text","text":"在"}],"usage":{"input":1000,"output":50,"cacheRead":0,"cacheWrite":0,"totalTokens":1050}},"timestamp":"2026-01-01T00:00:05Z"}
EOF
CTXWATCH_HOME="$T/base" ctxwatch scan --name selftest --source "$T/s.jsonl" --context-window 5000
CTXWATCH_HOME="$T/base" ctxwatch status --name selftest
CTXWATCH_HOME="$T/base" ctxwatch tokens --name selftest
rm -rf "$T"
```

看 `status` 输出：应显示 1 次调用、已用 1,000 / 上限 5,000、**剩余 80%**。数字对得上就说明「读文件 → 算上下文 → 写状态」整条链路是通的。

**第三步，验证报警真的会响（这步最容易漏，别跳过）：**

```bash
T=$(mktemp -d)
cat > "$T/s.jsonl" <<'EOF'
{"type":"message_end","message":{"role":"user","content":[{"type":"text","text":"你好"}]},"timestamp":"2026-01-01T00:00:00Z"}
{"type":"message_end","message":{"role":"assistant","content":[{"type":"text","text":"在"}],"usage":{"input":4800,"output":50,"cacheRead":0,"cacheWrite":0,"totalTokens":4850}},"timestamp":"2026-01-01T00:00:05Z"}
EOF
CTXWATCH_HOME="$T/base" ctxwatch scan --name alerttest --source "$T/s.jsonl" --context-window 5000
CTXWATCH_HOME="$T/base" ctxwatch alerts --name alerttest --type context_critical
CTXWATCH_HOME="$T/base" ctxwatch check --name alerttest --source "$T/s.jsonl" --context-window 5000 ; echo "退出码=$?"
rm -rf "$T"
```

期望：`alerts` 里出现一条 `context_critical`（剩余 4%，低于 critical 10% 和 warn 25%），`check` 的退出码是 **2**（`2` = 剩余低于阈值，正是 Bot 用来判断是否该换上下文的信号）。三条都对上，这个工具就真能救命了。

**第四步（可选，有真实会话时做）：** 找到真实来源再跑一次只读检查，不动它任何东西：

```bash
ls -d ~/.claude/projects 2>/dev/null        # Claude Code
ls -d ~/.pi/profiles/*/sessions 2>/dev/null # Pi 各 profile
ctxwatch --json check --source ~/.claude/projects   # 不带 --name：只读、不写状态
```

---

## 4. 关键子命令

全局参数（写在子命令前后都行）：`--base-dir DIR`（等价环境变量 `CTXWATCH_HOME`）、`--json`（stdout 出 JSON，给程序吃）、`-q`（安静，只报警不回显）。

| 子命令 | 用途 | 典型写法 |
|---|---|---|
| `start` | 后台常驻监控（已在跑就直接退出 0，并打印 PID） | `ctxwatch start --name mybot --source claude --warn 25 --interval 30` |
| `watch` | 前台循环（`start` 跑的就是它，调试用） | `ctxwatch watch --name mybot --source claude --interval 10` |
| `scan` | 增量扫一次并重写 summary，适合塞进 cron | `ctxwatch scan --name t1 --source '~/raw/R1_*.jsonl'` |
| `scan --stdin` | 边跑边监控，把模型的 JSON 输出喂进来 | `pi --mode json "任务" \| tee raw.jsonl \| ctxwatch scan --name t1 --stdin --label R1` |
| `check` | 立刻算「最近一个会话还剩多少」，退出码给程序用 | `ctxwatch check --name t1 --source claude ; echo $?` |
| `status` | 是否在跑、PID、各会话剩余%、累计 token、告警数 | `ctxwatch status --name t1 --exit-code` |
| `tokens` | 累计 token、费用、异常汇总（带 `--source` 会先扫一遍） | `ctxwatch tokens --name t1 --source claude` |
| `alerts` | 查告警 | `ctxwatch alerts --name t1 --since 1h --type context_warn,retry` |
| `stop` / `list` | 停任务（SIGTERM，最多等 5 秒）/ 列全部任务 | `ctxwatch stop --all` / `ctxwatch list` |

**`--source` 可重复写，支持的写法：**

- 文件 / 目录 / glob（目录递归找 `*.jsonl`，glob 要加引号）
- `claude` → `~/.claude/projects`；`claude-a` → `~/.claude-a/projects`
- Pi profile 名（如 `myprofile`）→ `~/.pi/profiles/myprofile/sessions`；`agent` → `~/.pi/agent/sessions`
- `-`（或 `scan --stdin`）→ 标准输入

不给 `--source` 时默认读 `~/.pi/profiles/*/sessions`、`~/.pi/agent/sessions`、`~/.claude/projects`，不存在的自动跳过。

**退出码**：`0` 正常 / `1` 出错（`check` 遇到没来源、没用量、上限未知也算错）/ `2` 剩余 ≤ warn（只有 `check` 和 `status --exit-code` 会给）。

---

## 5. 阈值与调参（想改就改这几个）

优先级：**命令行参数 > 环境变量 > 任务 `config.json`（`start` 时自动存）> 默认值**。

| 参数 | 环境变量 | 默认 | 什么时候改 |
|---|---|---|---|
| `--warn` | `CTXWATCH_WARN` | 25 | 想让提醒提前一点就调高（如 30～40），嫌烦就调低 |
| `--critical` | `CTXWATCH_CRITICAL` | 10 | 二级红线，必须小于 warn |
| `--hysteresis` | `CTXWATCH_HYSTERESIS` | 5 | 回差：剩余回到「阈值+5%」以上才重新布防（compaction 后自动复位），别设 0，否则会连环报警 |
| `--interval` | `CTXWATCH_INTERVAL` | 30 秒 | 提醒延迟上限就是这个值；想更灵敏调小（10～15） |
| `--context-window` | `CTXWATCH_CONTEXT_WINDOW` | 查 models.json | 模型上限查不到（`unknown limit`）时手动指定 |
| `--claude-context-window` | `CTXWATCH_CLAUDE_CONTEXT_WINDOW` | 200000 | Claude 用非默认上限时改（模型 id 带 `[1m]` 的自动按 1,000,000 算） |
| `--spike-mult` / `--spike-window` / `--spike-abs` | `CTXWATCH_SPIKE_MULT` 等 | 3 / 20 / 200000 | 单轮突增判定：倍数、参考的中位数样本数、绝对上限 |
| `--dup-window` | `CTXWATCH_DUP_WINDOW` | 300 秒 | 重复调用判定的时间窗 |
| `--max-retries` | `CTXWATCH_MAX_RETRIES` | 3 | 同一 prompt 重试几次算死循环 |
| `--price-in` / `--price-out` / `--price-cache-read` / `--price-cache-write` | `CTXWATCH_PRICE_*` | 0 | 想要「估算费用$」就填单价（美元 / 百万 token） |
| `--no-notify` | `CTXWATCH_NO_NOTIFY=1` | 关 | 不想被 macOS 弹窗打扰时加 |

上限（`contextWindow`）的查找顺序：命令行/环境变量 → 会话所在 profile 的 `models.json` → `~/.pi/agent/models.json` → 各 `~/.pi/profiles/*/models.json`。**它只读 `contextWindow` 和模型 id 两个字段，apiKey / baseUrl 等其他字段既不读也不输出**（这点别"优化"掉）。

阈值默认值的含义：warn 25% 是「还有四分之一空间，够收尾和交接」；critical 10% 是「马上要爆，立刻停手」。两者都用一次越线只报一次 + 回差复位，所以不会刷屏。

---

## 6. 落地：接进 Bot / 定时任务

**放哪**：跑 `start` 时任务名（`--name`）自己定，状态写到 `~/.ctxwatch/<任务名>/`（想换地方用 `--base-dir` 或 `CTXWATCH_HOME`），里面是 `calls.csv`、`calls.jsonl`、`alerts.jsonl`、`summary.md`、`status.json`、`state.json`、`config.json`、`watch.pid`、`watch.log`，提醒过还会有 `上下文提醒.txt`。这些是可随时删的观测数据，别当配置备份。

**给 Bot 用的三段式（最常用，复制即用）：**

```bash
# 长任务开始
ctxwatch start --name "$TASK" --source claude --warn 25

# 每做完一步检查一次
ctxwatch check --name "$TASK" --source claude ; rc=$?
if [ $rc -eq 2 ]; then echo "提醒：上下文剩余 ≤25%，该切换/交接上下文了"; fi

# 结束
ctxwatch stop --name "$TASK"
```

**其他接法：**

- **定时巡检**（cron，每 10 分钟扫一次，适合不想挂常驻进程的机器）：
  `*/10 * * * * ~/.local/bin/ctxwatch scan --name daily --source claude >> ~/.ctxwatch/cron.log 2>&1`
- **边跑边盯**（管道喂进去，任务结束就完整落盘）：
  `pi --mode json "任务" | tee ~/raw/run.jsonl | ctxwatch scan --name pipe --stdin`
- **只要机器可读结果**（给别的脚本/机器人用）：`ctxwatch --json status --name t1`、`ctxwatch alerts --since 30m --json`、`ctxwatch check ... ; echo $?`。
- **多个 Bot 并行**：每个 Bot 一个 `--name`，可以共用同一个 `--base-dir`（文件锁保证安全），也可以各用各的 `--base-dir`。

---

## 7. 排错清单

| 现象 | 原因 | 怎么修 |
|---|---|---|
| `ctxwatch: command not found` | `~/.local/bin` 不在 PATH，或软链没建 | `ls -l ~/.local/bin/ctxwatch` 看软链是否存在且指向本体；`echo $PATH` 里有没有 `~/.local/bin`；改完配置后 `hash -r` 或重开终端 |
| `Permission denied` | 包装脚本丢了可执行位 | `chmod +x ~/.local/share/ctxwatch/ctxwatch ~/.local/share/ctxwatch/ctxwatch.py` |
| `python3: command not found` / 版本报语法错（`SyntaxError`） | Python 低于 3.9 | 装 3.9～3.13 的 python3，确认 `python3 -V` 是新版本；多版本共存时把 `~/.local/share/ctxwatch/ctxwatch` 里的 `python3` 改成 `python3.11` 这类具体命令 |
| 上下文上限显示 `unknown limit`，从不提醒 | 没在 `models.json` 里找到该模型的 `contextWindow` | 手动加 `--context-window 200000`（或对应上限），或设 `CTXWATCH_CONTEXT_WINDOW`；Claude 用 `--claude-context-window` |
| `status` 里调用数是 0，什么都没监控到 | 来源没指对，或该工具根本没留会话 | `ls` 确认来源路径里真有 `*.jsonl`；`ctxwatch scan --name t --source <路径> ` 手动跑一次看「新增 N 次调用」；Pi 用文本模式（`pi -p --no-session`）时**没有用量也不存会话，监控不到**，改用 `--mode json` 或让 Pi 存会话 |
| 提醒没弹窗（macOS） | 通知权限没给终端 / 关闭了通知 | 提醒本身还写进了 `alerts.jsonl` 和 `上下文提醒.txt`，不影响功能；要弹窗就去「系统设置 → 通知」允许终端通知，或干脆只用 `alerts` 查 |
| 一直重复报同一条 | 阈值设成了 0 或回差没生效 | 保持 `--hysteresis` 默认 5；同会话同级别越线只报一次，回到「阈值+回差」以上才重新布防 |
| `start` 说已经在运行 | 同名的 `watch.pid` 还活着 | 正常行为（退出码 0）；要重启先 `ctxwatch stop --name 名字` |
| 任务卡在"运行中"但其实没进程 | 机器重启遗留的 pid 文件 | `ctxwatch stop --name 名字` 清掉 pidfile，再 `start` |
| Windows 上跑不起来 | 用了 `fcntl`（POSIX 文件锁） | 用 WSL，或在 Windows 上只做 `scan` 级别的轮询（需要改代码，别硬改） |
| 想删干净 | — | `ctxwatch stop --all`；`rm -rf ~/.local/share/ctxwatch ~/.local/bin/ctxwatch ~/.ctxwatch`（最后这个是数据目录，删了历史告警就没了，先确认） |

排错原则：先用 `ctxwatch --json ...` 看结构化输出定位是哪一层（读文件 / 算上下文 / 写状态），别一上来就改代码。改之前把 `~/.local/share/ctxwatch` 整个备份一份。

---

## 8. 交付给人工确认（就这一句）

装完、三步验证全过之后，向人汇报：装在哪（`~/.local/share/ctxwatch/`）、命令在 `~/.local/bin/ctxwatch`、Python 版本、自检结果（剩余 80% / 报警退出码 2 都对上了）、当前监控到哪些会话来源（没来源就说明等人接入 Pi 或 Claude Code 再开 `start`）。然后问一句要不要现在就把常驻监控挂上、阈值用不用改。
