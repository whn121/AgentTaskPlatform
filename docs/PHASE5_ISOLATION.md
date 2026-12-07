# Phase 5：Linux 多 UID 隔离切片

本轮实现权限与生命周期基础，不执行 80 次实验，不宣称 Phase 5 完成。
**当前尚未通过管理员宿主验收**：开发会话 UID=1000，cgroup 挂载只读，固定部署不存在。
非特权单测不是多 UID/cgroup 验收。真实验收必须运行下述管理员入口，不能用同 UID 运行替代。

## 实际架构与保留的控制点

```mermaid
flowchart TD
    C[atp-control 997:989<br/>Runtime / SQLite / Budget / Report gate]
    B[root 固定 broker<br/>UID 切换 / cgroup / 生命周期 journal]
    A[atp-agent 995:988<br/>独立 FakeModel 决策进程]
    T[可信 ToolService → 既有 ToolRunner<br/>固定 supervisor / worker，UID 997]
    E[atp-evaluator 994:987<br/>固定私有 score.py]
    C -->|SO_PEERCRED 校验的 Unix socket| B
    B -->|加入 cgroup 后降权，固定 exec| A
    C <-->|继承的 socketpair，长度有界 JSON| A
    C -->|原决策解析、授权、预占及派发许可| T
    T -->|原始来源核验后的 Evidence| C
    C -->|drain| B
    B -->|cgroup.kill → procs 空 + populated=0| B
    C -->|仅已通过原报告门禁的报告| B
    B -->|再次核验清空后启动| E
    E -->|固定 schema、身份与 report_hash 校验| B
```

控制面没有降到 Agent UID。Runtime 的预算、轮次、工具调用和 deadline 仍由原事务实现掌握。
FakeModel 的脚本推进、延迟/故障及响应执行在 Agent 子进程中；可信 Runtime 保留上下文投影、重试、输出解析、调查状态、工具派发和报告校验。
Agent 的工具请求就是原 `act` / `investigation-execution-v1` 决策，经现有 registry/schema、任务授权、预算与 Evidence 来源校验，才由 ToolService 执行。
IPC 没有 shell、SQL、任意文件读取、任意入口、UID、环境变量或预算修改操作。
既有固定工具实现属于可信计算基，运行在控制 UID，继续使用原 supervisor/lifeline 和清理检查；本轮没有把它们变成不可信插件。
Agent 自己创建的任何子孙进程属于 Agent cgroup，不能以工具 supervisor 的 PID/PGID 证明替代其清空证明。

`RuntimeRepository.attach(..., investigation_case=bundle, investigation_execution=True, final_report_gate=True,
isolation_policy={"mode":"linux-uid-cgroup-v1","deployment_digest":digest})` 显式开启隔离。
digest 只能来自固定 broker 的 `BrokerClient.check()`。配置存入既有不可变 `runtime_configs`，受原 hash/回执/恢复校验保护；无需新数据库迁移。
旧任务省略该参数，保持原行为。隔离任务缺少 `IsolatedFakeModel`、部署 digest 改变、自检失败时拒绝派发。
入口示例见 `scripts/isolation_control_probe.py`；这是管理员验收载荷，未接真实模型。

## 身份及固定部署

| 路径 | 所有者 | 权限 | 用途 |
|---|---|---|---|
| `/opt/atp` | root:root | 0755 | 固定部署根 |
| `/opt/atp/code`、其子目录 | root:root | 0555 | Python 标准库之外的项目运行代码 |
| `/opt/atp/code` 内 `.py/.sql` | root:root | 0444 | 无答案、测试、项目文档或开发虚拟环境 |
| `/opt/atp/public` | root:root | 0555 / 文件 0444 | 只导入 CaseBundle 明确列出的公开文件 |
| `/opt/atp/private` | root:987 | 0750 | 私有材料；control 和 Agent 均不能遍历 |
| 私有 `answer.json`、`score.py` | root:987 | 0440 | 仅 root / Evaluator 可读 |
| `/opt/atp/broker` | root:root | 0700 / 文件 0400 | 固定 root 入口和降权 gate |
| `/opt/atp/admin` | root:root | 0700 / 文件 0400 | 固定宿主验收脚本和 Control 验收载荷 |
| `/opt/atp/install-state.json` | root:root | 0400 | 安装事务状态，运行要求 ready |
| `/opt/atp/deployment.json` | root:root | 0400 | 部署基线，不公开私有材料指纹 |
| `/var/lib/atp` | root:root | 0755 | 状态根 |
| `/var/lib/atp/control` | 997:989 | 0700 | 控制状态、快照、工具生命周期锁 |
| `control/tasks.db` 及存在的 WAL/SHM | 997:989 | 0600 | Agent / Evaluator 不能访问 |
| `/var/lib/atp/broker` | root:root | 0700 / journal 0600 | 独立于控制进程的生命周期事实 |
| `/run/atp` | root:989 | 0750 | 控制 IPC 根 |
| `broker.sock` | root:989 | 0660 | broker 同时验证对端内核 UID=997 |
| `/sys/fs/cgroup/atp-isolated/<run-hash>` | root:root | 0755；接口不向 Agent 委派 | 单次运行及其后代 |

进程清空补充组，使用真实/有效/saved UID/GID，设置 no_new_privs，关闭 core dump，固定 cwd、解释器和环境，仅继承白名单 FD。
gate 在 setresuid 前读取 `/proc/sys/kernel/cap_last_cap`，对全部 capability 执行 `PR_CAPBSET_DROP` 并用 `PR_CAPBSET_READ` 验证清除；同时清空 ambient set、关闭 keepcaps。随后清空补充组，设置 real/effective/saved GID 和 UID。降权后显式 capset 清空 effective/permitted/inheritable 全部 64 位，设置 NoNewPrivs、non-dumpable 并保留既有资源限制。
non-dumpable 只在 gate 中设置；exec 可能重置 dumpability，不承诺运行入口持续禁止同 UID ptrace。
gate 在 ready/exec 前核验 getresuid/getresgid/getgroups 及 `/proc/self/status` 的四个 UID/GID、Groups、NoNewPrivs=1、CapEff/CapPrm/CapInh/CapBnd/CapAmb 全为 0，并从 `/proc/self/cgroup` 核验唯一 cgroup v2 membership。
root broker 在 ready 后独立从 `/proc/PID/status`、`/proc/PID/cgroup` 复核相同字段；不相信 Agent 自报身份。任何 prctl/capset、降权、proc 读取或字段校验失败都不能继续 ready/exec；broker 启动失败路径杀死直接 gate 并 drain 整组。
Agent 没有 sudo/root 权限，也不继承数据库、root 文件或私有目录 FD。
自检还扫描 cgroup 迁移接口，拒绝 Agent 可写的迁移目标及不受支持的 ACL，防止自行移出 cgroup。

## 生命周期与恢复

root journal 使用临时文件、原子 rename、文件和父目录 fsync；状态为 creating → starting → running → draining → drained → scored。
先持久化意图，再排他创建 cgroup；固定 gate 先写自身 PID 到 `cgroup.procs`，再降权和 exec Agent，消除先执行后迁移窗口。
启动锁由 root gate 继承并在最终 exec 时关闭，覆盖 fork 后尚未加入 cgroup 的窗口；清理/恢复必须确认该锁不再被占用，不能用此时的空 cgroup 代替启动进程退出证明。
gate 在降权前后均登记 pdeathsig=SIGKILL 并复核父 PID；root 父进程崩溃时，尚未进入 Agent 代码的启动进程也不会继续派发。
Agent 启动只允许一次。重开已存在的 run 仅核对绑定并清理，不重新派发旧 Agent。
broker socket EOF、原任务绝对 deadline、取消、协议错误和正常退出路径均触发整组清理。
写 `cgroup.kill=1` 后轮询 `cgroup.procs` 和 `cgroup.events`，要求进程列表为空且 `populated=0`；缺文件、额外子 cgroup、权限漂移、超时均不是清空证明。
失败的 root journal 保持 draining，Runtime 不释放任务槽；可安全终结时标记任务失败并保留 draining 槽。
Evaluator 在 drained/scored 状态并再次核验内核清空后才启动，使用独立 cgroup；输出校验后也要清空其 cgroup。
成功回执持久化后删除已空 Agent cgroup；记录删除事实。取消/失败的空组保留供恢复审计，不会被视作活动任务复用。
删除后到删除事实落盘之间崩溃会保守拒绝恢复，需管理员核对，不伪造清空证明。

broker 单实例 flock；重启时先枚举并清理所有遗留 cgroup，再处理 journal，全部确认后才监听新请求。
SIGTERM/SIGINT 走 finally 清理；SIGKILL/宿主崩溃须重启 broker 后恢复清理。missing cgroup、不可杀任务或损坏 journal 导致拒绝服务/评分，保留人工维护空间。
控制面按原恢复策略将未知模型派发保守失败；不会重置预算/deadline、自动重复旧 Agent 调用或重跑已提交步骤。
`evaluate_isolated()` 仅接受原报告门禁已提交且 completed 的任务；取消/失败任务不能评分。

共享 Agent UID 的隔离运行在 broker 内串行，防止同 UID 的两个 Agent 通过 ptrace/信号互相影响。
原两个数据库执行槽及预算不变；同一 adapter 在前一运行清理后可顺序绑定下一个任务。
本切片不提供多任务并行隔离；若需要并行，应分配每次运行独立 UID/namespace，再设计隔离和并发协议。

## 自检与真实结果记录

启动和每次任务打开均检查身份、部署基线、代码/公开材料 hash、私有答案 inode/size/mtime/ctime、文件类型、nlink、ACL、所有者/权限和控制 DB/sidecar 权限。
私有答案自检只检查 metadata 和 `open(2)`，不读取答案字节；公开案例探针还实际 read(2) 一个公开字节。
新增文件、符号链接、硬链接、配置或所有者/权限改变都会拒绝启动；Evaluator 前再次运行检查。

| 实际降权探针 | 要求 | 本会话真实结果 |
|---|---|---|
| Agent → 公开 case manifest | open/read 成功 | 未运行：无管理员 UID 切换和固定部署 |
| Agent → 私有答案 | EACCES / Permission denied | 未运行，同上 |
| Agent → 私有评分代码 | EACCES | 未运行，同上 |
| Agent → 控制 DB | EACCES | 未运行，同上 |
| Evaluator → 私有答案、评分代码 | open 成功，不读取答案内容 | 未运行，同上 |
| Evaluator → 控制 DB | EACCES | 未运行，同上 |
| Agent → broker socket | connect EACCES | 未运行，同上 |
| Agent 子孙 → 同一 cgroup；setsid 后仍可整组清理 | 内核 membership + 空组证据 | 未运行：当前 cgroup 挂载只读 |

管理员测试输出每项 errno、清空事实和 unittest 结果；不能将上表的“要求”填写成已观测的结果。
当前 `score.py` 只返回 `isolation-receipt-v1 / not_scored`，实际验证 Evaluator UID、私有文件打开权限、报告 hash 和启动顺序。
仓库尚无可执行质量评分器，本切片没有实现/运行答案语义评分，不产生分数或根因质量声明。
未来质量评分必须替换经过管理员审核、部署基线固定的私有评分入口及严格结果 schema，不得将答案复制到 code/public。

## 最小管理员命令

请在宿主 WSL 管理员终端执行；当前 Codex 沙箱内不执行 sudo、不放宽沙箱、不给 Agent 授权。
安装器只接受全新目录，已有 `/opt/atp`、`/var/lib/atp` 或 `/run/atp` 时直接拒绝，避免覆盖活动部署。
先审阅本次代码，确认三个账号 UID/GID 与用户提供值一致，且无额外补充组。

```bash
# 安装器自身必须先审阅，再作为数据复制到 root 管理的目录。
# /usr/local/libexec 必须事先存在，root-owned，无 group/other 写权限或 ACL。
# 若已有同名安装器，先由管理员审计保留，不能直接覆盖未知文件。
sudo install -o root -g root -m 0400 /home/whn/AgentTaskPlatform/scripts/install_isolation.py /usr/local/libexec/atp-install.py
# 再核对这份固定安装器的内容及 SHA-256 与管理员已审阅版本一致。
sudo /usr/bin/python3 -I -B /usr/local/libexec/atp-install.py

# 为专用子树提供 memory/pids controller；若已启用可省略。
sudo sh -c 'printf "%s\n" "+memory +pids" > /sys/fs/cgroup/cgroup.subtree_control'

# 自行启动并关闭专属 broker，执行 12 项宿主验收；先停止已有 broker。
sudo /usr/bin/python3 -I -B /opt/atp/admin/verify_isolation_host.py

# 验收后，前台启动固定 root broker（另一个终端运行 control）。
sudo /usr/bin/python3 -I -B /opt/atp/broker/entry.py
```

`/run/atp` 为临时目录，宿主重启后需 root 重建：`sudo install -d -o root -g atp-control -m 0750 /run/atp`。
不要递归 chmod/chown 项目、不要通过 sudoers 给 Agent 开口，也不要直接以 Agent UID 运行整个项目。
control 启动应使用固定部署代码与 `/var/lib/atp/control/tasks.db`，`setpriv --reuid=997 --regid=989 --clear-groups --no-new-privs --bounding-set=-all`，不从 `/home/whn` 加载运行代码。
示例控制载荷仅用于验收，由宿主测试 root 传给降权的 Python；不是面向 Agent 的可执行命令协议。

## 安装执行路径、信任边界与失败恢复

安装器自身是管理员审核的 bootstrap，必须位于 `/usr/local/libexec/atp-install.py`，不能直接 root 执行工作区脚本。它仅依赖系统 Python 标准库，要求 `-I -B`，检查自身与所有祖先 root 所有、无 group/other 写权限、无符号链接/ACL；自身还必须为单链接普通文件。脚本内自检不能让一份未经审阅、已经开始运行的恶意脚本变安全，因此“先审阅并核对 root 副本”是管理员责任。

完整安装路径：bootstrap preflight → 排他创建 `/opt/atp`（初始 0700）→ 持久化 copying → 创建状态/IPC 根 → 逐项复制 CODE_FILES、PUBLIC_FILES 和固定私有/管理员入口 → 持久化 validating → 系统 Python 独立进程从 `/opt/atp/code` 导入 CaseBundle/layout → 校验公开清单和内容 → 创建 deployment.json → validate 与真实降权访问 probes → 原子持久化 ready → 返回部署 digest 和探针结果。

部署源码 `/home/whn/AgentTaskPlatform` 仅作为输入数据。白名单为逐文件字面量，禁止递归发现新源码；所有 `.py/.sql`（包括私有 scorer、gate、宿主验收入口）在复制前匹配 bootstrap 内固定的 SHA-256。任何代码改动都必须重新审核、更新 bootstrap 内固定值，再安装这份审核后的 bootstrap；不能从工作区动态生成并信任摘要。固定值不包含私有答案内容或其 hash。
读取源码逐层使用目录 FD + O_NOFOLLOW；只接受单链接、有界普通文件，拒绝复制期间可见的内容变化。目标文件使用 O_EXCL，root ownership 和最终权限写入并 fsync。先完成 root 写入数据库，再把 control 目录交给 UID 997，避免 root 在 Control 可改写的目录中继续创建数据库。普通用户无法通过随后修改源文件改变已部署副本。

部署校验仅从新 root-owned 副本导入，不把 SOURCE、cwd、PYTHONPATH 或开发虚拟环境加入搜索路径。代码固定值把管理员审阅内容绑定到副本，但不构成对经审核代码安全性的自动证明。运行入口则是 `/opt/atp/broker/entry.py` → 已部署 broker → `/opt/atp/broker/gate.py` → 降权后的固定 Agent 或私有 Evaluator；宿主验收也只执行 `/opt/atp/admin` 副本。

install-state 使用临时文件、原子 replace、文件和目录 fsync。正常顺序 copying → validating → ready；可捕获异常写入 failed（仅阶段、异常类型，不复制子进程原始诊断或答案）。SIGKILL/断电可能留下 copying、validating、缺失状态或临时文件，均不作为完成。布局验证排除可变安装状态文件的内容，但单独要求其 root:root/0400/普通单链接无 ACL 且精确为 ready；manifest 仍检查其余不可变路径。验证阶段的专用参数只接受 validating，普通 broker/Control 校验始终要求 ready。提交失败还尝试将 BASE 改回 0700，使其偏离已校验 manifest。

**恢复策略（管理员人工处理，不在本轮执行）**：

1. 停止并禁用 broker/Control 自动启动，确认没有相关进程、socket 活动及未清空 cgroup；已有部署视为可能活动，不能根据 failed 字段自行删除或覆盖。
2. 保留并检查三个根目录、install-state、deployment.json 及 `.install-state.tmp`。缺失或损坏状态也按未完成处理；不手改为 ready，不继续半次安装。
3. 确认没有活动状态后，由管理员将存在的根目录分别在原父目录内 rename 为带唯一时间标识的 root-only 隔离备份（例如 `/opt/atp.failed.<id>`、`/var/lib/atp.failed.<id>`、`/run/atp.failed.<id>`），保留数据、权限与审计记录，特别保护 private 及数据库；若有活动/来源不明部署，先完成独立审计与恢复。
4. 三个固定路径全部不存在后，修正账号/controller/代码审核等原因，再运行重新核对过的固定 bootstrap。安装器不支持原地 resume、不自动回滚或删除任意根目录。原备份由管理员另行决定保留策略。

本轮未运行以上 root 安装/恢复命令；fsync/断电恢复和真实凭证切换仍须宿主验收。

## 测试及交付文件

非特权测试：`python3 -m unittest discover -s tests/isolation -v`。
既有完整回归：`python3 -m unittest discover -s tests/control -v`。
本轮新增 **33 项**非特权安全测试：安装流程 20 项、Gate/Broker 权限检查 13 项。连同原隔离测试合计 **83/83 通过**，耗时 **13.496 秒**，记录见 `validation/phase5/security-isolation-unit.log`。
覆盖固定白名单/代码摘要、工作区投毒不导入、独立校验进程的部署模块来源、逐层 no-follow、单链接/普通文件、复制变动、O_EXCL、防覆盖、已有根及悬空链接拒绝、失败/中断/提交 fsync 故障与状态门禁；凭证及 capability 测试使用明确 mock，不进行真实降权。
本轮既有 Control 完整回归 **417/417 通过，1745.050 秒**，记录见 `validation/phase5/security-control-regression.log`。两套测试合计 **500/500 通过**；新增 33 项已计入隔离套件，不重复计数。历史回归日志保留，不计作本轮执行结果。
新增探针/宿主验收不读取答案内容。原样执行的 `tests/control` 包含既有私有夹具 hash/canary 用例，这些旧用例会在可信测试进程内部读取原私有 fixture，日志不输出答案；因此“所有测试进程均不读取答案”的要求不能作为本次全量回归的已满足项。未修改或删除这些既有测试。
本轮没有执行 root 安装、特权探针或宿主验收。除既有项目，还需在宿主核对固定 bootstrap 所有者/祖先/ACL/代码摘要拒绝行为、真实失败与重启后的安装状态，以及两种角色降权后 CapEff/CapPrm/CapInh/CapBnd/CapAmb=0 的内核证据。

宿主验收：12 项，涵盖真实访问探针、Runtime→工具/Evidence→报告→Evaluator、多次启动/评分、取消、控制面崩溃、broker SIGKILL 恢复、setsid 后代、非空组阻评分、权限/owner 漂移和清理故障注入。
不可杀内核任务不能安全制造，drain 失败使用明确标注的故障注入；真实 kill/空组/后代继承由独立宿主用例验证。

本轮修改生产代码：`scripts/install_isolation.py`、`agent_task_platform/isolation/{gate,layout,broker}.py`；修改本文。
本轮新增：`tests/isolation/test_installation.py`、`tests/isolation/test_gate.py`；结果日志 `docs/validation/phase5/security-{isolation-unit,control-regression}.log`。
既有 Runtime 隔离接入及其他 Phase 5 文件保持原实现，本轮没有修改 `runtime/engine.py`、`runtime/repository.py`、001～008 迁移、冻结案例、私有答案、既有测试或预算/deadline/进程/内存限制，也没有增加依赖、seccomp、namespace 或质量评分功能。

## 威胁边界与未覆盖事项

可信：管理员/root、控制面、broker、固定工具实现、部署的 Python/标准库/内核、经审核的私有评分程序。
不可信：Agent 进程及后代、模型决策、任务输入、公开源文件内容、IPC 返回的提议/评分结果。
此实现不抵御宿主 root、恶意 root 进程、内核漏洞或可信控制面/工具/评分器被攻陷。
没有网络 namespace、出站网络阻断、seccomp syscall 白名单或完整 mount/chroot 文件系统沙箱；Agent 仍可读取宿主本来允许该 UID 读取的其他世界可读文件、使用共享 `/tmp`，并可能尝试资源耗尽/侧信道。
CPU/I/O/网络耗尽未完整限制；仅配置 pids.max=64、memory.max=512MiB 和任务 deadline；这些不是防恶意 root 的机制。
没有并发不可信 Agent、多机隔离或数据库外部备份/ACL/管理员主动复制答案的保护承诺。
真实宿主测试未通过前，隔离能力保持待验收，不作为后续实验可信性已成立的依据。
