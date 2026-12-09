# Phase 6.1.2 升级事务 v2：人工审查说明

本轮修改限于升级源码、隔离测试源码和本文档，修复 R1 回滚目录持久化及 R2 终态日志持久化确认。验证仅限私有临时 fixture 中的隔离测试，没有执行升级、安装或恢复的真实 CLI（含 dry-run）、真实部署、宿主机验收脚本或服务操作，也没有访问真实部署路径。仍须人工审查后另行授权真实部署；隔离测试通过也不构成宿主部署验收。

## 事务与恢复

只接受 `atp-phase612-v2`。旧版 v1 证据不能提供 inode 归属，必须保留现场并人工审查；不能转换、补猜或放宽验证。原 `transaction.json` 是不可变初始快照，后续为连续编号的 `record-00000001.json` 等不可变快照；每条包含前条 SHA256，校验完整链、固定事务 UUID、不变的原始目标描述和只追加的文件收据。未知版本、状态、目录内容、记录缺口或链不符均拒绝，不删除证据。

本轮 v2 schema 新增 `backup_receipts`（按已知备份路径只追加的 inode/属性/内容收据）和 `aborted_missing_backups`（仅 aborted 为明确的缺失备份文件名列表，其他阶段为 null）。缺少这些字段的既存 v2 记录也必须保留现场并人工审查；不会自动转换或从现有文件补造身份。每次追加最多增加一个 artifact 或一个备份收据，不能同时变更阶段；事务身份、originals、artifact 前缀和已有备份收据不可变。

正常路径：

`preparing → prepared → updating → commit-intent → committed`

- `preparing`：保存原始目标身份及属性，逐个先登记备份收据、再排他发布备份；未授权任何部署写入。中断后完整检查旧部署、原始身份和全部已存在备份，显式恢复只追加 `aborted`。无法验证部分备份时拒绝追加，保留 preparing 证据供人工审查。
- `prepared`：所有备份与完整计划 manifest 已验证；部署仍须为原始旧版本。
- `updating`：先持久化更新意图，再发布 `validating`，再安装四个代码文件，最后替换 manifest。
- `commit-intent`：完整新树和 `layout.validate(_installation=True)` 已通过，才能发布 ready。
- `committed`：仅在 ready 的文件和父目录 fsync 成功后追加。每次恢复都核对全部目标归属、完整新树、ready 和 `layout.validate()`；不自动回滚已提交版本。

显式回滚路径：

`prepared/updating/commit-intent → rolling-back → rollback-ready → rolled-back`

写入任何文件（包括清理临时文件、更新 state、追加事务记录）之前，先核验全部六个目标、全部具名临时文件、所有备份及其余完整部署树。允许目标状态仅为：本事务记录的原始旧 inode/属性/内容、本事务持久化登记的新 inode/属性/内容、本事务登记的已恢复旧 inode/属性/内容，以及新增 session 文件原始不存在的状态。新文件必须匹配 forward 收据才能删除。同内容但未知 inode 也拒绝。

进入 `rolling-back` 后，先清理核验过的临时文件，发布 validating，再恢复旧代码、删除本事务新增文件、恢复旧 manifest。完整旧树及验证通过后记录 `rollback-ready`，最后恢复旧 state 的原始字节和支持的属性，再记录 `rolled-back`。在 `rollback-ready` 中断可继续发布旧 ready；已可见且属性匹配则不重复替换，但仍须补充目录同步。所有终态均检查实际部署；与终态不一致时保留现场并拒绝，不能猜测应提交或回滚。

R1 持久化屏障在 `save_record()` 内实施：发布 `rollback-ready` 或 `rolled-back` 前，先完整核验当前记录、全部目标、临时文件、备份、完整树及拟进入阶段，再逐个 fsync 六个目标的全部不同父目录：`/opt/atp`、代码的 `isolation`、`models` 和 `runtime` 目录。固定临时路径与相应目标同目录，因此也覆盖临时文件清理。即使旧代码或 manifest 已匹配、session 已不存在、临时文件已消失、旧 state 已恢复，也不能跳过该屏障。任一目录 fsync 失败即停止，不能追加该阶段记录。只有部署目录同步全部成功，才创建、fsync 并发布新日志记录，最后 fsync 事务目录。

发布、fsync 或信号失败后停止写入；不使用旧的内存状态自动回滚，不执行兜底覆盖。显式恢复重新加载磁盘记录：例如 committed 记录发布前失败为 pending，发布后目录 fsync 报错则可能看到 committed；两者均依据对应实际部署检查处理，不把终态改回 validating。

R2 区分可见性与持久性：`load_record()` 只验证当前可见日志链，`verify_terminal()` 只读验证部署和证据，二者不能证明此前的目录 fsync 已成功。恢复看到 committed、rolled-back 或 aborted 后，`--recover --apply` 必须先完整验证终态，再 fsync 事务目录；只有同步成功才报告 `durability confirmed`。同步失败返回失败，保留全部证据。该操作不追加记录、不替换部署文件，但执行持久化操作，因此输出 `writes=true`；重复执行仍会重新同步。只读恢复不执行 fsync，输出 `visible terminal` 和 `durability not confirmed (read-only)`、`writes=false`，不能将其作为持久终态确认。

### 事务写入前的核验顺序

`inspect_transaction()` 只接受 prepared、updating、commit-intent、rolling-back、rollback-ready、committed、rolled-back；它只读，不调用任何记录写入函数。完整预检顺序是：重新读取并比较当前完整日志链 → 可信祖先和部署目录检查 → 完整备份集及每个备份身份/哈希 → 已登记 artifact 的计划合法性 → 六个目标身份/内容/属性 → 全部已有固定临时路径的完整收据 → 排除这六个目标后的完整部署树 → 当前阶段允许的真实树、state 和恢复属性。

`save_record()` 和 `save_artifact()` 在自身入口实施核验，不能靠调用者先前调用或注释来代替。`save_record()` 还核验拟进入阶段的实际磁盘条件；若为 rollback-ready 或 rolled-back，先完成上述全部部署父目录同步，再构造候选、验证 schema/连续编号/前条哈希/身份及收据前缀，最后匿名写入、fsync、排他发布并 fsync 目录。只有全部成功才更新内存记录。

| 写入阶段或动作 | 写入前核验及顺序 |
|---|---|
| 初始 preparing（sequence=-1） | 专用 `inspect_preparing(initial=True)`：可信事务目录必须为空；目录写入边界、独立旧 manifest 和完整旧树、ready、layout 验证、维护排他、六个原始目标身份、计划/state 摘要；此时不存在日志链，不能调用 load_record 或完整 inspect_transaction，也不能要求备份已经存在 |
| preparing 的备份收据或自转换 | 专用 `inspect_preparing()`：重读旧链；上述完整原部署检查；检查每个已存在的已知备份；允许尚未创建的备份缺失；不允许任何 artifact、具名临时文件或未知事务文件。备份匿名 inode 先 fsync，收据追加并持久化后才公开备份路径 |
| preparing → prepared | 专用部分备份预检 → `verified_backups()` 要求六个备份齐全、身份/属性/哈希及完整计划一致 → 再次专用预检，重新核验部署树和全部目标 → 追加 prepared |
| prepared → updating | 完整预检；prepared 必须为全部原始目标、无 artifact 和临时文件 → 核验 updating 的状态条件 → 先持久化 updating，才能发布 validating 或替换代码 |
| updating 自转换及 → commit-intent | 完整预检；混合部署必须为 validating；commit-intent 额外要求完整新树。正常调用路径先通过 installing layout 验证和维护检查，再由 save_record 重新核验磁盘后追加 |
| commit-intent 自转换及 → committed | 完整预检要求完整新树；committed 另要求 ready 且无临时文件；正常路径 ready 文件与父目录 fsync 后才能追加 |
| prepared/updating/commit-intent → rolling-back | 完整预检当前阶段，再验证回滚阶段条件；意图先持久化，之后才可清理已验证临时文件、发布 validating、恢复旧内容 |
| rolling-back 自转换及 → rollback-ready | 完整预检；rollback-ready 要求完整旧树、新增文件不存在、除 state 外旧属性已恢复。正常调用路径先完成旧树 installing layout 验证；发布 rollback-ready（含自转换）前重新核验并 fsync 全部目标父目录，覆盖本次跳过的 rename/unlink |
| rollback-ready 自转换及 → rolled-back | 完整预检和旧树/恢复属性核验；最终要求 ready、原始 state 的受支持属性恢复、无临时文件；发布 rollback-ready 或 rolled-back 前均 fsync 全部目标父目录，即使旧 state 已匹配也必须同步 |
| 任一 artifact 收据 | 先对**旧记录及旧收据对应的部署状态**完整预检，再要求只新增一个收据、其他字段及前缀不变，并核验计划、目标、用途和阶段。updating 允许 forward；commit-intent 仅允许 forward ready state；rolling-back 允许 rollback 或 forward validating state；rollback-ready 仅允许 rollback 原 state。收据持久化后 replace 才能公开仍打开的匿名 inode，随后原子替换并 fsync |
| preparing → aborted | 专用预检，不要求完整备份；将实际缺失备份文件名固化到 aborted_missing_backups，只追加事务记录，不写部署或清理任何备份 |
| 终态复核 | committed/rolled-back 完整预检后再核对终态树、ready、恢复属性、layout 和维护条件；aborted 每次专用预检原部署和所有已有备份，缺失集合必须与终态记录一致。三个终态均不追加或清理；显式 apply 恢复在完整验证后 fsync 事务目录才能确认持久化，只读恢复仅报告可见状态 |

`replace()` 在匿名暂存前完整预检；`save_artifact()` 在匿名文件创建后再检查旧记录，防止新收据反过来授权原本未知的目标或临时 inode。`rollback()`、`finish_rollback()` 和 `recover()` 保留各自的入口检查，记录写入入口的复核是额外保障。上述预检不能代替管理员的外部排他维护条件。

### aborted 与部分备份

`aborted` 只表示核验时原部署仍完整、保持全部原始目标身份且没有部署修改，不表示全部备份已经完成，更不表示部分备份是完整可恢复备份。恢复输出明确报告 `backup coverage partial` 和缺失文件名；只有六个备份都存在且验证通过才报告完整集合。

事务目录只允许已知日志文件名和六个已知备份名。每个已存在备份必须是 root:root、0400、普通文件、单链接，具有发布前登记的 device/inode、大小、mtime、xattrs 及正确内容 SHA256；atime 按已有文件归属策略视为观察值。未知名称、无收据文件、同内容但替换 inode、错误内容或属性都拒绝。允许 preparing 中断导致部分备份缺失，含收据已持久化但匿名 inode 尚未发布的情况；缺失集合写入 aborted 后，每次复核都必须一致，后来丢失备份也拒绝。缺少可证明归属的证据时保持 preparing，不猜测、不补登记。

所有部分备份、收据和日志保留，不自动删除、补齐或清理；拒绝场景也不触碰部署目标。需要后续升级时由管理员审查和归档证据，不能把 aborted 当作可随意删除事务目录的许可。

## 临时文件归属与持久性

使用 Linux `O_TMPFILE` 在目标目录所在文件系统创建匿名 inode。写入、设置属性、校验内容/owner/group/mode/SHA256 并 fsync 后，把 device、inode、size、类型、owner、group、mode、SHA256、atime/mtime、user xattrs、事务 UUID、目标路径、用途写入事务收据并 fsync。仅在收据持久化后，才用 `linkat` 将仍打开的匿名 inode 发布到固定临时路径，fsync 目录，然后同目录原子 rename 并再次 fsync。

匿名阶段中断由内核回收，无具名残片需要猜测。具名临时文件只在完整收据（包括 inode、内容、属性）匹配后清理，并在 unlink 前再检查。事务快照和备份也通过完整匿名文件排他发布；备份身份收据先于备份路径持久化，不存在被删除的 `.transaction.tmp`，不会覆盖已有备份或快照。文件系统不支持这些操作时失败；不回退到不安全的具名部分写入。

必须依赖本地文件系统遵守原子 rename/link、文件 fsync 和目录 fsync 的持久性契约。测试注入异常和中断，不能模拟控制器虚报持久化、存储介质损坏或断电后丢失已经确认持久的数据。恢复遇到此类异常产生的未知内容时拒绝写入。

## Metadata 的真实范围

| 属性 | 旧版保存 | v2 处理 |
|---|---|---|
| uid、gid、mode、文件类型 | manifest 中保存 | 原始记录和每个文件收据均保存；恢复前逐一精确验证，恢复后再验证 |
| SHA256、原始内容 | 保存 | 独立旧 hash、新 hash 和备份交叉校验；恢复原始字节 |
| device、inode、size | 普通目标未保存 | 保存并用于证明身份；原子替换产生的新 inode 必须登记；不承诺恢复原 inode |
| mtime（纳秒） | 未保存 | 保存、恢复并精确核验 |
| atime（纳秒） | 未保存 | 保存，恢复副本时设置；脚本自身读取使用 O_NOATIME。验证器及其他合法读取仍可推进 atime，因此不保证验证后值完全相同，也不以目标 atime 作为归属令牌。临时文件清理仍检查其完整登记值 |
| 普通文件 `user.*` 扩展属性 | 未保存 | 保存原始字节的 base64 编码，回滚设置并核验；新代码显式使用无 xattr 的计划属性，此逻辑不变 |
| POSIX ACL | 拒绝 | 仍在预检拒绝，不剥离、不忽略，也不声称恢复 |
| `security.*`、`trusted.*`、其他非 user xattr | 未保存 | 将被替换的原文件在创建事务前拒绝；新匿名文件出现这些属性也拒绝，不能静默丢失标签或能力 |
| 普通文件 inode flags | 未保存 | FS_IOC_GETFLAGS 只允许 extents 实现位（0x00080000）；其他 flags 或无法读取 flags 均拒绝，不静默忽略 |
| 目录的全部 xattr（含 user.*、ACL 和安全标签） | 未保存 | 通过逐级 O_NOFOLLOW、O_DIRECTORY 打开的目录 fd 查询全部属性；任何 xattr 都拒绝，查询失败或接口不支持也拒绝，不剥离、不恢复 |
| 目录 inode flags | 未保存 | 通过同一安全 fd 执行 FS_IOC_GETFLAGS，仅允许 extents（0x00080000）和目录 htree index（0x00001000）实现位；其他/未知位、读取失败或接口不支持一律拒绝，不尝试修改 flags |
| ctime、birth time、原 inode、稀疏布局、extent 布局 | 未保存 | 不保证恢复；属于替换 inode 的限制，不能声明完整 metadata 恢复 |
| 父目录时间戳 | 未保存 | rename/link/unlink 会改变，不保证恢复；原部署目录的 uid/gid/mode 仍严格检查 |

备份文件本身仍为管理员专用 0400。原文件的属性放在不可变事务记录中，回滚按记录重建，而不是把备份的 0400 或备份时间戳复制给代码文件。

普通文件使用 `file_image()` 的内容哈希、单链接约束和 user xattr 恢复模型；目录单独使用 `directory_fd()`，不套用文件哈希、单链接或文件恢复模型。目录 owner/group/mode 的原要求不变，不 chmod 绕过检查。`metadata()`、两个完整树快照、部署写入 guard、可信祖先、事务目录、父目录发布/同步和匿名暂存都会检查目录属性；目录枚举也使用固定的 no-follow fd，并核对命名路径的 inode，不能因路径替换而枚举符号链接目标。支持的两个目录实现位不作为待恢复 metadata 保存，其余位均不能接受。

## 必须由管理员落实的宿主机维护窗口

脚本不猜测 systemd unit 或其他服务管理方式，不执行停止、禁用或重启操作。必须先人工确认：

1. 所有 ATP 相关服务、调度器、自动重启和其他启动来源已经停止并被抑制；升级及恢复期间保持该排他条件。
2. 没有活跃 ATP 进程（包含相关身份、部署映射、FD/socket），数据库及 sidecar 无打开者或 mmap 使用者。
3. 管理员终端处在能观察目标宿主进程的初始 user namespace 和经独立确认的宿主 PID/mount namespace，非只共享部署挂载的容器或受限 `/proc` 视图。
4. 没有其他管理员、安装器、清理程序并发修改部署、事务目录、目标祖先目录、挂载或受保护数据。
5. 若失败或机器重启，先重新确认维护窗口；原维护记录的 boot_id 不能跨重启复用。

增加必填 `--maintenance-record PATH`，dry-run 和恢复也要求它。该 JSON 必须在可信目录内、root:root、0600；由已独立确认宿主环境的管理员提供，不能由脚本根据当前可见视图自动生成“证明”。固定 schema：

```json
{
  "version": "atp-maintenance-v1",
  "boot_id": "<目标宿主当前 boot_id>",
  "pid_namespace": [0, 0],
  "mount_namespace": [0, 0],
  "services_stopped": true,
  "restart_inhibited": true,
  "host_process_visibility_confirmed": true,
  "description": "<实际停止及抑制启动的方法，宿主环境独立核对依据>"
}
```

两个 namespace 数组必须填写经独立核对的宿主 namespace 的 `[st_dev, st_ino]`，示例零值无效。脚本对比当前 boot_id、PID/mount namespace、初始 uid/gid map，并反复扫描 `/proc`，不可见或有占用则拒绝。记录是明确的管理员前置证明，不能在技术上阻止特权服务管理器随后重启；`/opt` flock 也只约束遵守同一锁的升级工具。违反外部排他维护条件仍会产生 HIGH 并发风险，不能据本机扫描单独批准 apply。

## 验证边界

已有和新增测试的设计只调用临时 fixture 内的事务函数，不经过真实 CLI `--apply`。固定目录、所有者及可信目录边界改为 fixture；测试设计使用真实匿名文件、linkat、rename、unlink、文件/目录 fsync、内容摘要、inode 和 user xattrs 操作，目录 flags 的未知位/查询失败及属性查询失败通过注入覆盖。宿主扫描和 layout 子进程替换为独立 fixture 检查，禁止启动实际子进程。不创建或读取私有答案 fixture，不连接数据库、修改 Broker journal 或操作 cgroup。

R1 回归测试在 session unlink 或旧 state rename 已可见、父目录 fsync 尚未执行时注入失败，再重新加载日志恢复；检查跳过已恢复文件和已不存在 session 时，全部四个部署父目录仍在状态发布前完成真实 fsync。逐个目录注入同步前及同步后失败，要求无阶段追加且可以再次恢复。R2 回归测试覆盖 committed 发布后目录 fsync 失败，以及 committed、rolled-back、aborted 的完整验证后补充同步、同步失败、只读措辞和未知内容先拒绝。补充同步不改变文件身份、内容或日志记录集合。

本轮实际执行 `python3 -I -B tests/isolation/test_upgrade_phase612.py -v`，48/48 个测试方法通过，包含逐个 fsync 故障的 subTest；此前单独执行的 7 个定向测试也通过。未执行完整 `tests/isolation` 套件。

测试验证调用顺序、失败阻断和恢复重入，不等于模拟掉电后丢弃未同步目录项。仍需人工审查本轮源码和测试；没有执行真实断电/重启测试，也没有验证目标宿主的文件系统及维护条件，不能据此声明真实部署安全已得到证明。
