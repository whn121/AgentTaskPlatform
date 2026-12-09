# 本轮 AgentTaskPlatform 1.0 最终验收与 UI 交付

- 修复 diagnostics/report.py：逐条校验 counter_refs 已取得性、项目/snapshot、实际来源/身份/时间/适用范围，以及同根因负向 paired replay 内容；普通 metric/log、伪角色、错误根因、无效实验不再充当反证。保留遗漏、冲突、支持/验证、UNKNOWN 和预算门禁。
- 新增反证回归；有效负向反证通过反证内容检查后仍以冲突阻止确定根因。
- 新增真实 Provider 留出运行入口 evaluation/heldout.py：八类场景、调试/留出 ID 与私有 manifest 路径检查、原始 view 保存、独立 judge 和指标汇总。真实模型与留出数据缺失，未生成真实成绩。
- 新增轻量 UI 八个业务页面，调用现有事件/任务/证据/报告/历史/取消 API；新增认证的 /system 安全只读投影。公开 UI 外壳使用 CSP，不持久保存 token，不渲染来源 HTML，不展示伪造进度或外部状态。
- 新增 UI API 回归、留出框架回归和可选真实浏览器联调入口 scripts/ui_acceptance.py；浏览器验证使用明确标注的合成模型/数据及模拟工具进程边界。
- 更新交付指南、外部阻断条件、质量与结构化记录、包资源清单；交付当前源码及 wheel 的大小和 SHA256。
- 保留工作区既有修改；未提交或推送 Git；未访问生产系统、执行管理员安装器或更改 AgentRuntime。
