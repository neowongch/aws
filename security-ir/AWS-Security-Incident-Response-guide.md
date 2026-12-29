# AWS Security Incident Response (SIR) 开通指南

适用对象：AWS Enterprise Support 客户
参考文档：[AWS Security Incident Response Onboarding Guide](https://docs.aws.amazon.com/security-ir/latest/userguide/onboarding-guide.html)

---

## 一、服务简介

AWS Security Incident Response（以下简称 SIR）自动接收并分诊 Amazon GuardDuty 和 AWS Security Hub CSPM 的威胁检测告警，过滤误报，只把需要关注的事件升级为 Case。同时提供 7x24 的 AWS 安全响应工程师团队，协助调查、遏制和恢复。

**费用：** 对 Enterprise Support 和 Unified Operations 客户，SIR 服务本身免费。GuardDuty、CloudTrail 等检测和日志服务仍按各自价格计费。

---

## 二、开通前准备

| # | 项目 | 说明 |
|---|------|------|
| 1 | 启用 AWS Organizations（All Features） | 唯一的硬性前提。仅开启 Consolidated Billing 不够。 |
| 2 | 检查 SCP | SCP 必须允许 `security-ir:*`，以及允许 SIR 服务主体执行 `iam:CreateServiceLinkedRole`。 |
| 3 | 选定 Membership 账号 | 建议使用委派管理员账号（Delegated Administrator），最好与 GuardDuty / Security Hub 使用同一个安全账号。Case 和响应团队都在此账号中管理。 |
| 4 | 确定覆盖范围 | 整个 Organization，或指定的 OU（包含子 OU）。不能按单个账号选择。 |
| 5 | 确定主 Region | Membership 和 Case 数据存储在该 Region，**注册后不能修改**。SIR 仍会监控所有商业 Region 的告警。 |
| 6 | 准备 2 位事件响应联系人 | 主联系人和备用联系人，需提供姓名、职位、邮箱。 |
| 7 | 管理员权限 | 执行开通操作的 IAM 身份需要 `AdministratorAccess`，否则开通会失败。 |

---

## 三、开通步骤（每个 Organization 约 10 到 15 分钟）

1. 使用 **Organizations 管理账号（Management Account）** 登录 AWS 控制台，打开 Security Incident Response 控制台，点击 **Sign up**。
2. 选择 **Use a delegated administrator account**，输入委派管理员账号的 12 位账号 ID，然后登录该账号继续。
3. 在委派管理员账号中完成配置：
   - 选择 Region（不可更改）
   - 选择覆盖范围：整个 Organization 或指定 OU
   - 填写主联系人和备用联系人
   - 可选：Membership 名称和标签
4. 确认服务权限说明并勾选确认框，点击 **Sign up**。此操作会：
   - 创建 Service-Linked Role，用于访问 Organization 中的 OU 和账号
   - 允许 SIR 查看 VPC Flow Logs、CloudTrail 等日志以加快调查
   - 开启 Proactive Response，自动接收并分诊 GuardDuty 和 Security Hub 告警
5. 可选：在左侧导航栏 **Incident Response Team** 中添加最多 10 位成员，例如管理层、法务、MDR 合作伙伴、云运维工程师等。

> 也可以通过 API / CLI 完成上述步骤，参见用户指南 "Enable Security Incident Response using the API/CLI" 章节。

---

## 四、强烈建议完成的配置（不影响开通，但影响效果）

### 1. 在所有账号、所有 Region 启用 GuardDuty
- 没有 GuardDuty，SIR 就没有告警可以分诊，只能处理客户主动提交的 Case。
- 未使用的 Region 也要开启。攻击者常利用闲置 Region 和账号创建资源。无活动的 Region 不产生 GuardDuty 费用。

### 2. 在所有账号启用 CloudTrail 管理事件 Trail
调查时 AWS 响应工程师主要依赖 CloudTrail。以下日志也建议开启：
- Amazon VPC Flow Logs
- 敏感 S3 存储桶的 Server Access Logging
- Route 53 Resolver DNS 查询日志

### 3. Security Hub CSPM（仅在使用第三方 EDR 时需要）
- Security Hub 只作为第三方 EDR（如 CrowdStrike）告警的接入通道。
- SIR 不需要开启 Security Hub 的 Standards 和 Controls。如合规需要可以继续保留。

---

## 五、开通后的可选配置

### 1. 部署遏制（Containment）角色
SIR 默认不开启遏制能力。如果希望 AWS 在事件中代为执行遏制操作，需要部署 IAM 角色：
1. 确认已启用 CloudFormation StackSets 与 Organizations 的 Trusted Access。
2. 在 CloudFormation 控制台创建 StackSet，选择 **Service-managed permissions**。
3. 上传模板：**Containment only** 或 **Containment with EC2 Triage**（模板见用户指南）。
4. 部署目标选择 **Deploy to organization**，Region 只选一个（IAM 是全局资源）。
5. 勾选 IAM 资源确认框并提交。

### 2. 提交已知正常活动（Known-good Activity）
减少误报通知。在 Support Center 开 Technical Case：
- Service：**Security Incident Response Service**
- Category：**Other**
- 内容包括：账号 ID、Region、可信 IP / CIDR、工具或供应商名称、活动类型（如端口扫描、渗透测试）、涉及资源、时间窗口，以及该活动已获授权的确认。

### 3. 对接通知和工单系统
通过 Amazon EventBridge 将 Case 事件推送到 SNS、Lambda、Jira、ServiceNow、Slack、PagerDuty 等。AWS 提供 Jira、ServiceNow、Slack 的双向同步示例方案。

---

## 六、开通后验证

在委派管理员账号中执行：

```bash
# 确认 Membership 状态为 Active
aws security-ir list-memberships

# 查看详情，确认至少 2 位响应团队成员
aws security-ir get-membership --membership-id <membership-id>

# 确认委派管理员账号正确
aws organizations list-delegated-administrators \
  --service-principal security-ir.amazonaws.com

# 确认 Service-Linked Role 已创建
aws iam get-role --role-name AWSServiceRoleForSecurityIncidentResponse

# 在每个 Region 确认 GuardDuty 已启用（返回非空即可）
aws guardduty list-detectors
```

控制台中确认：Membership 状态为 **Active**，Proactive Response 为 **Enabled**，覆盖的 OU 和 Region 符合预期。

---

## 七、注意事项

- **只处理开通之后产生的告警。** 开通前已有的告警不会被回溯分诊，如需调查请开 Case。
- **SIR 不会替客户开启任何日志。** 事件发生时没有开启的日志就无法用于调查。
- **Region 一旦选定不能修改**，开通前请与客户确认。
- SIR 只分诊威胁检测类告警，不处理配置合规类告警（如基线不合规）。

---

## 八、开通检查清单

- [ ] Organizations 已启用 All Features
- [ ] SCP 未阻止 `security-ir:*` 和 `iam:CreateServiceLinkedRole`
- [ ] 已确定委派管理员账号
- [ ] 已确定覆盖范围（Organization / OU）
- [ ] 已确定主 Region
- [ ] 已准备 2 位响应联系人
- [ ] 已完成 Sign up，Membership 状态为 Active
- [ ] 所有账号、所有 Region 已启用 GuardDuty
- [ ] 所有账号已启用 CloudTrail 管理事件
- [ ] （可选）已部署遏制角色 StackSet
- [ ] （可选）已提交已知正常活动
- [ ] （可选）已配置 EventBridge 通知
