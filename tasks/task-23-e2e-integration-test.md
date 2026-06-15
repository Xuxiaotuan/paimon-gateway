# Task 23：端到端集成测试与 MVP 验收

## 元信息

| 字段 | 值 |
|---|---|
| ID | 23 |
| 阶段 | 验收（第 5 层，最终任务） |
| 依赖 | Task 15-22 全部完成 |
| 对应设计章节 | 第 26 节（MVP 验收标准）、第 20 节（交互流程） |
| 预估耗时 | 8-12 小时 |

## 目标

执行完整的端到端集成测试，验证 MVP 核心闭环，确保所有验收标准通过。

## 核心闭环验证

```
Gravitino 查到表
    ↓
前端选表写 SQL
    ↓
Gateway SQL 风控（自动补 LIMIT、拒绝危险 SQL）
    ↓
创建 FlinkSessionJob / FlinkDeployment
    ↓
QueryRunner 查 Paimon
    ↓
结果写 MinIO
    ↓
前端展示结果 / 下载
```

## 测试用例清单

### TC-01：元数据浏览

| 步骤 | 操作 | 期望结果 |
|---|---|---|
| 1 | 浏览器访问 `/login` | 显示登录页 |
| 2 | 输入 admin/admin123 登录 | 成功，跳转 `/dashboard` |
| 3 | 点击左侧菜单「元数据浏览」 | 显示元数据页面 |
| 4 | 左侧树展开 Metalake | 显示 Catalog 列表 |
| 5 | 展开 Catalog → Schema → Table | 正确显示所有表 |
| 6 | 点击一张表 | 右侧显示详情 Tabs |
| 7 | 切换到 Columns Tab | 显示列名、类型、注释 |
| 8 | 切换到 Properties Tab | 显示表属性 |
| 9 | 切换到 Snapshots Tab | 显示 Paimon 快照列表 |
| 10 | 切换到 Options Tab | 显示表配置选项 |

### TC-02：Preview 查询（成功路径）

| 步骤 | 操作 | 期望结果 |
|---|---|---|
| 1 | 点击「SQL 工作台」 | 显示 SQL 编辑器 |
| 2 | 选择 Catalog 和 Schema | 下拉框正确加载 |
| 3 | 输入 `SELECT * FROM table_name` | SQL 编辑器语法高亮 |
| 4 | 点击「Explain」 | 显示路由类型=SESSION_JOB，风险等级=LOW |
| 5 | 注意 Explain 结果中 SQL 被补了 LIMIT | 改写后 SQL 含 LIMIT 100 |
| 6 | 点击「Preview」 | 按钮显示 loading |
| 7 | 等待查询完成 | 结果表格显示数据 |
| 8 | 检查结果行数 ≤ 100 | LIMIT 生效 |
| 9 | 检查查询历史 | 新记录出现 |

### TC-03：Preview 查询（风控拒绝）

| 步骤 | 操作 | 期望结果 |
|---|---|---|
| 1 | 输入 `INSERT INTO table VALUES (1)` | |
| 2 | 点击「Preview」 | 返回错误：只允许 SELECT |
| 3 | 输入 `SELECT * FROM table; DROP TABLE t2;` | |
| 4 | 点击「Preview」 | 返回错误：禁止多语句 |
| 5 | 输入 `DELETE FROM table WHERE id=1` | |
| 6 | 点击「Preview」 | 返回错误：禁止 DML |

### TC-04：Export 查询

| 步骤 | 操作 | 期望结果 |
|---|---|---|
| 1 | 输入带 WHERE 的大范围查询 | |
| 2 | 点击「Export」 | 显示成功提示，任务已提交 |
| 3 | 跳转「查询任务」页面 | 新任务显示 SUBMITTED 状态 |
| 4 | 等待任务完成 | 状态变为 FINISHED |
| 5 | 点击「下载」 | 打开 MinIO presigned URL 下载文件 |
| 6 | 点击「结果」 | 显示结果文件信息 |

### TC-05：任务管理

| 步骤 | 操作 | 期望结果 |
|---|---|---|
| 1 | 查看任务列表 | 显示所有任务，支持筛选 |
| 2 | 按状态筛选 RUNNING | 只显示运行中任务 |
| 3 | 点击任务详情 | 显示完整信息（SQL、K8s、结果） |
| 4 | 提交一个查询后点击「取消」 | 确认弹窗 → 任务取消 |
| 5 | 查看详情中错误信息 | FAILED 任务显示错误原因 |

### TC-06：表策略

| 步骤 | 操作 | 期望结果 |
|---|---|---|
| 1 | 进入「表策略配置」 | 显示策略列表 |
| 2 | 点击「新建策略」 | Drawer 表单弹出 |
| 3 | 填写表信息，设置分区过滤=强制 | 保存成功 |
| 4 | 在 SQL 工作台查询该表（无分区条件） | 被拒绝：必须带分区过滤 |
| 5 | 添加分区条件后重试 | 查询成功 |
| 6 | 编辑策略，关闭 Preview 开关 | 保存成功 |
| 7 | 尝试 Preview 查询该表 | 被拒绝：Preview 已禁用 |

### TC-07：审计日志

| 步骤 | 操作 | 期望结果 |
|---|---|---|
| 1 | 进入「审计日志」 | 显示审计记录列表 |
| 2 | 前面执行的所有操作都有审计记录 | 记录完整 |
| 3 | 按用户筛选 | 正确过滤 |
| 4 | 按时间范围筛选 | 正确过滤 |
| 5 | 查看记录详情 | 显示用户、SQL摘要、IP、状态 |

### TC-08：Dashboard

| 步骤 | 操作 | 期望结果 |
|---|---|---|
| 1 | 进入工作台 | 统计卡片显示正确数据 |
| 2 | 查看最近查询记录 | 包含刚才的测试记录 |
| 3 | 查看趋势图表 | 7天折线图正确渲染 |

### TC-09：认证与安全

| 步骤 | 操作 | 期望结果 |
|---|---|---|
| 1 | 未登录访问 `/metadata` | 重定向到 `/login` |
| 2 | 登录后 Token 存储在 localStorage | 检查浏览器 |
| 3 | 手动删除 Token 后刷新页面 | 重定向到登录页 |
| 4 | 使用过期 Token 访问 API | 返回 401 |

### TC-10：Paimon 系统表查询

| 步骤 | 操作 | 期望结果 |
|---|---|---|
| 1 | 元数据页选择一张表，切换到 Snapshots | 显示快照列表 |
| 2 | 切换到 Schemas | 显示 schema 历史 |
| 3 | 切换到 Files | 显示文件列表（分页） |
| 4 | 重复切换（缓存测试） | 第二次明显更快 |

## 验收标准汇总

按照设计文档第 26 节 MVP 验收标准：

| 模块 | 验收标准 | 测试用例 | 状态 |
|---|---|---|---|
| Gravitino | 能创建并查询 Catalog/Schema/Table | TC-01 | ⬜ |
| Metadata | 前端能浏览 Catalog、库、表、字段 | TC-01 | ⬜ |
| System Tables | 能查询 snapshots/options/partitions/files | TC-10 | ⬜ |
| Preview | 小查询通过 FlinkSessionJob 返回结果 | TC-02 | ⬜ |
| Export | 大查询通过 FlinkDeployment 导出文件 | TC-04 | ⬜ |
| SQL Explain | 能判断 Preview/Export/Reject | TC-02/03 | ⬜ |
| SQL 风控 | 无 LIMIT 自动补，危险 SQL 拒绝 | TC-02/03/06 | ⬜ |
| Job 管理 | 能查看状态、取消任务 | TC-05 | ⬜ |
| Result | 能预览 JSON 结果，下载导出文件 | TC-02/04 | ⬜ |
| Policy | 能配置表级策略 | TC-06 | ⬜ |
| Audit | 能记录用户、SQL、状态、结果路径 | TC-07 | ⬜ |
| Cleanup | 任务结束后能清理 CR 和过期文件 | 手动验证 | ⬜ |

## 测试执行检查单

```markdown
## 测试环境确认
- [ ] 所有 Pod 运行正常
- [ ] Gravitino 已注册 Paimon Catalog
- [ ] Session Cluster 状态 Running
- [ ] MinIO bucket 存在
- [ ] 数据库表已创建
- [ ] 测试数据已导入 Paimon

## TC-01 元数据浏览
- [ ] 登录成功
- [ ] 树结构正确
- [ ] 表详情 Tabs 正常

## TC-02 Preview 成功
- [ ] Explain 结果正确
- [ ] LIMIT 自动补全
- [ ] Preview 返回结果
- [ ] 结果表格展示正确

## TC-03 Preview 拒绝
- [ ] INSERT 被拒绝
- [ ] 多语句被拒绝
- [ ] DELETE 被拒绝

## TC-04 Export
- [ ] 任务提交成功
- [ ] FlinkDeployment 创建
- [ ] 结果文件生成
- [ ] 下载链接有效

## TC-05 任务管理
- [ ] 列表筛选正常
- [ ] 详情页完整
- [ ] 取消任务成功

## TC-06 表策略
- [ ] CRUD 正常
- [ ] 策略生效（分区过滤）
- [ ] 策略生效（Preview 开关）

## TC-07 审计日志
- [ ] 记录完整
- [ ] 筛选正常

## TC-08 Dashboard
- [ ] 统计卡片正确
- [ ] 趋势图正确

## TC-09 认证安全
- [ ] 未登录重定向
- [ ] Token 过期处理

## TC-10 系统表
- [ ] Snapshots 查询
- [ ] 缓存生效
```

## 测试完成后

1. 汇总测试结果，记录发现的问题
2. 按优先级排列 Bug 清单
3. 修复关键 Bug
4. 重新执行失败的测试用例
5. 输出 MVP 验收报告
