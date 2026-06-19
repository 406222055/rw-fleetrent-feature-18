# rw-fleetrent 租赁车辆调度审批平台

这是一个最小闭环全栈 Web 示例，用于处理租赁用车申请、审批、驳回、派车、归还、车辆状态释放和审核记录查看。

## 目录结构

- `frontend/`：原生 HTML、CSS、JavaScript 前端工作台。
- `backend/`：Go 标准库后端接口、JSON 数据持久化和 SQL 建表脚本。
- `backend/schema.sql`：关系型数据库建表、索引和车辆初始化数据参考。
- `backend/data/store.json`：服务首次启动后生成的本地演示数据文件。

## 启动方式

```powershell
cd D:\project\rw-fleetrent\backend
go run .
```

启动后访问：

```text
http://127.0.0.1:8096
```

如需调整端口：

```powershell
$env:FLEETRENT_PORT = "8097"
go run .
```

## 主要功能

- 提交租赁车辆申请，包含申请人、部门、目的地、车型和用车时间。
- 车队主管审批通过或填写原因驳回。
- 调度员只能为已审批申请分配同车型且可用的车辆。
- 已派车申请可归还，归还后车辆重新变为可用。
- 申请列表、车辆池、统计卡片和审核记录会在操作后刷新。
- 后端会校验必填项、时间顺序、状态流转、车辆可用状态和派车时间冲突。

## 注意事项

- 当前项目不依赖外部数据库，数据写入 `backend/data/store.json`。
- 如果要接入真实数据库，可按 `backend/schema.sql` 建表并替换 JSON 存储层。
- 默认端口为 `8096`，如端口被占用，可在 `backend/main.go` 中调整。
