# 汇能智能采集网关

**© 2026 SAKUSKY · 非商业许可**　[许可范围](LICENSE) · [非商业条款](LICENSES/HSL-NC-1.0.md) · [商业条款](LICENSES/HSL-Commercial-1.0.md)

自有代码及资料按 HSL-NC 1.0 授权个人学习、非商业研究和本地修改。商业使用、对外分发及生产部署须另行取得授权。第三方内容适用原许可。

> HSL 1.1 预备修订：[新版非商业条款](LICENSES/HSL-NC-1.1.md) · [新版商业条款](LICENSES/HSL-Commercial-1.1.md) · [发布切换说明](LICENSES/HSL-1.1-ADOPTION.md) · [贡献指南](CONTRIBUTING.md)。尚未正式生效，当前授权不变。商业许可请通过项目官方联系渠道申请，也可在 Issues 发起不含敏感材料的联系请求。

`gateway/` 包含测点模型、仿真采样、本机数据接入、签名上报、断线队列与补传逻辑，以及现场状态页。项目端负责接收和入库，接收代码 `gateway_receiver.py` 及配对脚本由 `huineng-platform` 管理。

## 还原开发目录

本仓库依赖平台根目录的 `service_health.py` 等模块。请按同一版本的 `huineng-platform` 组装说明在新目录还原。手动组装时，将本仓库的 `gateway/` 和 `huineng-ops` 的 `provider/`、`control/`、`supervision/` 按原名放在 `汇能智能/` 下，与 `server.py` 同级。保留平台的 `scripts/`、`tests/`、`projects/` 和前端源码。各仓库的 Git 元数据和根目录说明留在各自仓库。

## 用模拟仪表做本机联调

以下命令在组装后的 `汇能智能/` 下运行，使用 Python 3.12、Node.js 和 npm。首次运行先安装前端依赖并构建综合站。已构建时可直接执行最后一行。

```powershell
npm.cmd ci
npm.cmd run build:enterprise
python -B -X utf8 scripts/field_pair.py --local --simulate-meter
```

在 [现场端](http://127.0.0.1:18885/) 查看上报与队列状态，在 [联调站](http://127.0.0.1:18881/#/points) 核对测点。Windows 交互终端按 `0` 退出。联调使用测试数据，配对凭证、队列与数据库写入 `deploy/.runtime/field-lab/`。

正式现场配置和测试凭证均须留在仓库外。请勿提交 `field.local.json`、`receiver.local.json`、证书私钥、现场测点记录或队列文件。


[六仓还原步骤与脚本](https://github.com/SAKUSKYS/huineng-platform/tree/dev-20261226.4/workspace) · 许可快照 `dev-20261226.4`
