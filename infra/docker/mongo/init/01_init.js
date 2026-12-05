// =============================================================================
// FILE: infra/docker/mongo/init/01_init.js
// THUỘC PHẦN: Người 1 – Hạ tầng (phục vụ Người 5)
//
// NÓ LÀM GÌ:
//   Tạo sẵn các "ngăn tủ" (collection) trong MongoDB và các "mục lục" (index)
//   cho chúng. Index giống mục lục cuối sách: muốn tìm alert của PEPE-USDT
//   trong 1 triệu alert, MongoDB tra mục lục thay vì lật từng trang.
//
//   Các collection và index lấy từ docs/data_contracts.md mục 9.
//
// AI GỌI FILE NÀY:
//   Image mongo tự chạy file .js trong /docker-entrypoint-initdb.d ở lần khởi
//   động đầu tiên. Trên K8s, chạy bằng: mongosh <uri> infra/docker/mongo/init/01_init.js
// =============================================================================
const dbName = "cryptoguard";
const cg = db.getSiblingDB(dbName);

cg.createCollection("alerts");
cg.alerts.createIndex({ alert_id: 1 }, { unique: true });
cg.alerts.createIndex({ detected_at: -1 });
cg.alerts.createIndex({ symbol: 1, detected_at: -1 });
cg.alerts.createIndex({ case_id: 1 });
cg.alerts.createIndex({ alert_type: 1, detected_at: -1 });

cg.createCollection("cases");
cg.cases.createIndex({ case_id: 1 }, { unique: true });
cg.cases.createIndex({ last_alert_at: -1 });

cg.createCollection("dq_reports");
cg.dq_reports.createIndex({ source: 1, date: -1 });

print("MongoDB init OK cho database " + dbName);
