# Dashboard (MLS-05, O1 · O2 · O3)

Trang tĩnh viết bằng HTML, CSS và JavaScript thuần (ES modules). Không có bước build, không cần npm. Không tải thư viện chart nào: biểu đồ là SVG tự vẽ.

## Chạy

```bash
make up && make up-serving
PYTHONPATH=serving/src python -m cg_serving.mongo_schema          # index, một lần
PYTHONPATH=serving/src uvicorn cg_serving.api:app --reload --port 8000
# mở http://localhost:8000/ui/
```

Thêm `?demo=1` vào địa chỉ để xem dữ liệu mẫu sinh ngẫu nhiên, khi chưa có sink (MLS-04) hay detector. Chế độ này hiện băng "Dữ liệu mẫu" để không nhầm với dữ liệu thật.

## Trang

| Route | Màn hình | Nguồn dữ liệu |
|---|---|---|
| `#/feed` | Luồng cảnh báo: KPI, biểu đồ 60 phút, bộ lọc (mức tối thiểu, loại, cặp), cảnh báo mới trượt vào và có toast khi nghiêm trọng | `GET /alerts` + `WS /ws/alerts` |
| `#/cases` | Danh sách hồ sơ, lọc theo trạng thái | `GET /cases` |
| `#/cases/<case_id>` | Hồ sơ: điểm rủi ro, biểu đồ giá và khối lượng ±30 phút, lý do đã gộp, cảnh báo liên quan | `GET /cases/{id}` |
| `#/wallets/<address>` | Điểm rủi ro ví, taint, đường tới ví bẩn gần nhất, nguồn nhãn, dòng tiền | `GET /wallets/{addr}/risk` |

Thanh trên có ô tra ví và trạng thái kết nối (Trực tiếp, Kết nối lại, Dữ liệu mẫu).

## Cách làm cho sinh động (và vì sao)

- **Dải thời gian 60 phút** ở đầu luồng: mỗi cảnh báo là một vạch, cao theo mức rủi ro, đổ xuống khi xuất hiện. Đây là phần để người xem nhớ trang.
- **Cảnh báo mới** trượt vào đầu danh sách, nền sáng theo màu mức nghiêm trọng rồi tắt dần. Cảnh báo nghiêm trọng hiện toast và bấm vào được để mở hồ sơ.
- **Số KPI** chạy từ giá trị cũ sang mới, không nhảy cóc.
- **Vòng điểm rủi ro** vẽ dần từ 0 tới điểm. Biểu đồ giá vẽ đường, sau đó mới hiện vùng tô và khối lượng.
- **Đỉnh rủi ro** trên biểu đồ có chấm nhấp nháy, cho thấy cảnh báo mạnh nhất nằm ở đâu.
- **Hover** trên biểu đồ hiện giá, khối lượng và thay đổi của phút đó.
- Mọi chuyển động đều tắt khi hệ thống bật `prefers-reduced-motion`. Thông tin vẫn đầy đủ.

Chuyển động có chủ đích: một lần vào trang, cảnh báo mới, số đo thay đổi. Không có hiệu ứng nền lặp vô hạn.

## Quy ước

- Mọi chuỗi từ dữ liệu đều đi qua `esc()` trước khi vào `innerHTML`. Dữ liệu cảnh báo đến từ hệ thống khác, không tin cậy.
- Thời gian là `*_ts_us`. UI đổi sang giờ địa phương khi hiển thị (`lib.js`).
- Ngưỡng mức nghiêm trọng khớp `alert.v1`: thấp <0.5, trung bình <0.7, cao <0.9, nghiêm trọng ≥0.9.
- Ví không có trong dữ liệu (404) hiển thị là "chưa có dữ liệu", không phải "ví sạch".
- Mã lý do được đổi sang tiếng Việt trong `lib.js` (`REASON_LABEL`). Mã lạ hiển thị dạng chữ thường để không bị ẩn.

## Cấu trúc

```
dashboard/
├── index.html      khung trang, thanh trên, toast
├── styles.css      token màu, chuyển động, responsive
├── app.js          router, luồng cảnh báo, hồ sơ, ví, danh sách hồ sơ
├── api.js          REST + WebSocket có kết nối lại, chế độ demo
├── lib.js          hàm thuần: format, lọc, gộp, hình học biểu đồ (có test)
├── demo.js         dữ liệu mẫu đúng shape contract (có test)
└── test/lib.test.mjs
```

## Kiểm thử

```bash
node --test serving/dashboard/test/lib.test.mjs     # 20 test: logic, format, demo đúng contract
pytest serving/tests/test_dashboard_js.py           # gọi lại bộ node ở trên, bỏ qua nếu không có node
```

Chưa có kiểm thử giao diện tự động (trình duyệt). Kiểm tra bằng mắt: mở `?demo=1`, đổi bộ lọc, mở hồ sơ, rê chuột lên biểu đồ, bật reduce motion trong hệ điều hành.

## Còn lại

- Chưa có test end-to-end với dữ liệu thật. Cần MLS-04 (sink) để Mongo có `cases` và `symbol_features_recent`.
- Đường đi đầy đủ tới ví bẩn (O3, "đường tới ví") cần endpoint `/wallets/{addr}/graph` (MLS-07 tùy chọn). Hiện chỉ có số bước và ví gần nhất từ `wallet_risk.v1`.
- Liên kết Grafana/Superset (O7, O8) chưa có trong thanh trên.
