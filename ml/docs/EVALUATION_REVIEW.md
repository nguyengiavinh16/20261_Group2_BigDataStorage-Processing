# Nhắn R3, R4: protocol đánh giá và danh sách vụ pump (MLS-01, team/05 §11)

Gửi: R3 (detector, DET-01), R4 (BAT-01, BAT-06). Cần duyệt trước khi chạy O6.

**Cần R3 và R4 quyết định:**

1. **Quote của vụ pump.** Mô tả dataset (Papers With Code) ghi các vụ giao dịch cặp SYM/BTC. Code chỉ tính `volume_usd` khi quote là USD stablecoin, nên vụ quote BTC không thể phát hiện. Đề xuất mặc định: chỉ dùng vụ USDT (không đổi contract). Phương án khác (R2/R3 quy đổi BTC→USD) cần ADR. Chọn phương án nào?
2. **Tiêu chí chọn vụ** (`ml/docs/EVALUATION_PROTOCOL.md` §1.1): có dữ liệu Binance trên binance.vision, quote USD, nằm trong `data_budget`, không chồng lấn trong 60 phút cùng symbol. Đồng ý không?
3. **Ngày đối chứng:** 1 ngày bình thường cho mỗi vụ, cách ≥ 2 ngày so với các vụ cùng symbol. Đồng ý không?
4. **Cửa sổ match:** −10 phút đến +30 phút quanh thời điểm thông báo. Đồng ý không?
5. **BAT-01 (R4, R3):** điền `ml/evaluation/pump_events_candidates.csv` (hiện chỉ có header), báo số vụ dùng được và số vụ bị loại theo lý do. Mục tiêu ≥ 5 vụ.

Khi đồng ý, ghi vào `ml/docs/EVALUATION_PROTOCOL.md` §7 hoặc comment trong PR MLS-01.
