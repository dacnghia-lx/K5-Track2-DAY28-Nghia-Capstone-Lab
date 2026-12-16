# Trợ lý dữ liệu nội bộ · Capstone Day 28

**Nguyễn Đắc Tuấn Nghĩa · 2A202603442** là [thành viên duy nhất](TEAM.md), phụ trách toàn bộ hệ thống. Xem [báo cáo](submission/REPORT.md), [bằng chứng](evidence/) và [hợp đồng API](docs/API-SPEC.md).

Trợ lý trả lời bằng tiếng Việt về khách hàng, đơn hàng, doanh thu và chính sách. Mọi yêu cầu tín dụng phải qua bước xác nhận riêng. Ghi thành công chỉ tạo hồ sơ `submitted` trong ERP, chưa thay đổi hạn mức CRM.

![Kiến trúc nền tảng](assets/diagrams/overview.png)

## Chạy từ máy mới

Dùng Docker Compose v2 trở lên ở chế độ Linux, Python 3.11+ (lệnh `python`), GNU Make, Git và curl. Nên cấp Docker ít nhất 12 GiB RAM, 6 CPU và 40 GiB trống **trên ổ lưu đĩa Docker**. Cần Internet để tải image, thư viện và mô hình lần đầu. Chạy từ thư mục gốc.

```sh
git clone https://github.com/dacnghia-lx/K5-Track2-DAY28-Nghia-Capstone-Lab.git
cd K5-Track2-DAY28-Nghia-Capstone-Lab
make init-env
make up
make status
make verify
make test
```

- Mặc định chạy Qwen2.5-1.5B-Instruct Q4 trên CPU bằng profile `local`, không cần tài khoản trả phí. Khi dùng nhà cung cấp bên ngoài, trước `make up` thay hai dòng trong `.llm.env` bằng `LLM_MODEL=openai/gpt-4o-mini` (hoặc tên model LiteLLM tương ứng) và `LLM_API_KEY` của người chạy. Không đưa tệp này lên Git. Nếu đã có `.llm.env`, khởi tạo sẽ giữ lại. Khi đổi nhà cung cấp, chạy `make stop` trước.
- `make models` tải trước các trọng số vào `models/`. `make up` tự gọi bước này, tạo dữ liệu, dựng image, chờ dịch vụ, cấp virtual key, nạp Gold và chỉ mục tài liệu. `register-cdc` chạy một lần rồi thoát. Dùng `make stop` để dừng và giữ volume. Không xóa `.env` khi vẫn dùng lại volume cũ.
- `make verify` dùng dữ liệu giả trong lab, tạo rồi xóa một khách thử nghiệm, tạo một đề nghị ERP và tạm dừng pipeline để thử cảnh báo. `make demo` chạy kịch bản đổi CRM qua lịch Airflow, kiểm tra chặn công bố, hỏi agent và duyệt đề nghị. Mỗi `make test` tạo một yêu cầu mới, khởi động lại agent và ghi kết quả có giờ UTC. Tránh chạy cùng lúc các lệnh kiểm tra.
- `SEED` mặc định 28. Đặt biến trước khi khởi tạo dự án mới. `python seed.py 29` sinh lại CSV/JSON, Postgres chỉ nạp CSV khi tạo volume lần đầu. Có thể sửa tài liệu ở `.work/seed/documents.json` để thử lần đồng bộ kế tiếp.
- Trên Linux, nếu Python chỉ có tên `python3`, thêm `PYTHON=python3` khi gọi Make. Khi dùng Windows, chạy PowerShell với `$env:PYTHONUTF8="1"`. Không cần cài thư viện Python ngoài cho bộ test chính.

## Dịch vụ và tài khoản

Chỉ mở cổng trên `127.0.0.1`. Mật khẩu ngẫu nhiên ở `.env` và token đăng nhập chỉ dùng cục bộ.

| Cổng | Dịch vụ | Truy cập |
|---|---|---|
| 28101 | [Agent API](http://127.0.0.1:28101/docs) | POST /auth/login bằng analyst hoặc viewer với ANALYST_PASSWORD hoặc VIEWER_PASSWORD |
| 28102 | [Airflow](http://127.0.0.1:28102) | admin / AIR_PASS |
| 28103, 28104 | MinIO S3 và [console](http://127.0.0.1:28104) | day28 / MINIO_ROOT_PASSWORD |
| 28105 | [Grafana](http://127.0.0.1:28105/d/day28) | admin / GF_PASS |
| 28106 | [Prometheus](http://127.0.0.1:28106/targets) | 10 target, rules trong config/slo.yaml |
| 28107 | Qdrant | header api-key với QDRANT_API_KEY |
| 28108 | LiteLLM | virtual key theo dịch vụ |
| 28109 | [Langfuse](http://localhost:28109) | admin@day28.local / LF_PASS |
| 28111 | research-agent | /.well-known/agent-card.json công khai, POST / cần A2A_TOKEN |
| 28112–28114 | MCP data, knowledge, actions | /mcp, JWT người dùng |
| 28115 | Kafka Connect | /connectors/day28/status |
| 28116 | Pipeline | Bearer PIPELINE_TOKEN |
| Nội bộ | Postgres, Kafka, scheduler, sandbox-runner, ClickHouse, Redis, langfuse-worker, vllm-embedding, Qwen tùy chọn | Không mở cổng |

## Kiểm tra một giao dịch

1. Đăng nhập tại Agent API. Dùng `POST /tools/call` với `{"tool":"read_crm","args":{"limit":1}}` để lấy một mã khách đang tồn tại.
2. Gọi `POST /chat` hỏi doanh thu và phiên bản của mã vừa lấy. Tra lại qua `query_gold`. [Quy ước số liệu](docs/METRICS.md) và [truy vấn Gold](config/gold.sql) mô tả phép tính.
3. Gửi tin nhắn “Tạo yêu cầu nâng hạn mức 25000000 VND cho C-…, lý do nhập thêm máy in”. Kiểm tra `interrupt`, rồi gửi `thread_id` và `approve` kiểu boolean đến `POST /chat/resume`.
4. Tra `read_erp` với `kind=credit_requests`. Trong Langfuse tìm phiên `analyst:<thread_id>` và span công cụ. Xem [10 ca kiểm thử](tests/ACCEPTANCE.md) và [mã chạy](checks.py).

Chỉ dùng với dữ liệu giả trên máy lab. Runner cần Docker socket để tạo container tạm. Không công khai socket, Kafka Connect, dashboard hay các dịch vụ nội bộ ra mạng.
