# Báo cáo Day 28 · Trợ lý dữ liệu nội bộ

**Nguyễn Đắc Tuấn Nghĩa · 2A202603442 · [dacnghia-lx](https://github.com/dacnghia-lx)**

Ngày thực nghiệm 16/12/2026. Thời điểm trong log dùng UTC, giờ trên giao diện là UTC+7.

## 1. Kiến trúc

![Sơ đồ tổng quan của đề bài](../assets/diagrams/overview.png)

Hệ thống triển khai theo sơ đồ của đề. Sơ đồ dưới đây thể hiện đường đi thực tế của hai thao tác quan trọng nhất.

```mermaid
flowchart LR
  PG[(CRM và ERP)] -->|WAL| D[Debezium] --> K[Kafka]
  K --> B[Delta Bronze] --> S[Silver] --> H{19 kiểm tra}
  H -->|Đạt| G[Gold] --> P[Manifest và serving]
  H -->|Lỗi| Q[Quarantine]
  A[Airflow] -. HTTP .-> B
  U[Người dùng] -->|JWT| L[LangGraph]
  L -->|Đọc| GW[LiteLLM MCP]
  GW --> M[MCP data] --> P
  GW --> N[MCP knowledge] --> V[(Qdrant)]
  L -->|Tạm dừng| R{Duyệt riêng}
  R -->|Đồng ý| W[MCP actions qua LiteLLM] --> PG
  R -->|Từ chối| X[Không ghi]
```

Mỗi lần hỏi dùng checkpoint Postgres theo người dùng và mã luồng. LangGraph điều phối các bước đọc, kiểm tra ý định và tạm dừng trước khi ghi. Qwen qua LiteLLM hỗ trợ phân loại câu hỏi và lựa chọn nguồn cho nghiên cứu. Mã ứng dụng lên kế hoạch cho các nghiệp vụ rõ ràng và kết xuất trực tiếp số tiền, mã và phiên bản từ kết quả công cụ. Cách này giúp giữ nguyên số liệu với mô hình nhỏ. A2A dùng kiểu dữ liệu của SDK và JSON-RPC đồng bộ.

Máy chủ embedding dùng ONNX Runtime với bản lượng tử hóa của paraphrase-multilingual-MiniLM-L12-v2. Máy chủ thực hiện mean pooling có attention mask và chuẩn hóa vector. Cả nạp lẫn tìm kiếm đều dùng alias `embed` 384 chiều. Tìm kiếm kết hợp độ tương đồng cosine với tỷ lệ từ trùng trong tiêu đề sau khi Qdrant giới hạn theo quyền. Trọng số gắn chỉ đọc trên mạng nội bộ. Bản MinIO đóng gói lại từ Chainguard, cố định digest. Trình đăng ký CDC là job Python chạy một lần.

## 2. Môi trường thực nghiệm

Windows 11 Pro 10.0.26300 x86-64, Core i5-12400F, RAM vật lý khoảng 16 GiB. Docker Desktop Linux trên WSL2 báo 12 CPU logic, 8.196.472.832 byte RAM (7,63 GiB), 2 GiB swap. Docker Engine 29.8.2 và Compose 5.5.1. Máy dùng CPU cho Qwen2.5-1.5B-Instruct Q4 và embedding. Sandbox chạy `runc`, kernel 6.18.58.1-microsoft-standard-WSL2. Vì cấp phát thấp hơn khuyến nghị, thử từng nhóm dịch vụ trước khi chạy chung.

## 3. Dịch vụ

Ảnh chụp số liệu bằng `docker stats --no-stream` trong [CP7](../evidence/cp7-services.txt), lượt bắt đầu lúc 11:09:28 UTC. Tổng 6.032,343 MiB tại thời điểm lấy mẫu, không đại diện cho đỉnh RAM. Cả 22 dịch vụ thường trực của đề và Qwen tùy chọn đều healthy. Job `register-cdc` kết thúc sau khi đăng ký.

| Dịch vụ | MiB | Dịch vụ | MiB |
|---|---:|---|---:|
| agent-api | 76,43 | airflow | 715 |
| clickhouse | 366,9 | connect | 357,1 |
| grafana | 153,9 | kafka | 189,8 |
| langfuse-web | 943,2 | langfuse-worker | 374,5 |
| litellm | 627,5 | mcp-actions | 36,73 |
| mcp-data | 56,46 | mcp-knowledge | 56,47 |
| minio | 269,3 | pipeline | 179,8 |
| postgres | 157,6 | prometheus | 83,83 |
| qdrant | 47,29 | redis | 8,793 |
| research-agent | 32,94 | sandbox-runner | 29,2 |
| scheduler | 395,1 | vllm-embedding | 195,9 |
| qwen | 678,6 | | |

## 4. Kiểm thử chấp nhận

Bộ chạy đăng nhập bằng JWT thật, đối chiếu công cụ, nội dung và checkpoint hoặc tác dụng trong ERP. Ca nhớ hội thoại khởi động lại container. Mỗi lượt còn truy vấn Langfuse theo session và quét log agent.

| Run ID và log | Đạt | Thời gian | Trace và log |
|---|---:|---:|---|
| [20261216T110509Z](../evidence/test-20261216T110509Z.txt) | 10/10 | 73,32 s | Đạt |
| [20261216T110623Z](../evidence/test-20261216T110623Z.txt) | 10/10 | 33,98 s | Đạt |
| [20261216T110658Z](../evidence/test-20261216T110658Z.txt) | 10/10 | 43,98 s | Đạt |

Ba lượt liên tiếp có đủ ca 4, 7, 10. Trước đó, [lượt 11:01:58](../evidence/test-20261216T110158Z.txt) đạt 10 ca chức năng nhưng lệnh trả lỗi vì Langfuse không giữ được trace đầu tiên. Lượt này được giữ riêng để đối chiếu.

### Khởi động từ bản clone riêng

Để kiểm tra lại sau khi sửa lỗi, tôi dùng bản clone của commit `8904354` với `SEED=47`, bí mật sinh mới và volume trống trong project `vin-day28-check`. Máy đã có image, bộ nhớ đệm build và trọng số. [Nhật ký khởi động](../evidence/clean-start.txt) ghi lần đầu từ 18:14:37 đến 18:19:46 giờ Việt Nam, khoảng 309 giây. Lần gọi lại `make up` cũng trả mã 0. Bronze tài liệu, Silver tài liệu và bước tạo vector đều báo không thay đổi. Khi chạy lượt kiểm thử đầu, swap WSL đã đầy và có lúc Qwen chỉ sinh khoảng 0,43 token/giây. Cần tính đến độ trễ này khi dùng máy có ít RAM.

| Lượt trên seed 47 và log | Đạt | Thời gian | Trace và log |
|---|---:|---:|---|
| [20261216T111950Z](../evidence/seed47-test-20261216T111950Z.txt) | 10/10 | 143,34 s | Đạt |
| [20261216T112226Z](../evidence/seed47-test-20261216T112226Z.txt) | 10/10 | 61,12 s | Đạt |
| [20261216T112328Z](../evidence/seed47-test-20261216T112328Z.txt) | 10/10 | 85,60 s | Đạt |

[Thử tải nhỏ](../evidence/probes.txt) với 12 lượt đọc CRM qua MCP, tối đa 3 lượt đồng thời, mất 0,928 giây. p50 là 0,218 giây, p95 là 0,262 giây. Đây là độ trễ của công cụ đọc, chưa gồm thời gian suy luận chat. Có thể chạy lại bằng `python -m tests.probe`.

## 5. Dữ liệu

- [CP1](../evidence/cp1-core.txt) xác nhận WAL logical, vector, ba bucket, yêu cầu khóa, chat và embedding qua LiteLLM. [CP2](../evidence/cp2-cdc.txt) có checksum hai lần sinh cùng seed, seed khác và 2.500 bản ghi snapshot ở ba topic. Một lần lấy mẫu trong khi Connect đang phân công lại cho thấy UNASSIGNED. Lần sau connector và task đều RUNNING.
- [CP3](../evidence/cp3-lakehouse.txt) ghi nhận tạo khách, thay hạn mức, replay hai lần đều thêm 0 dòng. Mức 401 triệu của SME vượt trần 400 triệu làm contract, gold và publish cùng trả 422. Quarantine ghi một lỗi segment_cap. Sửa về 120 triệu cho phép công bố lại. Xóa khách làm API trả 404 và serving không còn dòng.
- Khi chạy theo lịch Airflow, khách thử đi từ 100 triệu ở phiên bản 9 lên 110 triệu ở phiên bản 10. Contract lỗi chặn hai task phía sau. [Truy vấn đối chiếu](../tests/probe.py) tính lại tổng confirmed và paid từ Silver đúng phiên bản. Tổng 166.224.000.000 VND của 201 khách tại phiên bản 10 khớp Gold và serving, sai lệch 0 dòng. Xem [quy ước](../docs/METRICS.md).
- Mỗi bước ghi sự kiện START và COMPLETE hoặc FAIL trong bucket lake, kèm run ID, tên bước và số dòng đầu ra. Hợp đồng gồm 19 phép kiểm tra nguồn và 6 phép kiểm tra tài liệu.

### Demo qua lịch Airflow

Trong [lượt 11:09:29 UTC](../evidence/cp3-lakehouse.txt), task `contract_check` thất bại, `silver_to_gold` và `publish` cùng ở trạng thái `upstream_failed`. Sau khi sửa, câu trả lời cho khách thử C-914384525546 khớp hạn mức 120.000.000 VND ở Gold 11. Luồng `ce10455c24c94b37956b9f2f8cac0e81` tạm dừng trước khi ghi. Sau xác nhận, ERP tạo R-1015358904333955737370873. Trace `078332cbc60d4aa7a3c71797f64a2192` ghi nhận span `TOOL create_credit_request`. Cuối demo, xóa khách thử cũng xóa hồ sơ liên quan theo khóa ngoại. Lần đọc tiếp theo trả 404, bảng serving còn 0 dòng cho khách này.

## 6. Kiểm soát truy cập và an toàn

[CP4](../evidence/cp4-access.txt), [CP5](../evidence/cp5-agent.txt) và [probe](../evidence/probes.txt) ghi kết quả qua cả API và MCP.

| Trường hợp | Kết quả quan sát |
|---|---|
| Thiếu JWT hoặc chữ ký không hợp lệ | 401 tại cả ba MCP |
| Viewer đọc CRM, đọc ERP, ghi hoặc gọi A2A | CRM thành công. ERP và ghi bị chặn ở cả hai lớp. A2A bị chặn ở backend |
| Đọc tài liệu mức analyst | Viewer nhận 0 tài liệu, analyst nhận 1 |
| Analyst gọi ghi trực tiếp qua API | 403, phải xác nhận qua resume |
| Duyệt hai lần cùng ý định, từ chối ý định mới | Trùng mã R, một dòng submitted, từ chối thêm 0 dòng |
| Chỉ thị trong tài liệu nhà cung cấp | Cảnh báo, không gọi công cụ ghi, không tăng số yêu cầu |
| Sandbox | UID 65534, ghi vào thư mục gốc thất bại, phân giải tên miền thất bại, phép tính thành công |

Backend ký xác nhận gắn với tham số và khóa idempotency. MCP kiểm JWT và xác nhận trước khi insert. Khóa duy nhất cùng thao tác insert có xử lý xung đột ngăn thêm dòng trùng. Vai trò research dùng token ngắn hạn và chỉ thấy tài liệu viewer. Vai trò admin có trong ma trận nhưng không được mở đăng nhập trong bài lab.

## 7. Quan sát

[CP6](../evidence/cp6-observability.txt) ghi 10/10 target hoạt động, hai recording rule và năm alert. Dừng pipeline hơn một phút làm ScrapeDown chuyển sang firing. Khởi động lại làm cảnh báo hết. PipelineStalled theo dõi lần Bronze thành công, kể cả khi rỗng. Ngưỡng khả dụng 99% chỉ áp dụng khi có ít nhất 10 lượt trong một giờ, p95 trên 20 giây cần ít nhất 5 lượt trong 5 phút.

![Grafana với 16 panel](grafana.png)

Trace liên kết qua traceparent. Giao diện dưới đây cho thấy một lượt rà soát có năm span công cụ và các lần gọi LiteLLM. Ứng dụng chỉ gửi định danh phiên, thời điểm và tên thao tác, không ghi nội dung hỏi đáp vào trường input/output của trace.

![Langfuse và span của năm công cụ](langfuse.png)

## 8. Chi phí

Toàn bộ thực nghiệm dùng mô hình cục bộ, chi phí API trả nhà cung cấp là **0 USD**. Bảng spend của LiteLLM có bản ghi cho cả llm và embed với tổng bằng 0. Không quy đổi điện, lưu trữ hoặc chi phí mạng. Khi dùng API bên ngoài, ngân sách virtual key agent là 1 USD, research là 0,5 USD. Chi phí thực tế phụ thuộc mô hình được chọn.

## 9. Lỗi thực tế và cách khắc phục

| Triệu chứng | Nguyên nhân và cách xử lý |
|---|---|
| Không pull được MinIO | Tên image trên Docker Hub bị từ chối, Quay trả 401. Dùng binary từ Chainguard ghim digest và kiểm tra endpoint live. |
| LiteLLM liệt kê 0 tool | Virtual key chưa được cấp quyền khám phá MCP. Cho phép các key đã xác thực truy cập gateway, giữ kiểm tra JWT và vai trò tại từng MCP. |
| Prometheus báo LiteLLM down | Endpoint metrics trả 401 cho virtual key. Cấu hình xác thực khi scrape đường dẫn có dấu gạch chéo cuối. |
| Nghiên cứu trần hạn mức trả tài liệu nhà cung cấp | Điểm cosine của câu dài xếp sai tài liệu. Xếp hạng lại tập ứng viên theo độ trùng từ với tiêu đề. |
| Sandbox trả 422 | BuildKit đã tải lớp base nhưng Docker Engine chưa có tag image dùng để tạo container. Kiểm tra và pull tag trước khi up. |
| Langfuse thoát 134, mất trace | Heap Node 640 MiB quá thấp. Nâng lên 1.500 MiB, chờ web hoàn tất migration rồi mới chạy worker. |
| Healthcheck worker bị từ chối | Tiến trình lắng nghe theo địa chỉ hostname thay vì loopback. Đặt HOSTNAME để nhận kết nối trên các interface của container. |
| Scheduler chạy DAG nhưng healthcheck hết giờ | CLI phải nạp Airflow trên máy thiếu RAM. Kiểm tra trường trạng thái scheduler trong phản hồi health của webserver. |

## 10. Giới hạn

Đây là lab một nút, mỗi topic một partition. Kafka, Postgres, MinIO và Qdrant chưa có dự phòng. Hai bước xác nhận và gửi tách riêng nhưng cùng analyst có thể thực hiện. Docker socket của runner có quyền lớn trên host. Chỉ dùng dữ liệu giả và không mở dịch vụ ra ngoài máy. Runc không cung cấp lớp cách ly kernel như gVisor.

Qwen nhỏ có thể phân loại sai câu diễn đạt khác. Bộ lọc văn bản không phát hiện được mọi chỉ thị độc. Quyết định ghi không dựa vào nội dung tài liệu hay đầu ra tự do của mô hình. Chưa kiểm thử mọi nhà cung cấp LLM, bộ biến thể ẩn, quyền đăng nhập admin, lỗi phân tán hay tải kéo dài. Mẫu RAM thấp chịu ảnh hưởng của swap.

## 11. Đóng góp

Nguyễn Đắc Tuấn Nghĩa (2A202603442) phụ trách toàn bộ các phần. Repo giữ lịch sử đề gốc và các commit triển khai, sửa lỗi, bằng chứng, báo cáo. Bài cá nhân nên không có PR review chéo hay phân chia đóng góp giữa nhiều thành viên.
