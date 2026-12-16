# Định nghĩa và tính nhất quán

Đơn `confirmed` và `paid` đều đã được xác nhận. Mỗi đơn chỉ được tính một lần theo trạng thái cuối cùng của khóa trong Silver. `confirmed_total_vnd` là tổng giá trị hai nhóm đó, `confirmed_orders` là số đơn tương ứng. `open_requests` đếm yêu cầu `submitted`. Khách không có giao dịch nhận số 0. Truy vấn tổng hợp riêng từng bảng trước khi nối để không nhân doanh thu theo số yêu cầu.

Mỗi topic có một partition. Khóa chống phát lại là topic và offset. Silver giữ sự kiện cuối theo khóa và bỏ delete. Mỗi hợp đồng lưu phiên bản Silver cùng hàm băm danh sách kiểm tra. Cả Gold lẫn publish kiểm lại điều kiện này. API chỉ đọc phiên bản Delta được chỉ định bởi manifest. Bảng serving được thay toàn bộ trong một giao dịch, bao gồm xóa các khách đã biến mất. PostgreSQL và MinIO không có giao dịch phân tán. Nếu mất kết nối ngay sau commit, chạy lại publish để cập nhật manifest trước khi đối soát.

Bộ điều phối chạy một lượt mỗi phút, tài liệu mỗi 10 phút. Nếu một bước dừng sau khi Bronze đã ghi và hết retry, có thể chạy lại các bước Silver, contract, Gold, publish qua API. Chỉ một tiến trình pipeline được phép ghi vào bucket. Không tăng replica khi đang dùng khóa trong tiến trình.

SLO độ sẵn sàng tính số lượt chat không lỗi trên tổng trong một giờ. Ngưỡng cảnh báo dưới 99% yêu cầu đủ 10 lượt. Độ trễ p95 trên 20 giây yêu cầu ít nhất 5 lượt trong 5 phút. Bronze cập nhật nhịp ngay cả khi không có sự kiện. Độ tuổi bản công bố chỉ là thông tin vận hành.
