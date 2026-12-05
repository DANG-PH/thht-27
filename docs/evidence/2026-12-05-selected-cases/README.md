# Chạy riêng từng ca và nghiệm thu lại cả bộ - 05/12/2026

Frontend `1965210`, Dashboard `ba815b8`, harness E2E `31d900e`. Mỗi chi tiết có nút **Chạy lại ca này**; cả bộ vẫn có một nút riêng. Chỉ một job chạy. Các ca chuẩn bị cần thiết được thực hiện thật, không tính thành kết quả của ca người dùng yêu cầu.

Bốn ca chính được bấm trực tiếp trên web và đều đạt:

| Ca | Job | Kết quả |
|---|---|---|
| T6 | 50f4953ac1e4a752 | 1/1; baseline ba subscriber, sau đó tạo queue Audit mới, Academic cùng SHA256 |
| T10 | 1b1fa15770bb0787 | 1/1; Audit không nhận hủy |
| T1 | 8d19105ac664e478 | 1/1; 12 sự kiện, ba worker, mỗi event một hóa đơn |
| T4 | eacca31ef7eb5fee | 1/1; ba ứng dụng mỗi bên 5 bản sao |

Sau đó chạy lại **toàn bộ 14 ca**: job `1b053d9035881baa`, từ 14:32:49 tới 14:36:31 UTC+7, **14/14 đạt**, 222 giây. Xem [trạng thái](full-rerun-status.json), [output đầy đủ](full-rerun-output.txt), [T6](full-rerun-T6.txt), [T10](full-rerun-T10.txt). Nguồn, thời điểm và verdict giữ nguyên từ API.

## Lỗi harness đã sửa

Lượt trước `12966664a5d8a329` báo T10 không đạt dù verify từng tập sự kiện đúng và Audit không có dropped. Giữ lại [trạng thái trước sửa](before-status.json) và [log T10](before-failing-T10.txt). Ba pipeline ở T6/T10 dùng `grep -q` có thể đóng pipe trước khi verify ghi xong, gây SIGPIPE và làm pipeline thất bại dưới `pipefail`. Đổi sang grep đọc tới EOF, không bỏ bất kỳ điều kiện định tuyến hoặc đối chiếu nào. Đã có kiểm thử hồi quy với producer ghi thêm sau dòng khớp. Không sửa log cũ hoặc đổi nhãn lỗi cũ thành đạt.

## Kết quả và nhật ký theo từng ca

`.testlab/cases.json` giữ verdict, job và thời điểm của từng ca. Chạy riêng T6 giữ T1/T4/...; log được mở bằng cả case và job, không lấy nhầm log của job mới nhất. API và test Go kiểm tra giữ kết quả cũ, từ chối mã ca/đường dẫn lạ và không báo xanh khi tiến trình khởi động lỗi. [Snapshot sau các lượt riêng](core-case-runs.json) cho thấy các job khác nhau.

Kiểm tra selector bằng 6 test Python (gồm bash syntax mọi ca, dependency T6/T10, helper T11a/b, T7 khác T8 và lỗi pipe); Go test/vet, 14 test FE, typecheck/build đạt. Selector tests được thêm vào CI. Bản `all` giữ nguyên harness, ngoại trừ sửa pipeline đọc EOF.

## Giao diện và tài liệu

[Ảnh toàn trang](browser/full-suite-final.jpg) cho thấy T6 mở, nút chạy riêng và log tương ứng. [Tổng kết](browser/case-action-desktop.jpg); [mobile](browser/mobile-case.jpg) mở được chi tiết, clientWidth = scrollWidth = 305 tại viewport 320×740. Console tab nghiệm thu không có lỗi. Kết quả đã hoàn tất/chờ kết quả được phân biệt khi chạy cả bộ.

Báo cáo và ba sổ tay đã đồng bộ nút chạy riêng, giữ 37 trang báo cáo và 10 trang/người. Phân công làm rõ sản phẩm của Đức/Hùng, không tự gán tỷ lệ đóng góp hoặc thêm tính năng để chia đều việc. Đây là nghiệm thu kỹ thuật theo tác vụ, không thay việc từng người tự thực hành.
