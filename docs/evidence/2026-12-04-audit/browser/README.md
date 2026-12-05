# Nghiệm thu trình duyệt — 04/12/2026

Trang thật: https://thht27.dangpham.id.vn. Backend dữ liệu mẫu `50d5446`; frontend ứng dụng `cd16ec8` (các commit sau chỉ tài liệu). Không chạy bằng UI fixture. Đăng ký và học phí là dữ liệu demo; ba tên hiển thị được cập nhật theo yêu cầu nhóm.

## Kết quả quan sát

- Catalog đúng 3 sinh viên: Phạm Hải Đăng (SV001), Nguyễn Việt Hùng (SV002), Phạm Minh Đức (SV003). 12 dòng CSV = 3 sinh viên × 4 học phần.
- Message Queue run `d280d9627dfcfb70`: 12 tiếp nhận, 12 xác nhận publish, 12 xử lý, CSDL Finance 12/12 event đúng một hóa đơn. JSON đính kèm xuất từ nút tải trên web; bỏ trường danh sách các run khác, giữ nguyên bằng chứng của run này.
- Pub/Sub run `f072ab274d501e27`: 6 sự kiện, cả Finance/Notification/Analytics/Audit đều 6/6, tổng 24 lượt xử lý.
- Trước cập nhật tên: đăng ký run `1780bb2ec0d2cbec` có đủ 4 subscriber; hủy run `429a54f4d0be5092` chỉ ba subscriber gốc, Audit 0/0. Phát hiện Finance/Analytics từng suy diễn trạng thái từ riêng lần hủy; đã sửa thành hoạt động/biến động theo lần thử và bổ sung regression test.
- Sau điều hướng sang Bằng chứng vẫn giữ run `d280d9627dfcfb70`. Đã thử tạm dừng/tiếp tục, tải JSON, xem event ID, lọc log theo event/trạng thái; tab dùng mũi tên và End.
- Desktop 1366 px; mobile 390 px; cả 4 trang kiểm tra ở 320 px không tràn ngang toàn trang. Sơ đồ và bảng rộng có vùng cuộn riêng. Đã sửa nút chuyển trang để xuống dòng ở màn hình hẹp.
- Chế độ trình chiếu ở desktop không tràn ngang. Console không có lỗi trong phiên nghiệm thu cuối.

## Ảnh

[Message Queue, 12 hóa đơn](message-queue-final.jpg) · [Pub/Sub, 4 ứng dụng](pubsub-team-desktop.jpg) · [Pub/Sub trên điện thoại](pubsub-team-mobile.jpg) · [Giới thiệu trên điện thoại](home-team-mobile.jpg).

Ảnh chụp nguyên trang nên xem phóng to để đọc chi tiết. Đây là nghiệm thu thao tác có chọn lọc, không phải chứng nhận WCAG hay thay thế bộ E2E RabbitMQ riêng.

## Bản hiển thị cuối

Frontend `bfb7529`, backend checkout `d57fce2` đã triển khai lên VPS. Nghiệm thu lại run `d280d9627dfcfb70` vẫn đạt 12/12 hóa đơn; bảng ghi rõ đang xem trước 8/12 dòng và hướng dẫn xem toàn bộ event ID/JSON. [Ảnh bản đã phát hành](message-queue-shipped.jpg).

## Rà lại UI và cách trình bày

Phản hồi của người dùng: run ID dài trong ô “Lần thử” gây khó hiểu. Đây là mã gom một lô, không phải nội dung đề yêu cầu người xem phải ghi nhớ.

| Điểm cần sửa | Bản điều chỉnh |
|---|---|
| Mã nội bộ chiếm vị trí chính | Ô “Kết quả đang xem” dùng số tin + thời gian; chỉ mở mã trong Chi tiết đối chiếu. Nếu cùng số tin và giây gửi, hiện thêm phần mili giây để phân biệt. URL/JSON vẫn giữ ID gốc. |
| Toast hiện dãy mã dài | Chỉ báo đã tiếp nhận bao nhiêu tin và chỉ nơi theo dõi kết quả. Event ID đầy đủ còn ở phần theo dõi, ma trận và nhật ký. |
| “Đạt” dễ bị hiểu thành đã đủ mọi yêu cầu đề | Lô thường dùng “Hoàn tất”; tin sai dùng “Đã từ chối”. Trang Bằng chứng mới kết luận từng yêu cầu. |
| Cùng một chữ “chưa có” cho đang tải và chưa gửi | Khi đã chọn kết quả thì chờ nguồn, không hiện các số 0/0 và checklist chưa thử như kết quả thật. |
| Nội dung chính bị trộn với kiểm thử lỗi | Checklist phân biệt nội dung riêng Chủ đề 07 và yêu cầu chung bắt buộc thử ít nhất một lỗi/ngoại lệ. Nhãn “bổ sung” ở lần rà trước đã được sửa. |
| Bước thêm Audit chỉ có ở tài liệu | Ngay trong Audit có giải thích ba bước, link commit chỉ thêm subscriber và T6 trước/sau. |
| Chữ “gần nhất” khi đang xem lịch sử | Dùng “đang chọn” xuyên suốt bảng, chú thích và hướng dẫn. |
| Trạng thái tiếng Anh khó đọc | Theo dõi event tự chọn sự kiện đầu và diễn giải nhận tin/xử lý/từ chối/chặn trùng bằng tiếng Việt. |

Đã giữ phong cách gọn, chữ rõ và sơ đồ ở giữa luồng gửi–broker–nhận. Phạm vi nên giữ ở hai mô hình và minh chứng; chức năng đăng nhập, thanh toán, quản trị sinh viên chưa giúp chứng minh yêu cầu Chủ đề 07. Việc cần ưu tiên trước bảo vệ: điền MSSV thật, tập cả ba người giải thích hai luồng và trình diễn thêm subscription mới trong môi trường riêng.

Tham khảo: [Recognition rather than recall](https://www.nngroup.com/articles/recognition-and-recall/), [Progressive disclosure](https://www.nngroup.com/articles/progressive-disclosure/), [RabbitMQ confirms/acks](https://www.rabbitmq.com/docs/confirms). Việc lựa chọn sửa ở trên là đánh giá của nhóm theo bối cảnh demo; không phải kết quả nghiên cứu usability với người dùng độc lập.


### Nghiệm thu bản đơn giản hóa

Frontend `92611a2` đã triển khai. 13 test FE, TypeScript/build production và CI đạt. Quan sát lô `5a3664af900e0019`: đủ 12 tin và CSDL 12/12 sự kiện có một hóa đơn; ô chọn chỉ hiển thị “12 tin · 13:21:46 04-12”. Đổi trang sang Bằng chứng vẫn giữ kết quả, các mục chính hiển thị T1 đạt và lỗi bổ sung chưa thử.

Trực tiếp gửi một tin lỗi, run `e310806f0f979f4f`: tiếp nhận 1, publisher confirm 1/1, từ chối 1. Màn hình dùng “Tin lỗi đã bị từ chối”; phần bằng chứng giải thích đây là ca chỉ có tin lỗi. Đã mở theo dõi Event ID với diễn giải tiếng Việt và phần giải thích thêm Audit, có link code/minh chứng.

Message Queue, Pub/Sub và Bằng chứng kiểm tra ở 320 px: rộng nội dung 305 px (phần còn lại là thanh cuộn), không tràn ngang toàn trang. Console phiên nghiệm thu cuối không có lỗi. [Ảnh ô chọn kết quả mới](result-picker-simple.jpg). Ảnh này là viewport thực, giữ cả đầu trang và ngữ cảnh xung quanh.


## Rà toàn bộ website theo góc nhìn người mới

Phạm vi gồm cả bốn trang, thao tác gửi/đọc kết quả/đổi lịch sử, trạng thái lỗi, giải thích ký hiệu và màn hình nhỏ. Đây là tự nghiệm thu theo tác vụ của người mới, không phải khảo sát usability với người dùng độc lập.

| Trang | Điểm đã điều chỉnh | Kiểm tra thực tế |
|---|---|---|
| Giới thiệu | Mở đầu bằng bài toán đăng ký học phần; rút gọn mô tả; nút Thử demo trước ghi chú/tên nhóm; các vai trò dùng màu nhất quán | Đọc vai trò Academic/Finance/Notification/Analytics/Audit; nút dẫn đúng trang 2. Menu mobile hai cột; ở 320×740, nút Thử demo nằm trong viewport đầu. |
| Message Queue | Đặt gửi yêu cầu trước; sơ đồ là tổng hệ thống, chọn lịch sử ở cạnh kết quả riêng từng lô; giải thích Chờ/Unacked/tổng; chỉ dẫn xem sơ đồ sau khi gửi | Hai lô 12 tin; tổng 147→159→171. Worker 49/48/49→53/52/53→57/56/57. Chọn lại lô đầu không làm tổng về 0. Cả hai lô CSDL đúng 12/12 event có một hóa đơn. |
| Publish/Subscribe | Cùng cách đọc số với trang 2; tên khối hoạt động nói rõ theo lần gửi; có giải thích binding và mở rộng Audit | Hai lô 6 tin: tổng 32→38→44, cả 4 ứng dụng nhận 6/6 mỗi lô. Tin hủy làm 3 ứng dụng gốc tăng 45, Audit giữ 31. Lần hủy có 3 lượt xử lý, Audit 0/0 như kỳ vọng. |
| Bằng chứng | Chọn mô hình trước, rồi chọn lần gửi và loại bằng chứng; tách yêu cầu chủ đề/yêu cầu chung; lý do DLQ từ log gốc, đánh dấu tin chủ động thử; JSON gốc mở khi cần | Đổi lịch sử vẫn giữ đúng bằng chứng; link từ sơ đồ mở trực tiếp Hộp lỗi. Tin e310…-bad có lý do thiếu student_id/course_id, credits=-1; là ca thử trước đó, không phải lỗi lô 12 tin. |

Màu: xanh dương (gửi), hổ phách (RabbitMQ), xanh ngọc (nhận/hoàn tất), đỏ (lỗi), cùng chữ và hình. Các cặp chữ chính đã kiểm tra độ tương phản ≥4,5:1; không tuyên bố chứng nhận WCAG toàn trang. Đã lưu đối chiếu API tại [counter-and-run-check.json](counter-and-run-check.json) và nguồn tin lỗi tại [dlq-origin-check.json](dlq-origin-check.json).

Bộ đếm tổng lấy từ toàn bộ nhật ký server, cập nhật khoảng 2 giây; log SSE điều khiển chuyển động trực tiếp. Những ứng dụng tham gia sau hoặc đăng ký loại tin khác có tổng khác nhau. Bảng nghiệp vụ và kết luận vẫn theo lần gửi để không trộn dữ liệu. Tổng chỉ bắt đầu lại khi nhật ký bị reset/xóa có chủ đích; không thực hiện reset dữ liệu trong lần rà này.

Ba test Go mới kiểm tra tổng vượt cửa sổ 3.000 dòng, đổi lựa chọn không đổi tổng, phân biệt bản sao/chặn trùng và lý do DLQ từ log gốc. Bộ test FE hiện 14 ca. Kết quả E2E RabbitMQ 14 ca ngày 04/12 trước đó giữ nguyên nguồn commit trong README riêng.

Tham khảo thiết kế: [W3C Use of Color](https://www.w3.org/WAI/WCAG22/Understanding/use-of-color.html), [NN/g: trạng thái, ngôn ngữ người dùng và nhận diện](https://www.nngroup.com/articles/ten-usability-heuristics/). Đề yêu cầu một demo tích hợp chạy thật và minh chứng; không có quy định cộng điểm chỉ vì nhiều màu.


### Bản phát hành đã nghiệm thu toàn trang

Frontend ứng dụng `ec71f109d6bcb5d5754565ff4349ed39ab564f28`, Dashboard backend `466535b386fbfcd1c2e42a18370f5974a9f1324f` đã triển khai trên VPS. Các commit tài liệu sau đó không thay đổi ứng dụng đang chạy.

- Mobile 320×740: cả bốn trang có clientWidth = scrollWidth = 305 px; thanh cuộn chiếm phần còn lại. Menu hai cột. Nút Thử demo ở y535–582, Gửi 12 lượt y633–679, Gửi 6 lượt y638–685: người mới thấy điểm bắt đầu ngay trong viewport đầu.
- Bằng chứng: phím End từ tab đầu mở Nhật ký; bộ lọc không khớp giải thích cách bỏ điều kiện. DLQ hiển thị lý do bằng tiếng Việt và nhãn “Tin chủ động thử lỗi”; nội dung JSON chỉ mở khi cần.
- Desktop sau khi bỏ viewport override: tổng Message Queue vẫn 171, worker 57/56/57 khi đang xem lại lô trước. Console không có lỗi trong phiên chốt này.
- Màu chữ/nền đã kiểm tra: xanh dương #1d4ed8/trắng 6,70:1; xanh ngọc #0f766e/trắng 5,47:1; chữ phụ #53657a/#f7f9fc 5,67:1; hổ phách #805116/#fff3dc 6,15:1; đỏ #7c342c/#fff5f2 8,22:1. Đây là các cặp chính, không phải kiểm định WCAG đầy đủ.
- Không reset log, xóa hộp lỗi hay thay dữ liệu tài chính để làm đẹp kết quả. Tổng gửi/xử lý có thể chênh nhau do ca thử tin lỗi trước đó.

Ảnh viewport thật: [Message Queue toàn luồng](mq-overview-final.jpg), [giải thích bộ đếm và chọn lịch sử](mq-desktop-final.jpg), [Pub/Sub sau tin hủy](pubsub-cumulative.jpg), [nguyên nhân DLQ](evidence-dlq.jpg). Mobile: [Giới thiệu](home-mobile-final.jpg), [Message Queue](mq-mobile-final.jpg), [Pub/Sub](pubsub-mobile-final.jpg), [Bằng chứng](evidence-mobile-final.jpg).


## Rà lại sau phản hồi còn rườm rà: luồng mặc định và chuyển động

Frontend `426687ab96f46b3c814514a525052098652d08a3` đã triển khai trên VPS; checkout backend `6e458e4`. Bản này ưu tiên giúp người lần đầu biết bấm đâu và đọc kết quả ở đâu:

- Giới thiệu: hai mô hình ngay sau mở đầu; ba bước demo ngắn. Vai trò chi tiết và so sánh gọi trực tiếp mở theo nhu cầu.
- Hai trang demo: **1 Gửi thử → 2 Theo dõi tin di chuyển → 3 Kết quả**. Gửi mẫu là hành động chính; tự chọn/hủy học phần, lịch sử và bảng chi tiết có nhãn mở rõ. Kiểm thử ít nhất một lỗi vẫn là yêu cầu, có mục riêng.
- Bằng chứng: mở sẵn yêu cầu chính; lỗi/ngoại lệ và ma trận từng tin mở riêng. Event ID gốc vẫn còn ở phần theo dõi, log và bản xuất JSON.
- Hiệu ứng: gói tin lớn hơn, chu kỳ minh họa chậm hơn; nhãn Nhật ký đăng ký mới chia hai dòng để vừa ô. Sơ đồ thật chạy theo log mới, worker nổi viền khi đang giữ tin. Toast, kết quả và nội dung tab có chuyển động ngắn. Không tạo thêm dữ liệu hay tự chạy bộ đếm để trang trông bận.
- Nút Hiệu ứng dùng chung bốn trang, lưu lựa chọn. Mặc định tắt khi thiết bị yêu cầu giảm chuyển động; người xem có thể chủ động bật. SVG ngoài màn hình/tab ẩn tạm dừng. Đã thử bật → tắt → bật và đổi trang: lựa chọn được giữ; tắt hiệu ứng vẫn có kết quả xử lý mới.

Nghiệm thu trên bản triển khai:

| Phép thử | Kết quả |
|---|---|
| MQ run `05a24c9f83815b06` | 12 tin, confirm đủ, 12 lượt xử lý, CSDL đúng 12/12 event có một hóa đơn. Khi đang xử lý có ba node busy với animation `busy-outline` và có packet thật. |
| Pub/Sub run `2f4090baaac3a246` | 6 tin, Finance/Notification/Analytics/Audit đều 6/6; tổng 24 lượt xử lý. Tắt hiệu ứng vẫn cập nhật hoàn tất. |
| Hủy run `0618abe01bed55c0` | Ba subscriber gốc 1/1, Audit 0/0. Mở mục tự chọn/hủy và bảng chi tiết bình thường; Analytics ghi biến động −1. |
| Mobile 320×740 | Cả 4 trang clientWidth = scrollWidth = 305. Nút chính trong viewport đầu: home khoảng y537–584, MQ y656–702, Pub/Sub y661–707. |
| Bằng chứng | End chuyển tới Nhật ký; nội dung tab có animation `gentle-enter` khi bật hiệu ứng. Tab chính, nhóm lỗi và ma trận vẫn truy cập được bằng bàn phím. |
| Console | Không có lỗi trong hai tab nghiệm thu bản thật. |

Đối chiếu máy: [các lô thật](guided-live-run-check.json), [kích thước mobile](guided-mobile-check.json). Ảnh: [hai mô hình](guided-home-models.jpg), [MQ đang xử lý](guided-mq-sending.jpg); mobile [giới thiệu](guided-home-mobile.jpg), [MQ](guided-mq-mobile.jpg), [Pub/Sub](guided-pubsub-mobile.jpg), [bằng chứng](guided-evidence-mobile.jpg).

14 ca FE hồi quy, TypeScript và production build đạt. Không chạy lại toàn bộ bộ E2E RabbitMQ trong lần sửa bố cục này; các lô browser/API trên là phép thử mới. Đây là tự rà theo tác vụ, chưa phải nghiên cứu usability với người dùng độc lập. Tham khảo [NN/g Progressive Disclosure](https://www.nngroup.com/articles/progressive-disclosure/) và [W3C Pause, Stop, Hide](https://www.w3.org/WAI/WCAG22/Understanding/pause-stop-hide.html).


## 05/12/2026 — bỏ thao tác thừa và kiểm tra lại bốn trang

Bản ứng dụng frontend `ecf7908a15c918d17566c6b71232537cf01e44e6`, Dashboard `1391826a2c2c71ab5ff65a9104b678feeadebc68` đã triển khai trên VPS bằng bản build đã kiểm tra. Bộ đếm, log, DLQ và CSDL giữ nguyên khi triển khai.

Phản hồi cần giải quyết: “Tạm dừng để đọc” dễ bị hiểu là dừng worker; “Lưu bằng chứng” tải JSON nhưng không nói để làm gì. Hai thao tác này không phải yêu cầu Chủ đề 07. Bản mới bỏ cả hai, luôn cập nhật dữ liệu và giữ kết quả theo lần gửi. Không chỉ chuyển hai nút vào một mục ẩn khác.

| Trang | Giữ để hiểu/chứng minh đề | Đã gọn lại |
|---|---|---|
| Giới thiệu | Bài toán, hai hình nguyên lý, đường dẫn thử từng mô hình | Bỏ tuyến hướng dẫn lặp với thanh điều hướng; tài liệu chỉ liên kết ở chân trang |
| Message Queue | Gửi thử → sơ đồ → kết quả; bảng hóa đơn; thử lỗi | Bỏ lịch sử và truy event trùng ở trang demo; một link chuyển đúng run sang Bằng chứng |
| Pub/Sub | Gửi lô, đăng ký/hủy, các queue và hoạt động ứng dụng | Cùng luồng chính với MQ; bỏ phần kể lại trùng nhật ký |
| Bằng chứng | Chọn lịch sử, kết luận yêu cầu, Event ID, binding, DLQ, log | Chỉ một ô chọn theo loại tin/giờ, không còn hai nút hoặc mã run nội bộ nổi bật |

Backend bổ sung tổng số đăng ký hợp lệ/hủy/tin lỗi cho từng run, đọc từ outbox. Tin malformed không cộng thêm vào đăng ký hợp lệ. Test SQL kiểm tra lô trộn và tách hai kịch bản. Đây là nhãn lịch sử, không thay đổi xử lý nghiệp vụ.

Nghiệm thu trên web thật:

- MQ run `72b1babc87c7e539`: 12 tin, publish đủ; W1/W2/W3 mỗi worker 4 tin; CSDL 12/12 event có đúng một hóa đơn. Link sang Bằng chứng giữ đúng run. Theo dõi event `…-001` cho thấy W2 nhận/xử lý và số hóa đơn thật là 1.
- Pub/Sub run `8a732fd723c54c17`: 6 sự kiện, Finance/Notification/Analytics/Audit đều 6/6; tổng 24 lượt xử lý.
- Hủy run `5469c3b9061528f9`: ba subscriber gốc 1/1, Audit 0/0. Lịch sử hiện “1 hủy” thay vì “1 tin”.
- Chọn ca tin lỗi cũ `66f02ca6ec49d558`: lịch sử hiện “1 tin lỗi”, T3 đạt; không tạo thêm ca lỗi hoặc xóa DLQ để nghiệm thu giao diện.
- 320×740: cả bốn trang clientWidth = scrollWidth = 305; không có hai nút đã bỏ trong DOM. Ô lịch sử chỉ ở Bằng chứng. Nút gửi mẫu MQ/Pub/Sub vẫn trong viewport đầu.
- Bàn phím End/Home đổi tab; truy Event ID ở Bằng chứng. Chữ lớn bật/tắt, không tràn ngang desktop. Console không có lỗi trong phiên nghiệm thu.
- Go vet/test, 14 test FE, TypeScript/build và CI của hai commit ứng dụng đều đạt. Bộ E2E RabbitMQ 14 ca ngày 04/12 giữ nguyên nguồn; không tuyên bố chạy lại toàn bộ trong lần tinh gọn này.
- Ba PDF học và báo cáo đã đồng bộ cách thao tác mới, render để kiểm tra; mỗi tài liệu học 10 trang, báo cáo 26 trang. Không còn hướng dẫn dùng hai nút đã bỏ.

Đối chiếu: [API của ba lô mới](2026-12-05-live-check.json), [kiểm tra mobile](2026-12-05-mobile-check.json). Ảnh: [Bằng chứng desktop](2026-12-05-evidence-desktop.jpg); mobile [Giới thiệu](2026-12-05-home-mobile.jpg), [MQ](2026-12-05-work-mobile.jpg), [Pub/Sub](2026-12-05-pubsub-mobile.jpg), [Bằng chứng](2026-12-05-evidence-mobile.jpg).

Đây là tự nghiệm thu theo tác vụ, không phải nghiên cứu với người dùng độc lập hay cam kết điểm số.


## 05/12/2026 — giảm thông tin lặp, chỉ rõ nơi thử T3/T6

Frontend `96618b60da7ea4bd50e79f5742919099ffa3cff7` đã triển khai; checkout backend `597c9e4213a4ca13bad4d33842d270013f4255d4` cập nhật tài liệu, Dashboard giữ mã `1391826`.

- Bốn trang dùng tên dễ hiểu: Giới thiệu → Chia việc → Gửi bản sao → Bằng chứng; thuật ngữ Message Queue/Publish/Subscribe vẫn có để đối chiếu đề. Hai trang demo chỉ ưu tiên gửi mẫu, sơ đồ, kết quả; phần tự chọn và bảng chi tiết mở theo nhu cầu. Bỏ khối lệnh thử lỗi máy chủ bị lặp ở hai trang.
- Bằng chứng hiển thị **Kết quả của lần gửi này**. Không đánh dấu T6 “chưa thử” cho mỗi lần gửi thông thường. T3 có chế độ riêng, chỉ hiển thị yêu cầu phù hợp với ca tin sai, không lẫn kết quả thành công của lượt trước. Bỏ ba ô số liệu lặp ở trang bằng chứng, giữ kết luận và truy Event ID.
- Mục **Thử lỗi T3 và thêm ứng dụng T6 ở đâu?** có hai đường dẫn cụ thể. T3 mở phép thử web và nút Gửi tin lỗi. T6 mở [quy trình dùng môi trường local/VM riêng](../../../../README.md#thu-t6): chạy ba subscriber gốc, sau đó tạo queue Audit mới và gửi đăng ký tiếp theo. Gửi thêm tin hoặc khởi động lại queue Audit cũ không chứng minh T6.
- Khi T10 chưa có tin hủy, có đường dẫn mở thẳng mục tự chọn/hủy học phần. Sửa lỗi điều hướng từ chế độ T3 về trang thường: thanh menu dùng liên kết tải trang rõ ràng, không giữ nhầm biểu mẫu lỗi khi hash đã mất.

### Nghiệm thu trên bản triển khai

| Phép thử mới | Kết quả |
|---|---|
| T3 `533f1def4dc9c35e` | Gửi đúng một tin sai từ luồng hướng dẫn mới; W1 từ chối, CSDL có **0 hóa đơn**. Hộp lỗi tăng từ 2 lên 3, nhãn “Tin chủ động thử lỗi”, lý do thiếu student_id/course_id và credits không hợp lệ. Reload và sang Bằng chứng giữ đúng run. |
| Pub/Sub `b90396c334e2d9f2` | 6 sự kiện, Finance/Notification/Analytics/Audit mỗi ứng dụng 6 lượt xử lý. |
| Hủy `24a0f6b64b2ce73e` | 1 sự kiện, ba ứng dụng gốc mỗi bên 1 lượt, Audit không nhận; T4/T10 đạt. Mục hủy được mở từ đường dẫn hướng dẫn. |
| Điều hướng | Từ Pub/Sub thử lỗi, bấm menu “3 Gửi bản sao” trở về nút Gửi 6 lượt và biểu mẫu thường; không còn giữ chế độ T3. |
| Mobile 320×740 | Cả bốn trang và hướng dẫn T3/T6 mở rộng đều clientWidth = scrollWidth = 305 px. Không có nút Gửi tin lỗi hoặc khối lệnh lỗi trong luồng mặc định của hai trang demo. |
| Console | Không có lỗi trong tab production nghiệm thu cuối. |

14 kiểm thử hồi quy FE, TypeScript và production build đạt. Sau sửa điều hướng, typecheck/build và CI FE cuối đạt; CI backend tài liệu đạt. **Không chạy lại T6 hay bộ E2E RabbitMQ 14 ca trong lần này**; minh chứng E2E/T6 ngày 04/12 vẫn được liên kết đúng nguồn. Không xóa log, DLQ, CSDL hoặc dừng broker/worker khi triển khai; chỉ khởi động lại web.

Báo cáo và ba PDF nội bộ đã đồng bộ tên màn hình, nơi chạy T3/T6. Báo cáo 26 trang, mỗi tài liệu học 10 trang; trang chung đã render kiểm tra và giống nhau giữa ba bản. Đây là tự nghiệm thu theo tác vụ, chưa phải usability test với người dùng độc lập.

Đối chiếu: [API ba ca mới](2026-12-05-t3t6-live-check.json), [kích thước mobile](2026-12-05-t3t6-mobile-audit.json), [T3 trước gửi](2026-12-05-t3t6-t3-entry.jpg), [tin lỗi thực tế](2026-12-05-t3t6-t3-result.jpg), [hướng dẫn T3/T6](2026-12-05-t3t6-test-guide-desktop.jpg). Mobile: [Giới thiệu](2026-12-05-t3t6-mobile-home.jpg), [Chia việc](2026-12-05-t3t6-mobile-work.jpg), [Gửi bản sao](2026-12-05-t3t6-mobile-pubsub.jpg), [Bằng chứng](2026-12-05-t3t6-mobile-evidence.jpg), [hướng dẫn mở rộng](2026-12-05-t3t6-mobile-guide.jpg).
