Quy trình 3 bước này mô phỏng lại luồng tư duy Top-Down (từ trên xuống) trong thiết kế phần mềm:

* Bước 1 (High-level Design): Quyết định chọn nền tảng công nghệ lõi (Message Broker). Việc yêu cầu AI lập bảng so sánh giúp nhìn rõ các Trade-offs (sự đánh đổi) để bảo vệ quyết định kiến trúc của mình.  
* Bước 2 (Resilience & Edge Cases): Không có hệ thống nào hoàn hảo. Đặt ra kịch bản "What-if" ép AI phải đưa ra giải pháp bảo vệ dữ liệu khi có sự cố sập nguồn và giải quyết bài toán hóc búa của hệ thống phân tán: Idempotency (Tính lũy đẳng \- chống xử lý trùng lặp).  
* Bước 3 (Low-level Design & Implementation): Sau khi đã chốt kiến trúc và cách xử lý rủi ro, bước cuối cùng mới là bắt tay vào code. Yêu cầu AI dùng Chain-of-Thought (CoT) để code không chỉ chạy được mà còn phải thể hiện rõ luồng tư duy xử lý logic Retry, DLQ và Redis.

"Hãy đóng vai trò là Kiến trúc sư hệ thống (System Designer) của SpeedyCart. Chúng tôi đang chuyển đổi sang kiến trúc Event-Driven và cần chọn Message Broker để phân phối sự kiện OrderCompletedEvent đến các service phụ (như Email, Điểm thưởng, Kho). Hãy đề xuất và so sánh 2 giải pháp: Apache Kafka và RabbitMQ. Lập bảng so sánh chi tiết về 3 tiêu chí: Hiệu năng (Throughput), Khả năng mở rộng (Scalability), và Độ tin cậy (Reliability / Message persistence)."   
Chào bạn, định hướng chuyển đổi kiến trúc SpeedyCart sang Event-Driven Architecture (EDA) là một quyết định chiến lược cực kỳ chính xác. Bài toán phân phối OrderCompletedEvent (Sự kiện Hoàn tất Đơn hàng) đến nhiều consumer (Email, Điểm thưởng, Kho) là một kịch bản kinh điển của mô hình **Pub/Sub (Publish/Subscribe)**.  
Với tư cách là System Designer, tôi xin phân tích và so sánh 2 "ông lớn" trong thế giới Message Broker hiện nay là **Apache Kafka** và **RabbitMQ** để đội ngũ kỹ thuật có cái nhìn khách quan nhất.

### **1\. Bảng So Sánh Chi Tiết: Kafka vs RabbitMQ**

Dưới đây là bảng đánh giá dựa trên 3 tiêu chí trọng yếu nhất đối với hệ thống e-commerce SpeedyCart:

| Tiêu chí | Apache Kafka | RabbitMQ |
| ----- | ----- | ----- |
| **Hiệu năng (Throughput)** | **Cực kỳ cao (Hàng triệu messages/giây).**  Sử dụng cơ chế Sequential Disk I/O và Zero Copy, tối ưu hóa việc ghi tuần tự xuống đĩa cứng, giúp đạt hiệu năng nghẽn mạng (network-bound) thay vì nghẽn đĩa. | **Cao (Hàng chục ngàn messages/giây).**  Đủ đáp ứng cho hầu hết các hệ thống thông thường. Tuy nhiên, hiệu năng sẽ giảm đáng kể nếu bật chế độ lưu trữ tin nhắn (Persistence) và xác nhận (ACK). |
| **Khả năng mở rộng (Scalability)** | **Scale-out (Ngang) xuất sắc.**  Kiến trúc sinh ra cho phân tán. Mở rộng dễ dàng bằng cách thêm Node vào Cluster và tăng số lượng Partitions. Hỗ trợ hàng ngàn consumer song song. | **Giới hạn ở Scale-up (Dọc) là chủ yếu.**  Hỗ trợ Cluster nhưng kiến trúc phức tạp hơn khi scale ngang. Dữ liệu mặc định nằm trên 1 node trừ khi dùng Queue Mirroring (gây tốn băng thông nội bộ). |
| **Độ tin cậy (Reliability & Persistence)** | **Lưu trữ dài hạn (Event Sourcing).**  Lưu message dưới dạng Distributed Commit Log. Message **không bị xóa** sau khi đọc mà được giữ lại theo cấu hình (Retention policy: vài ngày hoặc vĩnh viễn). Cho phép Replay (đọc lại) dữ liệu cũ khi có sự cố hoặc cắm thêm service mới. | **Lưu trữ tạm thời (Transient).**  Kiến trúc "Smart broker, dumb consumer". Message mặc định nằm trên RAM và sẽ **bị xóa vĩnh viễn** ngay sau khi consumer gửi tín hiệu báo nhận thành công (ACK). Cấu hình lưu đĩa (Lazy Queues) có thể làm giảm hiệu suất. |

### **2\. Phân Tích Chuyên Sâu Theo Bài Toán SpeedyCart**

Việc chọn công cụ nào phụ thuộc vào "đặc điểm sinh học" của lượng traffic và kế hoạch tương lai của SpeedyCart.

#### **Kịch bản 1: Chọn RabbitMQ nếu...**

* **Tính chất:** SpeedyCart cần một hệ thống định tuyến (Routing) phức tạp. Ví dụ: OrderCompletedEvent của Khách VIP phải đi vào hàng đợi ưu tiên, của Khách Thường đi vào hàng đợi chậm hơn. RabbitMQ làm điều này cực tốt thông qua các khái niệm Exchange (Direct, Topic, Fanout).  
* **Nhu cầu:** Hệ thống chỉ quan tâm đến trạng thái "Ngay bây giờ". Dịch vụ gửi Email hay cộng Điểm thưởng xử lý xong là thôi, không bao giờ cần đọc lại lịch sử đơn hàng từ Message Broker.  
* **Nguồn lực:** Đội ngũ muốn một giải pháp dễ cài đặt, dễ vận hành, có sẵn giao diện quản trị (Management UI) trực quan ngay từ đầu.

#### **Kịch bản 2: Chọn Apache Kafka nếu...**

* **Tính chất:** SpeedyCart thường xuyên có các chiến dịch Flash Sale (Ví dụ: 11/11, Black Friday) đẩy lượng đơn hàng lên mức hàng trăm nghìn đơn mỗi phút. Kafka sẽ là một "bộ đệm" (Shock absorber) hoàn hảo để các service phía sau (như Inventory) không bị sập vì quá tải.  
* **Nhu cầu Replay Data:** Đây là **điểm ăn tiền nhất** của Kafka. Giả sử 6 tháng sau, SpeedyCart ra mắt thêm dịch vụ FraudDetectionService (Phát hiện gian lận) sử dụng Machine Learning. Dịch vụ này cần đọc lại toàn bộ OrderCompletedEvent của 6 tháng qua để train model. Với Kafka, bạn chỉ cần reset offset và cho nó đọc lại từ đầu. RabbitMQ không làm được điều này (vì đọc xong là xóa).  
* **Microservices & Event Sourcing:** Nếu SpeedyCart hướng tới việc lưu trữ Source of Truth (Nguồn chân lý) trên các chuỗi sự kiện.

### **3\. Khuyến Nghị Từ System Designer**

Đối với mô hình kiến trúc của một hệ thống e-commerce chịu tải cao như SpeedyCart đang hướng tới:  
**Tôi đề xuất lựa chọn Apache Kafka.**  
Lý do: Bài toán OrderCompletedEvent phân phối tới nhiều Service (Email, Loyalty, Inventory) là dạng Fan-out đơn thuần, không đòi hỏi Routing quá phức tạp. Tuy nhiên, giá trị lịch sử của một đơn hàng là rất lớn. Việc giữ lại log sự kiện để phục hồi hệ thống khi có lỗi (Ví dụ service Cộng điểm bị sập 2 tiếng, sau khi bật lại cần đọc tiếp các đơn hàng bị lỡ), cũng như khả năng chống chịu bão traffic mùa sale, làm cho Kafka trở thành sự đầu tư bền vững và đúng đắn nhất cho môi trường Production.

"Dựa trên thiết kế kiến trúc dùng Kafka ở trên, hãy xử lý kịch bản sự cố sau: 'Nếu dịch vụ gửi Email bị sập nguồn trong 3 tiếng, tin nhắn trên Broker có bị mất không?'. Đồng thời, khi Email Service sống lại và tiêu thụ dồn dập các message cũ, làm thế nào để đảm bảo tính Idempotency (chỉ gửi 1 email cho 1 đơn hàng, không gửi trùng lặp)? Hãy đề xuất chi tiết luồng giải pháp sử dụng Redis làm Idempotency Key Store để giải quyết vấn đề này." 

Chào bạn, kịch bản bạn đưa ra là một bài toán thực tế cực kỳ phổ biến và đánh đúng vào những rủi ro cốt lõi của hệ thống phân tán (Distributed Systems). Việc giải quyết bài toán này phân biệt một hệ thống "chạy được" và một hệ thống "sẵn sàng cho Production".  
Dưới đây là giải pháp thiết kế chi tiết để xử lý kịch bản này.

### **1\. Giải đáp: Tin nhắn có bị mất khi Email Service sập 3 tiếng không?**

**Câu trả lời khẳng định là: KHÔNG MẤT.**  
**Cơ chế hoạt động của Kafka trong tình huống này:**

* **Persistence (Lưu trữ bền vững):** Khác với RabbitMQ (mặc định xóa tin nhắn sau khi đọc), Kafka lưu trữ toàn bộ message dưới dạng Log File trên ổ cứng (Disk-based Commit Log).  
* **Retention Policy (Chính sách giữ lại):** Trừ khi bạn cấu hình xóa tin nhắn ngay lập tức (điều không ai làm ở production), Kafka thường được cấu hình log.retention.hours tối thiểu là 168 giờ (7 ngày). Do đó, sự cố 3 tiếng không hề hấn gì.  
* **Consumer Offset:** Email Service được định danh bằng một Consumer Group ID. Kafka lưu lại "đánh dấu trang" (Offset) cho biết Email Service đã đọc đến tin nhắn số mấy. Khi Service sập, Offset này đứng im.  
* **Quá trình phục hồi:** Khi Email Service khởi động lại, nó sẽ kết nối vào Kafka, hỏi "Tôi đang đọc đến đâu rồi?", Kafka trả về Offset cũ, và Email Service bắt đầu đọc dồn dập (Catch-up) toàn bộ các tin nhắn sinh ra trong 3 tiếng qua.

### **2\. Vấn đề Duplicate & Tính tất yếu của Idempotency (Tính lũy đẳng)**

Khi Email Service thức dậy và xử lý hàng chục ngàn tin nhắn tồn đọng, rủi ro gửi email trùng lặp là rất cao. Tại sao?

* **Cơ chế At-least-once (Ít nhất một lần):** Đây là cấu hình mặc định và an toàn nhất của Kafka.  
* **Kịch bản lỗi:** Email Service đọc message → Gọi API gửi Email cho khách thành công → Nhưng chưa kịp gửi lệnh commit offset lên Kafka thì... lại bị crash (do hết RAM, hoặc deploy version mới). Khi khởi động lại, nó sẽ đọc lại chính message đó → Khách hàng nhận được 2 email giống hệt nhau.

Để giải quyết, ta không thể tin tưởng 100% vào Offset của Kafka. Ta cần một **"Nguồn chân lý thứ 2" (Source of Truth)** để kiểm chứng ở cấp độ nghiệp vụ (Business level) xem đơn hàng này đã được gửi email hay chưa. Đó là lúc Redis phát huy tác dụng.

### **3\. Đề xuất Kiến trúc Idempotency với Redis**

Chúng ta sẽ sử dụng Redis làm Idempotency Key Store vì thao tác Read/Write trên RAM của Redis tính bằng sub-millisecond, hoàn toàn chịu được tần suất tiêu thụ dồn dập của Kafka.

#### **Bước 3.1. Xác định Idempotency Key**

Key này phải đảm bảo tính duy nhất cho hành động.

* **Format:** email\_notification:order:{orderId} (Ví dụ: email\_notification:order:ORD-999222)

#### **Bước 3.2. Thiết kế các Trạng thái (State) trong Redis**

Chỉ dùng true/false là không đủ an toàn. Ta cần 2 trạng thái:

* PROCESSING: Đang trong quá trình gửi (Lock).  
* COMPLETED: Đã gửi thành công.

#### **Bước 3.3. Luồng thực thi chi tiết (Workflow)**

Khi Kafka Consumer nhận được một OrderCompletedEvent(orderId):  
**Check & Lock (Atomic Operation):**  
Gửi lệnh lên Redis kết hợp SETNX (Set if Not eXists) và đặt luôn thời gian hết hạn (TTL) để tránh kẹt trạng thái:

* SET email\_notification:order:ORD-123 "PROCESSING" NX EX 600 (Khóa trong 10 phút).  
  * **Nếu Redis trả về** 1 **(OK):** Key chưa tồn tại, hệ thống cấp quyền cho thread này xử lý. Tiếp tục sang Bước 2\.  
  * **Nếu Redis trả về** 0 **(False):** Key đã tồn tại. Ta đọc giá trị của Key:  
    * Nếu value \= COMPLETED: Tin nhắn này là đồ cũ (Duplicate). Bỏ qua (Skip), lập tức commit offset cho Kafka để qua bài mới.  
    * Nếu value \= PROCESSING: Một thread/pod khác đang cố gửi email này. Drop message này hoặc đẩy vào DLQ (Dead Letter Queue) để check lại sau.

**Thực thi nghiệp vụ (Send Email):**

* Gọi API của Provider (SendGrid, Amazon SES) để gửi email.  
  * Lưu ý: Quá trình này có thể mất 1-2 giây.

**Cập nhật trạng thái (Update to Completed):**  
Nếu API gửi email trả về thành công (HTTP 200), lập tức ghi đè Redis:

* SET email\_notification:order:ORD-123 "COMPLETED" EX 2592000 (Giữ trạng thái này trong 30 ngày để chặn duplicate dài hạn).

**Commit Kafka:**

* Xác nhận với Kafka: "Tôi đã xử lý xong message này, hãy tăng Offset".

**Xử lý Ngoại lệ (Rollback):**

* Nếu API SendGrid báo lỗi 5xx (sập) hoặc Timeout, ta làm gì?  
  * Lập tức xóa key trong Redis: DEL email\_notification:order:ORD-123  
  * Bắn lỗi ra (Throw Exception) để Kafka Consumer không commit offset. Lần tới chạy lại, vì Key trong Redis đã bị xóa, nó sẽ được phép gửi lại từ đầu (Retry an toàn).

### **4\. Tóm lược Lợi ích của Thiết kế này**

* **An toàn tuyệt đối (No Duplicate):** Thao tác SET ... NX của Redis là một thao tác đơn nguyên (Atomic) chạy trên môi trường Single-thread. Cho dù 10 instance của Email Service cùng đọc được 1 message và thi nhau phi vào Redis, chỉ có duy nhất 1 instance nhận được quyền OK. 9 instance kia sẽ bị dội ra.  
* **Không làm chậm luồng tiêu thụ:** Tốc độ kiểm tra trên Redis rất nhanh, không làm giảm Throughput chung của cụm Kafka.  
* **Tự phục hồi (Self-healing):** Nếu Service crash ngay lúc đang ở trạng thái PROCESSING, TTL 10 phút của Redis sẽ tự động xóa khóa. Vài phút sau Kafka nhả lại message, hệ thống có thể xử lý lại mà không bị kẹt vĩnh viễn (Deadlock).

"Hãy đóng vai là Senior Java Developer. Áp dụng kỹ thuật Chain-of-Thought (suy nghĩ và giải thích từng bước logic), hãy viết mã nguồn Java Spring Boot cho Kafka Consumer có tên OrderEventListener để xử lý việc gửi email.  
Ràng buộc kỹ thuật:  
Dùng @KafkaListener để lắng nghe event.  
Sử dụng RedisTemplate để check Idempotency (kiểm tra event ID đã xử lý chưa) trước khi gọi Email Service.  
Nếu gặp lỗi kết nối với Mail Server, cấu hình cơ chế tự động Retry tối đa 3 lần. Nếu vẫn thất bại, đẩy message vào Dead Letter Queue (DLQ).  
Ghi log đầy đủ các bước bằng @Slf4j."   
Chào bạn, với tư cách là một Senior Java Developer, tôi sẽ hướng dẫn bạn triển khai module này. Để viết một Kafka Consumer đạt chuẩn Production, chúng ta không chỉ viết code để "chạy được", mà phải xử lý triệt để các góc chết (edge cases) như: Duplicate message, Race condition (cạnh tranh luồng), và Xử lý lỗi phân tán.  
Dưới đây là **Chain-of-Thought (Suy luận từng bước)** để thiết kế class OrderEventListener:

### **Tư duy thiết kế (Chain-of-Thought)**

* **Bước 1: Giải quyết bài toán Idempotency (Lũy đẳng)**  
  * Logic: Khi Kafka đẩy một OrderCompletedEvent xuống, việc đầu tiên KHÔNG PHẢI là gửi email, mà là hỏi Redis: "Tôi đã xử lý hoặc đang xử lý đơn hàng này chưa?".  
  * Công cụ: Sử dụng redisTemplate.opsForValue().setIfAbsent() (tương đương lệnh SETNX trong Redis). Đây là một thao tác Atomic (đơn nguyên), đảm bảo dù có 10 server cùng đọc 1 message, chỉ có 1 server lấy được "Khóa" (Lock).  
  * Quản lý vòng đời khóa: Nếu lấy khóa thành công → Gửi email → Cập nhật trạng thái thành COMPLETED. Nếu gặp lỗi sập mạng lúc gửi email → Bắt buộc phải **xóa khóa (Release Lock)** để lần Retry sau còn vào được.  
* **Bước 2: Xử lý Retry an toàn (Non-blocking Retry)**  
  * Logic: Nếu dùng vòng lặp while/for hoặc Thread.sleep() trong Consumer để retry, ta sẽ vô tình khóa (block) toàn bộ luồng đọc của Kafka, làm nghẽn các message khác.  
  * Công cụ (Senior level): Trong Spring Kafka hiện đại (từ v2.7+), chúng ta sử dụng annotation @RetryableTopic. Spring sẽ tự động tạo ra các topic phụ (Retry Topics) để dời các message bị lỗi sang đó chờ xử lý lại, giúp luồng chính (Main Topic) không bao giờ bị nghẽn. Ta cấu hình attempts \= "3".  
* **Bước 3: Định tuyến Dead Letter Queue (DLQ)**  
  * Logic: Nếu sau 3 lần vẫn lỗi (ví dụ: Mail Server bảo trì toàn hệ thống), ta không thể retry mãi vì sẽ gây tốn tài nguyên. Message đó phải được vứt vào một sọt rác có kiểm soát gọi là DLQ để đội ngũ vận hành (Ops) kiểm tra lại bằng tay sau.  
  * Công cụ: Kết hợp với @RetryableTopic, ta định nghĩa một phương thức gắn @DltHandler để bắt các message kiệt sức này.

### **Mã nguồn Production-Ready**

Dưới đây là class OrderEventListener hoàn chỉnh dựa trên luồng tư duy trên:

Java  
import lombok.RequiredArgsConstructor;  
import lombok.extern.slf4j.Slf4j;  
import org.springframework.data.redis.core.RedisTemplate;  
import org.springframework.kafka.annotation.DltHandler;  
import org.springframework.kafka.annotation.KafkaListener;  
import org.springframework.kafka.annotation.RetryableTopic;  
import org.springframework.kafka.retrytopic.DltStrategy;  
import org.springframework.kafka.support.KafkaHeaders;  
import org.springframework.messaging.handler.annotation.Header;  
import org.springframework.retry.annotation.Backoff;  
import org.springframework.stereotype.Component;

import java.time.Duration;

@Slf4j  
@Component  
@RequiredArgsConstructor  
public class OrderEventListener {

    private final RedisTemplate\<String, String\> redisTemplate;  
    private final EmailService emailService; // Giả định service này gọi API SendGrid/Mailgun

    // Các hằng số quản lý trạng thái và Key  
    private static final String REDIS\_KEY\_PREFIX \= "email\_notification:order:";  
    private static final String STATUS\_PROCESSING \= "PROCESSING";  
    private static final String STATUS\_COMPLETED \= "COMPLETED";

    /\*\*  
     \* @RetryableTopic: Cấu hình cơ chế Non-blocking Retry của Spring Kafka.  
     \* \- attempts \= 3: Thử tối đa 3 lần (1 lần chạy đầu \+ 2 lần retry).  
     \* \- backoff: Lần retry sau cách lần trước 2 giây, hệ số nhân 2.0 (2s \-\> 4s).  
     \* \- dltStrategy: Chuyển thẳng xuống DLT (DLQ) nếu cạn kiệt số lần retry.  
     \* \- include: Chỉ retry với các lỗi hệ thống/network (MailServerException).   
     \* Không retry với lỗi nghiệp vụ (ví dụ sai format email).  
     \*/  
    @RetryableTopic(  
            attempts \= "3",  
            backoff \= @Backoff(delay \= 2000, multiplier \= 2.0),  
            dltStrategy \= DltStrategy.FAIL\_ON\_ERROR,  
            include \= {MailServerConnectionException.class}  
    )  
    @KafkaListener(topics \= "order-completed-topic", groupId \= "email-service-group")  
    public void processOrderCompletedEvent(OrderCompletedEvent event) {  
        log.info("Nhận sự kiện OrderCompleted cho Đơn hàng: {}", event.getOrderId());

        String redisKey \= REDIS\_KEY\_PREFIX \+ event.getOrderId();

        // 1\. Kiểm tra Idempotency bằng SETNX với TTL 10 phút để tránh Deadlock  
        Boolean isAcquired \= redisTemplate.opsForValue()  
                .setIfAbsent(redisKey, STATUS\_PROCESSING, Duration.ofMinutes(10));

        if (Boolean.FALSE.equals(isAcquired)) {  
            // Lấy trạng thái hiện tại trong Redis  
            String currentStatus \= redisTemplate.opsForValue().get(redisKey);  
            if (STATUS\_COMPLETED.equals(currentStatus)) {  
                log.info("BỎ QUA: Đơn hàng {} đã được gửi email (Duplicate Event).", event.getOrderId());  
                return; // Xử lý xong, báo Kafka commit offset.  
            } else {  
                // Trạng thái đang là PROCESSING \-\> Một pod/thread khác đang xử lý dở dang.  
                log.warn("CẢNH BÁO: Đơn hàng {} đang được xử lý bởi một tiến trình khác.", event.getOrderId());  
                // Ném exception để nhường quyền quyết định cho Retry Mechanism của Kafka  
                throw new ConcurrentProcessingException("Đang có luồng khác xử lý đơn hàng: " \+ event.getOrderId());  
            }  
        }

        // 2\. Bắt đầu xử lý nghiệp vụ (Đã nắm giữ Lock)  
        try {  
            log.info("Đã lock thành công. Đang gọi Email Service cho đơn hàng: {}", event.getOrderId());  
              
            // Gọi service bên thứ 3 (Có thể ném ra MailServerConnectionException)  
            emailService.sendOrderConfirmation(event.getEmail(), event.getOrderId());

            // 3\. Cập nhật trạng thái thành CÔNG THÀNH để chặn duplicate vĩnh viễn (TTL 30 ngày)  
            redisTemplate.opsForValue().set(redisKey, STATUS\_COMPLETED, Duration.ofDays(30));  
            log.info("Hoàn tất gửi email cho đơn hàng: {}", event.getOrderId());

        } catch (MailServerConnectionException ex) {  
            log.error("Lỗi kết nối Mail Server khi xử lý đơn {}. Giải phóng Redis Lock để Retry...", event.getOrderId());  
            // QUAN TRỌNG: Xóa Lock để cơ chế Retry có thể chui lọt qua vòng Idempotency ở lần chạy tiếp theo  
            redisTemplate.delete(redisKey);  
              
            // Ném exception ra ngoài để @RetryableTopic bắt được và đưa vào Retry Topic  
            throw ex;  
        } catch (Exception ex) {  
            log.error("Lỗi hệ thống không xác định với đơn {}: {}", event.getOrderId(), ex.getMessage());  
            redisTemplate.delete(redisKey);  
            throw ex;  
        }  
    }

    /\*\*  
     \* DltHandler: Bộ xử lý cuối cùng (Dead Letter Queue) khi đã retry 3 lần mà vẫn thất bại.  
     \*/  
    @DltHandler  
    public void handleDeadLetterQueue(OrderCompletedEvent event,   
                                      @Header(KafkaHeaders.EXCEPTION\_MESSAGE) String errorMessage) {  
        log.error("🔥🔥🔥 THẢM HỌA (DLQ): Đã thử gửi email 3 lần cho đơn hàng {} nhưng VẪN THẤT BẠI.", event.getOrderId());  
        log.error("Nguyên nhân lỗi cuối cùng: {}", errorMessage);  
          
        // Tại đây, bạn có thể lưu message vào bảng SQL "failed\_events" để làm báo cáo,  
        // hoặc bắn alert lên Slack/Telegram cho đội Dev/Ops can thiệp bằng tay.  
    }  
}

### **Điểm nhấn chuẩn Senior:**

* **Quản lý Lock an toàn (Unlock on Error):** Nếu hệ thống mail chết, ta chủ động redisTemplate.delete(redisKey) trong khối catch. Nếu quên bước này, lần retry kế tiếp sẽ bị vướng ở khối kiểm tra Idempotency (vì key vẫn ở trạng thái PROCESSING), dẫn đến retry thất bại mặc dù Mail Server có thể đã sống lại.  
* **Loại trừ lỗi nghiệp vụ (Filter Retry):** Thuộc tính include \= {MailServerConnectionException.class} rất quan trọng. Ta chỉ retry nếu lỗi do mạng. Nếu khách hàng nhập sai định dạng email (NullPointerException, InvalidEmailFormatException), ta ném thẳng xuống DLQ luôn chứ không retry 3 lần làm gì cho tốn tài nguyên.

