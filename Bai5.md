BÀI 5: THIẾT KẾ HỆ THỐNG HƯỚNG SỰ KIỆN VÀ XỬ LÝ ĐƠN HÀNG (EVENT-DRIVEN ARCHITECTURE)

1. Ý đồ thiết kế quy trình 3 bước

Hệ thống SpeedyCart cần xử lý các tác vụ phụ sau khi đơn hàng hoàn tất:

Gửi Email xác nhận.
Cộng điểm thành viên.
Thông báo kho hàng đóng gói.

Để API phản hồi nhanh và các dịch vụ hoạt động độc lập, kiến trúc Event-Driven sử dụng Message Broker là phù hợp.

Quy trình 3 bước:

Bước 1: So sánh Kafka và RabbitMQ để lựa chọn Broker phù hợp.
Bước 2: Phân tích tình huống sự cố và thiết kế cơ chế chống gửi email trùng lặp bằng Redis.
Bước 3: Sinh mã nguồn Kafka Consumer hoàn chỉnh với Retry, DLQ, Redis Idempotency và Logging.
BƯỚC 1 - OPTIONS & TRADE-OFFS
Prompt
Hãy đóng vai trò System Architect.

Tôi đang xây dựng hệ thống thương mại điện tử SpeedyCart theo kiến trúc Event-Driven.

Khi đơn hàng hoàn tất sẽ phát sinh OrderCompletedEvent.

Các dịch vụ tiêu thụ gồm:

- Email Service
- Loyalty Service
- Warehouse Service

Hãy:

1. Đề xuất 2 Message Broker:
   - Apache Kafka
   - RabbitMQ

2. Giải thích nguyên lý hoạt động của từng giải pháp.

3. Lập bảng so sánh:
   - Hiệu năng
   - Throughput
   - Scalability
   - Reliability
   - Message Ordering
   - Độ phức tạp vận hành

4. Đề xuất giải pháp phù hợp cho hệ thống thương mại điện tử quy mô lớn.

Trình bày bằng tiếng Việt.
Log Chat (AI Response)
Apache Kafka

Ưu điểm:

- Throughput rất cao.
- Lưu trữ message lâu dài.
- Hỗ trợ replay event.
- Phù hợp Event Streaming.

Nhược điểm:

- Vận hành phức tạp hơn.

---

RabbitMQ

Ưu điểm:

- Dễ triển khai.
- Routing linh hoạt.
- Hỗ trợ nhiều kiểu Queue.

Nhược điểm:

- Throughput thấp hơn Kafka.
  Bảng so sánh
  Tiêu chí Kafka RabbitMQ
  Throughput Rất cao Cao
  Scalability Rất tốt Tốt
  Reliability Cao Cao
  Replay Event Có Hạn chế
  Ordering Theo Partition Theo Queue
  Vận hành Phức tạp Đơn giản
  Khuyến nghị:

Nếu hệ thống SpeedyCart xử lý lượng đơn hàng lớn:

=> Apache Kafka là lựa chọn phù hợp hơn.
BƯỚC 2 - WHAT-IF SCENARIO
Prompt
Hãy đóng vai trò Distributed System Architect.

Giả sử Email Service bị sập hoàn toàn trong 3 giờ.

Hãy phân tích:

1. Message trên Kafka có bị mất không?

2. Khi Email Service hoạt động trở lại:
   - Làm sao để tiếp tục xử lý các event chưa xử lý?

3. Làm sao để đảm bảo:
   - Mỗi đơn hàng chỉ gửi đúng 1 email?
   - Không gửi email trùng lặp?

4. Đề xuất giải pháp sử dụng Redis làm
   Idempotency Key Store.

5. Mô tả luồng xử lý hoàn chỉnh.
   Log Chat (AI Response)
   Nếu Email Service bị sập:

Kafka vẫn giữ message trong Topic.

Message không bị mất vì Kafka lưu trữ bền vững trên đĩa.

---

Khi Email Service hoạt động lại:

Consumer tiếp tục đọc từ Offset cũ.

Các message chưa xử lý vẫn còn tồn tại.
Giải pháp chống gửi trùng Email
Redis Key:

email:event:{eventId}

Ví dụ:

email:event:ORD-10001

---

Quy trình:

Bước 1:
Nhận event.

Bước 2:
Kiểm tra Redis.

Nếu key tồn tại:
=> Bỏ qua.

Nếu key chưa tồn tại:
=> Tiếp tục gửi email.

Bước 3:
Gửi email thành công.

Bước 4:
Lưu eventId vào Redis.

=> Đảm bảo Idempotency.
Kiến trúc
Kafka Topic
|
Email Consumer
|
Redis Idempotency Store
|
Mail Server
BƯỚC 3 - CODE GENERATION WITH COT
Prompt
Hãy đóng vai trò Senior Java Developer.

Đừng viết code ngay.

Hãy suy luận từng bước:

1. Phân tích cách Kafka Consumer nhận event.

2. Phân tích cơ chế Idempotency bằng Redis.

3. Giải thích cách kiểm tra event đã xử lý hay chưa.

4. Phân tích Retry khi Mail Server lỗi.

5. Giải thích Dead Letter Queue hoạt động thế nào.

Sau đó sinh mã nguồn Java Spring Boot:

Yêu cầu:

- Spring Boot 3
- Java 17
- @KafkaListener
- RedisTemplate
- @Slf4j
- Retry tối đa 3 lần
- Sau 3 lần lỗi chuyển sang DLQ
- Chống xử lý trùng lặp bằng Redis
- Code sạch và dễ bảo trì
  Log Chat (AI Response)
  Phân tích

1. Kafka Consumer nhận OrderCompletedEvent.

2. Kiểm tra Redis:

event:{eventId}

Nếu tồn tại:
=> Event đã xử lý.

Nếu chưa tồn tại:
=> Tiếp tục xử lý.

3.  Gọi Email Service.

4.  Nếu lỗi:
    Retry 3 lần.

5.  Nếu vẫn lỗi:
    Đẩy event sang Dead Letter Topic.

6.  Ghi nhận eventId vào Redis sau khi gửi email thành công.
    Kafka Consumer
    @Service
    @RequiredArgsConstructor
    @Slf4j
    public class OrderEventListener {

        private final RedisTemplate<String, String> redisTemplate;

        private final EmailService emailService;

        @KafkaListener(
                topics = "order-completed",
                groupId = "email-group")
        public void consume(
                OrderCompletedEvent event) {

            String key =
                    "email:event:"
                            + event.getEventId();

            if (Boolean.TRUE.equals(
                    redisTemplate.hasKey(key))) {

                log.info(
                        "Event {} already processed",
                        event.getEventId());

                return;
            }

            try {

                emailService.sendEmail(event);

                redisTemplate.opsForValue()
                        .set(
                                key,
                                "PROCESSED");

                log.info(
                        "Email sent successfully for {}",
                        event.getOrderId());

            } catch (Exception ex) {

                log.error(
                        "Failed to process event {}",
                        event.getEventId(),
                        ex);

                throw ex;
            }
        }

    }
    Kafka Retry & DLQ Configuration
    @Configuration
    public class KafkaRetryConfig {

        @Bean
        public DefaultErrorHandler errorHandler(
                KafkaTemplate<Object, Object> kafkaTemplate) {

            DeadLetterPublishingRecoverer recoverer =
                    new DeadLetterPublishingRecoverer(
                            kafkaTemplate);

            FixedBackOff backOff =
                    new FixedBackOff(
                            1000L,
                            3);

            return new DefaultErrorHandler(
                    recoverer,
                    backOff);
        }

    }
    Email Service
    @Service
    @Slf4j
    public class EmailService {

        public void sendEmail(
                OrderCompletedEvent event) {

            log.info(
                    "Sending email for order {}",
                    event.getOrderId());

            // Call Mail Server
        }

    }
    Luồng hoạt động cuối cùng
    Order Service
    |
    Publish OrderCompletedEvent
    |
    Kafka Topic
    |
    OrderEventListener
    |
    Redis Idempotency Check
    |
    Email Service
    |
    Success -> Save EventId
    |
    Failure -> Retry 3 lần
    |
    DLQ Topic
