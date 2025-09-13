package org.example;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

public class CrptApi {

    // Jackson ObjectMapper для JSON сериализации
    private final ObjectMapper objectMapper;

    // HttpClient для выполнения HTTP-запросов
    private final HttpClient httpClient;

    // URL метода создания документа
    private final URI createDocumentUri;

    // Параметры ограничения запросов
    private final TimeUnit timeUnit;
    private final int requestLimit;

    // Механизмы синхронизации и управления лимитом
    private final ReentrantLock lock = new ReentrantLock(true);
    private final Condition canProceed = lock.newCondition();

    private int requestCount = 0;
    private long windowStartMillis;

    // Конструктор: инициализация
    public CrptApi(TimeUnit timeUnit, int requestLimit, String createDocumentUrl) {
        this.objectMapper = new ObjectMapper()
                .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS); // чтобы даты шли в читаемом формате yyyy-MM-dd

        this.httpClient = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(10))
                .build();

        this.createDocumentUri = URI.create(createDocumentUrl);
        this.timeUnit = timeUnit;
        this.requestLimit = requestLimit;
        this.windowStartMillis = System.currentTimeMillis();
    }

    // Внутренний класс модели документа для LP_INTRODUCE_GOODS
    public static class IntroduceGoodsDocument {
        public String participantInn;
        public String doc_id;
        public String doc_status;
        public String doc_type;
        public String owner_inn;
        public String participant_inn;
        public String producer_inn;
        public String production_date;
        public String production_type;
        public Product[] products;

        public static class Product {
            public String certificate_document;
            public String certificate_document_date;
            public String certificate_document_number;
            public String owner_inn;
            public String producer_inn;
            public String production_date;
            public String tnved_code;
            public String uit_code;
            public String uitu_code;
        }
    }

    // Внутренний класс для тела запроса API
    private static class RequestBody {
        public String document_format;
        public String product_document;
        public String product_group;
        public String signature;
        public String type;
    }

    /**
     * Создание документа ввода товара в оборот.
     * Блокирует и ждёт, если превышен лимит запросов.
     * @param document объект документа
     * @param signature открепленная подпись base64
     * @param productGroup товарная группа, например "milk"
     * @return JSON ответ API
     * @throws Exception ошибки HTTP или сериализации
     */
    public String createIntroduceGoodsDocument(IntroduceGoodsDocument document, String signature, String productGroup) throws Exception {
        // Получаем разрешение на выполнение запроса с учетом лимита
        acquirePermit();

        try {
            // сериализуем документ в JSON строку
            String jsonDocument = objectMapper.writeValueAsString(document);

            // кодируем JSON документа в base64 для API
            String encodedDoc = Base64.getEncoder().encodeToString(jsonDocument.getBytes(StandardCharsets.UTF_8));

            // Формируем тело запроса
            RequestBody body = new RequestBody();
            body.document_format = "MANUAL";
            body.product_document = encodedDoc;
            body.product_group = productGroup;
            body.signature = signature;
            body.type = "LP_INTRODUCE_GOODS";

            // Сериализуем тело запроса в JSON
            String requestBody = objectMapper.writeValueAsString(body);

            // Формируем запрос с учетом параметра pg
            URI uriWithParam = URI.create(createDocumentUri.toString() + "?pg=" + productGroup);

            HttpRequest request = HttpRequest.newBuilder()
                    .uri(uriWithParam)
                    .timeout(Duration.ofSeconds(30))
                    .header("Content-Type", "application/json")
                    // Не забудьте добавить заголовок авторизации, если нужно
                    // .header("Authorization", "Bearer " + token)
                    .POST(HttpRequest.BodyPublishers.ofString(requestBody))
                    .build();

            // Отправляем запрос и получаем ответ
            HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());

            // Возвращаем тело ответа API
            return response.body();
        } finally {
            // Потенциально можно добавить логику освобождения или контроля, но текущий лимит по времени сбрасывается по окну
        }
    }

    // Метод для контроля количества запросов и блокировки при превышении лимита
    private void acquirePermit() throws InterruptedException {
        lock.lock();
        try {
            long windowDurationMillis = timeUnit.toMillis(1);
            while (true) {
                long now = System.currentTimeMillis();

                // Если окно времени истекло - сбрасываем счётчик и открываем проход потокам
                if (now - windowStartMillis >= windowDurationMillis) {
                    requestCount = 0;
                    windowStartMillis = now;
                    canProceed.signalAll();
                }

                if (requestCount < requestLimit) {  // если лимит не достигнут
                    requestCount++;
                    break;
                } else {  // превышен лимит — ждем окончания окна
                    long waitTime = windowDurationMillis - (now - windowStartMillis);
                    if (waitTime > 0) {
                        canProceed.awaitNanos(TimeUnit.MILLISECONDS.toNanos(waitTime));
                    }
                }
            }
        } finally {
            lock.unlock();
        }
    }
}
