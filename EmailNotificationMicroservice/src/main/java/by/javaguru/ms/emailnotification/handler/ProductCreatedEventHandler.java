package by.javaguru.ms.emailnotification.handler;


import by.javaguru.ms.core.ProductCreatedEvent;
import by.javaguru.ms.emailnotification.exception.NonRetryableException;
import by.javaguru.ms.emailnotification.exception.RetryableException;
import by.javaguru.ms.emailnotification.persistance.entity.ProcessedEventEntity;
import by.javaguru.ms.emailnotification.persistance.repository.ProcessedEventRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.annotation.KafkaHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.client.HttpServerErrorException;
import org.springframework.web.client.ResourceAccessException;
import org.springframework.web.client.RestTemplate;

@Component
@KafkaListener(topics = "product-created-events-topic")
public class ProductCreatedEventHandler {
    private final Logger LOGGER = LoggerFactory.getLogger(ProductCreatedEventHandler.class);


    private RestTemplate restTemplate;
    private ProcessedEventRepository processedEventRepository;

    public ProductCreatedEventHandler(RestTemplate restTemplate, ProcessedEventRepository processedEventRepository) {
        this.restTemplate = restTemplate;
        this.processedEventRepository = processedEventRepository;
    }

    @KafkaHandler
    @Transactional
    public void handler(@Payload ProductCreatedEvent productCreatedEvent,
                        @Header("messageId") String messageId,
                        @Header(KafkaHeaders.RECEIVED_KEY) String messageKey) {

        ProcessedEventEntity entity = processedEventRepository.findByMessageId(messageId);

        if (entity != null) {
            LOGGER.info("Dublicate message id : {}", messageId);
            return;
        }

        String url = "http://localhost:8090/response/200";
        try {
            ResponseEntity<String> response = restTemplate.exchange(url, HttpMethod.GET, null, String.class);
            if (response.getStatusCode().value() == HttpStatus.OK.value()) {
                LOGGER.info("Received response: {} product: {}", response.getBody(), productCreatedEvent);
            }
        } catch (ResourceAccessException e) {
            //если моксервис лежит
            LOGGER.error(e.getMessage(), e);
            throw new RetryableException(e);
        } catch (HttpServerErrorException e) {
            //при гет запросе на /500
            LOGGER.error(e.getMessage(), e);
            throw new NonRetryableException(e);
        } catch (Exception e) {
            //любые другие exceptions
            LOGGER.error(e.getMessage(), e);
            throw new NonRetryableException(e);
        }

        try {
            processedEventRepository.save(new ProcessedEventEntity(messageId, productCreatedEvent.getProductId()));
        } catch (DataIntegrityViolationException e) {
            LOGGER.error(e.getMessage(), e);
            throw new NonRetryableException(e);
        }
    }

}
