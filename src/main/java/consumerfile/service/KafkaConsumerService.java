package consumerfile.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import consumerfile.enitty.ConsumeEntity;
import consumerfile.repo.FileEventRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.simp.SimpMessagingTemplate;
import org.springframework.stereotype.Service;

import java.util.Optional;

@Service
public class KafkaConsumerService {

    private static final Logger log = LoggerFactory.getLogger(KafkaConsumerService.class);

    @Autowired
    private FileEventRepository repository;

    @Autowired
    private SimpMessagingTemplate messagingTemplate;

    private final ObjectMapper objectMapper = new ObjectMapper();

    @KafkaListener(topics = "file-uploads-topic", groupId = "service2-group")
    public void consume(String message) {
        try {
            log.info("📥 Received message from Kafka");

            ConsumeEntity incoming = objectMapper.readValue(message, ConsumeEntity.class);
            ConsumeEntity entityToPush;

            if (incoming.getId() != null) {
                Optional<ConsumeEntity> existingOpt = repository.findById(incoming.getId());

                if (existingOpt.isPresent()) {
                    ConsumeEntity existing = existingOpt.get();

                    existing.setFileType(incoming.getFileType());
                    existing.setGcsUrl(incoming.getGcsUrl());

                    entityToPush = repository.save(existing);

                    log.info(" Updated entity in DB: ID={}, fileType={}", entityToPush.getId(), entityToPush.getFileType());
                    log.info(" WebSocket RELEASE: Sending update for ID {}", entityToPush.getId());

                    // Optional: log the full payload
                    System.out.println(objectMapper.writeValueAsString(entityToPush));

                    messagingTemplate.convertAndSend("/topic/fileStatus", entityToPush);
                    return;
                }
            }


            incoming.setId(null);
            entityToPush = repository.save(incoming);

            log.info(" Saved new entity in DB: ID={}, fileType={}", entityToPush.getId(), entityToPush.getFileType());
            log.info("WebSocket RELEASE: Sending NEW entity update with ID {}", entityToPush.getId());

            // Optional: log the full payload
            System.out.println(objectMapper.writeValueAsString(entityToPush));

            messagingTemplate.convertAndSend("/topic/fileStatus", entityToPush);

        } catch (Exception e) {
            log.error(" Error during Kafka message processing and WebSocket push", e);
        }
    }
}
