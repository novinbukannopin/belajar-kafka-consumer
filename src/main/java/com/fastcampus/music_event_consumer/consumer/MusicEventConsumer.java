package com.fastcampus.music_event_consumer.consumer;

import com.fastcampus.music_event_consumer.domain.MusicEvent;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
@Slf4j
public class MusicEventConsumer {

    @Autowired
    private ObjectMapper om;

    @KafkaListener(topics = "music-events")
    private void onMessage(ConsumerRecord<String, String> cr) throws JsonProcessingException {
        processMusicEvent(cr);
    }

    private void processMusicEvent(ConsumerRecord<String, String> cr) throws JsonProcessingException {
        MusicEvent me = om.readValue(cr.value(), MusicEvent.class);
        log.info("Received message: {}", me);

        switch (me.musicEventType()){
            case CREATE -> handleCreateEvent(me);
            case UPDATE -> handleUpdateEvent(me);
            default -> log.warn("Unknown event type: {}", me.musicEventType());
        }
    }

    private void handleCreateEvent(MusicEvent me) {
        log.info("Handling CREATE event for music event ID: {}", me.musicEventId());
    }

    private void handleUpdateEvent(MusicEvent me) {
        log.info("Handling UPDATE event for music event ID: {}", me.musicEventId());
    }
}
