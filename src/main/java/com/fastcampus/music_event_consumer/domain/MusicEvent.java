package com.fastcampus.music_event_consumer.domain;

public record MusicEvent (
    Integer musicEventId,
    MusicEventType musicEventType,

    Music music
) {

}
