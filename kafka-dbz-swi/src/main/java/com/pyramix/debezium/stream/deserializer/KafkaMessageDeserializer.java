package com.pyramix.debezium.stream.deserializer;

import org.springframework.kafka.support.serializer.JacksonJsonSerde;

import com.pyramix.debezium.stream.dto.DbzEvent;

public class KafkaMessageDeserializer extends JacksonJsonSerde<DbzEvent> {

}
