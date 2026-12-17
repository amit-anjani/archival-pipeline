package com.example.backpressure;

/** A record read from an upstream source, to be published to Kafka. */
public record SourceRecord(String key, String value) {}
