package com.example.backpressure;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.function.IntFunction;

/** Fake source that serves a fixed number of generated records. */
public final class InMemoryRecordSource implements RecordSource {

    private final List<SourceRecord> records;
    private int position;

    public InMemoryRecordSource(List<SourceRecord> records) {
        this.records = List.copyOf(records);
    }

    /** Generates {@code count} records using {@code generator(i)}. */
    public static InMemoryRecordSource generate(int count, IntFunction<SourceRecord> generator) {
        List<SourceRecord> list = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            list.add(generator.apply(i));
        }
        return new InMemoryRecordSource(list);
    }

    /** Generates {@code count} records keyed "key-i" with value "value-i". */
    public static InMemoryRecordSource ofSize(int count) {
        return generate(count, i -> new SourceRecord("key-" + i, "value-" + i));
    }

    @Override
    public synchronized List<SourceRecord> nextBatch(int maxRecords) {
        if (position >= records.size()) {
            return Collections.emptyList();
        }
        int end = Math.min(records.size(), position + maxRecords);
        List<SourceRecord> batch = records.subList(position, end);
        position = end;
        return batch;
    }

    public synchronized int remaining() {
        return records.size() - position;
    }
}
