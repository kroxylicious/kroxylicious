/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.kroxylicious.filter.validation.validators.topic;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.stream.Collectors;

import io.kroxylicious.filter.validation.validators.record.RecordValidator;
import io.kroxylicious.kafka.common.message.ProduceRequestData;
import io.kroxylicious.kafka.common.record.internal.BaseRecords;
import io.kroxylicious.kafka.common.record.internal.MemoryRecords;
import io.kroxylicious.kafka.common.record.internal.Record;
import io.kroxylicious.kafka.common.record.internal.RecordBatch;

class PerRecordTopicValidator implements TopicValidator {

    private final RecordValidator validator;

    PerRecordTopicValidator(RecordValidator validator) {
        if (validator == null) {
            throw new IllegalArgumentException("validator was null");
        }
        this.validator = validator;
    }

    @Override
    public CompletionStage<TopicValidationResult> validateTopicData(ProduceRequestData.TopicProduceData topicProduceData, String topicName) {
        CompletableFuture<PartitionValidationResult>[] result = topicProduceData.partitionData().stream().map(this::validateTopicPartition)
                .map(CompletionStage::toCompletableFuture)
                .toArray(CompletableFuture[]::new);
        return CompletableFuture.allOf(result).thenApply(unused -> {
            Map<Integer, PartitionValidationResult> collect = Arrays.stream(result).map(CompletableFuture::join)
                    .collect(Collectors.toMap(PartitionValidationResult::index, x -> x));
            return new PerPartitionTopicValidationResult(topicName, collect);
        });
    }

    private CompletionStage<PartitionValidationResult> validateTopicPartition(ProduceRequestData.PartitionProduceData partitionProduceData) {
        BaseRecords records = partitionProduceData.records();
        if (!(records instanceof MemoryRecords memoryRecords)) {
            return CompletableFuture.completedFuture(new PartitionValidationResult(partitionProduceData.index(), List.of()));
        }
        CompletableFuture<List<RecordValidationFailure>> result = CompletableFuture.completedFuture(List.of());
        for (RecordBatch batch : memoryRecords.batches()) {
            int recordIndex = 0;
            List<RecordValidationFailure> batchFailures = new ArrayList<>();
            for (Record record : batch) {
                int finalRecordIndex = recordIndex;
                result = result.thenCompose(recordValidationFailures -> validator.validate(record).thenApply(result1 -> {
                    if (!result1.valid()) {
                        batchFailures.add(new RecordValidationFailure(finalRecordIndex, result1.errorMessage()));
                    }
                    return recordValidationFailures;
                }));
                recordIndex++;
            }
            // Reporting only the first invalid batch is the proxy's own choice, because indices from different batches would be ambiguous.
            result = result.thenApply(recordValidationFailures -> recordValidationFailures.isEmpty() ? batchFailures : recordValidationFailures);
        }
        return result.thenApply(recordValidationFailures -> new PartitionValidationResult(partitionProduceData.index(), recordValidationFailures));
    }
}
