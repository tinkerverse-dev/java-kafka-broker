package dev.tinkerverse.kafka;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

public final class ConsumerGroupCoordinator {
    public record JoinResult(int generationId, String memberId, List<Integer> assignedPartitions) {}
    public record PartitionProgress(int partition, long committedOffset, long endOffset, long lag) {}
    public record GroupDescription(
        String group,
        String topic,
        int generationId,
        Map<String, List<Integer>> assignments,
        List<PartitionProgress> progress
    ) {}

    private static final class GroupState {
        String topic;
        int generationId = 0;
        final Set<String> members = new TreeSet<>();
        Map<String, List<Integer>> assignments = new LinkedHashMap<>();
    }

    private final Map<String, GroupState> groups = new TreeMap<>();

    private static void requireNonEmpty(String label, String value) {
        if (value == null || value.isEmpty()) {
            throw new IllegalArgumentException(label + " must not be empty");
        }
    }

    private static void rebalance(GroupState state, int partitionCount) {
        Map<String, List<Integer>> map = new LinkedHashMap<>();
        List<String> sorted = new ArrayList<>(state.members);
        for (String m : sorted) {
            map.put(m, new ArrayList<>());
        }
        if (!sorted.isEmpty()) {
            for (int p = 0; p < partitionCount; p++) {
                String owner = sorted.get(p % sorted.size());
                map.get(owner).add(p);
            }
        }
        state.assignments = map;
    }

    public synchronized JoinResult join(String group, String topic, String memberId, int partitionCount) {
        requireNonEmpty("group", group);
        requireNonEmpty("topic", topic);
        requireNonEmpty("memberId", memberId);
        if (partitionCount <= 0) {
            throw new IllegalArgumentException("Topic does not exist or has no partitions: " + topic);
        }

        GroupState state = groups.computeIfAbsent(group, g -> new GroupState());
        if (state.topic != null && !state.topic.equals(topic) && !state.members.isEmpty()) {
            throw new IllegalArgumentException("Group " + group + " is already bound to topic " + state.topic);
        }
        state.topic = topic;
        state.members.add(memberId);
        state.generationId++;
        rebalance(state, partitionCount);

        List<Integer> mine = List.copyOf(state.assignments.getOrDefault(memberId, List.of()));
        return new JoinResult(state.generationId, memberId, mine);
    }

    public synchronized int leave(String group, String memberId, int partitionCount) {
        requireNonEmpty("group", group);
        requireNonEmpty("memberId", memberId);
        GroupState state = groups.get(group);
        if (state == null || !state.members.remove(memberId)) {
            return state == null ? 0 : state.generationId;
        }
        state.generationId++;
        rebalance(state, Math.max(0, partitionCount));
        return state.generationId;
    }

    public synchronized GroupDescription describe(String group, TopicManager topics, OffsetStore offsetStore) {
        requireNonEmpty("group", group);
        GroupState state = groups.get(group);
        if (state == null) {
            return new GroupDescription(group, "", 0, Map.of(), List.of());
        }
        int partCount = Math.max(0, topics.partitionCount(state.topic));
        Map<String, List<Integer>> copyAssign = new LinkedHashMap<>();
        for (var e : state.assignments.entrySet()) {
            copyAssign.put(e.getKey(), List.copyOf(e.getValue()));
        }
        List<PartitionProgress> progress = new ArrayList<>(partCount);
        for (int p = 0; p < partCount; p++) {
            long endOff = topics.endOffset(state.topic, p);
            long committed = offsetStore.fetch(group, state.topic, p);
            long lag = (committed < 0L) ? endOff : Math.max(0L, endOff - committed);
            progress.add(new PartitionProgress(p, committed, endOff, lag));
        }
        return new GroupDescription(
            group,
            state.topic,
            state.generationId,
            Collections.unmodifiableMap(copyAssign),
            List.copyOf(progress)
        );
    }

    public synchronized String topicForGroup(String group) {
        GroupState state = groups.get(group);
        return (state == null) ? null : state.topic;
    }
}
