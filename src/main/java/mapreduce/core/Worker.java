package main.java.mapreduce.core;

import main.java.mapreduce.api.mapper.Mapper;
import main.java.mapreduce.api.reducer.Reducer;
import main.java.mapreduce.model.KeyValue;
import main.java.mapreduce.model.TaskAssignment;
import main.java.mapreduce.task.MapTask;
import main.java.mapreduce.task.ReduceTask;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;

public class Worker implements Runnable {
    private final int workerId;
    private final Coordinator coordinator;
    private final Mapper mapper;
    private final Reducer reducer;
    private final Path workingDir;

    public Worker(int workerId, Coordinator coordinator, Mapper mapper, Reducer reducer, Path workingDir) {
        this.workerId = workerId;
        this.coordinator = coordinator;
        this.mapper = mapper;
        this.reducer = reducer;
        this.workingDir = workingDir;
    }

    @Override
    public void run() {
        try {
            while (true) {
                TaskAssignment assignment = coordinator.getTask();
                switch (assignment.getTaskType()) {
                    case MAP:
                        executeMap(assignment.getMapTask());
                        break;
                    case REDUCE:
                        executeReduce(assignment.getReduceTask());
                        break;
                    case WAIT:
                        Thread.sleep(100);
                        break;
                    case STOP:
                        System.out.println("Worker-" + workerId + " stopped");
                        return;
                }
            }
        } catch (Exception e) {
            throw new RuntimeException("Worker-" + workerId + " failed", e);
        }
    }

    private void executeMap(MapTask task) throws IOException {
        System.out.println("Worker-" + workerId + " MAP task " + task.getTaskId() + " file=" + task.getFileName());
        String content = Files.readString(Path.of(task.getFileName()));
        List<KeyValue> keyValues = mapper.map(task.getFileName(), content);
        Map<Integer, List<KeyValue>> buckets = new HashMap<>();
        for (int i = 0; i < task.getReduceCount(); i++) {
            buckets.put(i, new ArrayList<>());
        }
        for (KeyValue kv : keyValues) {
            int bucket = Math.floorMod(kv.getKey().hashCode(), task.getReduceCount());
            buckets.get(bucket).add(kv);
        }
        List<String> producedFiles = new ArrayList<>();
        for (int reduceId = 0; reduceId < task.getReduceCount(); reduceId++) {
            String fileName = "mr-" + task.getTaskId() + "-" + reduceId;
            Path filePath = workingDir.resolve(fileName);
            try (BufferedWriter writer = Files.newBufferedWriter(filePath)) {
                for (KeyValue kv : buckets.get(reduceId)) {
                    writer.write(kv.getKey() + "\t" + kv.getValue());
                    writer.newLine();
                }
            }
            producedFiles.add(fileName);
        }
        coordinator.completeMap(task.getTaskId(), producedFiles);
    }

    private void executeReduce(ReduceTask task) throws IOException {
        System.out.println("Worker-" + workerId + " REDUCE task " + task.getReduceId());
        List<KeyValue> allPairs = new ArrayList<>();
        for (String fileName : task.getIntermediateFiles()) {
            Path filePath = workingDir.resolve(fileName);
            if (!Files.exists(filePath)) {
                continue;
            }
            try (BufferedReader reader = Files.newBufferedReader(filePath)) {
                String line;
                while ((line = reader.readLine()) != null) {
                    String[] parts = line.split("\t", 2);
                    if (parts.length == 2) {
                        allPairs.add(new KeyValue(parts[0], parts[1]));
                    }
                }
            }
        }
        allPairs.sort(Comparator.comparing(KeyValue::getKey));
        Map<String, List<String>> grouped = new HashMap<>();
        for (KeyValue kv : allPairs) {
            grouped.computeIfAbsent(kv.getKey(), k -> new ArrayList<>()).add(kv.getValue());
        }
        List<String> sortedKeys = grouped.keySet().stream().sorted().toList();
        String outputFileName = "out-" + task.getReduceId();
        Path outputPath = workingDir.resolve(outputFileName);
        try (BufferedWriter writer = Files.newBufferedWriter(outputPath)) {
            for (String key : sortedKeys) {
                String result = reducer.reduce(key, grouped.get(key));
                writer.write(key + " " + result);
                writer.newLine();
            }
        }
        coordinator.completeReduce(task.getReduceId());
    }
}