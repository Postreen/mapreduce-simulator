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

    private static final String INTERMEDIATE_FILE_PREFIX = "mr-";
    private static final String OUTPUT_FILE_PREFIX = "out-";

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
                        log("stopped");
                        return;
                }
            }
        } catch (Exception e) {
            throw new RuntimeException("Worker-" + workerId + " failed", e);
        }
    }

    private void executeMap(MapTask task) throws IOException {
        log("MAP task " + task.getTaskId() + " file=" + task.getFileName());

        String content = readInputFile(task.getFileName());
        List<KeyValue> keyValues = mapper.map(task.getFileName(), content);
        Map<Integer, List<KeyValue>> buckets = splitToBuckets(keyValues, task.getReduceCount());
        List<String> producedFiles = writeIntermediateFiles(task, buckets);

        coordinator.completeMap(task.getTaskId(), producedFiles);
    }

    private void executeReduce(ReduceTask task) throws IOException {
        log("REDUCE task " + task.getReduceId());

        Map<String, List<String>> grouped = readAndGroupIntermediateFiles(task.getIntermediateFiles());
        writeReduceOutput(task.getReduceId(), grouped);

        coordinator.completeReduce(task.getReduceId());
    }

    private String readInputFile(String fileName) throws IOException {
        return Files.readString(Path.of(fileName));
    }

    private Map<Integer, List<KeyValue>> splitToBuckets(List<KeyValue> keyValues, int reduceCount) {
        Map<Integer, List<KeyValue>> buckets = new HashMap<>();

        for (KeyValue kv : keyValues) {
            int reduceId = Math.floorMod(kv.getKey().hashCode(), reduceCount);
            buckets.computeIfAbsent(reduceId, key -> new ArrayList<>()).add(kv);
        }

        return buckets;
    }

    private List<String> writeIntermediateFiles(MapTask task, Map<Integer, List<KeyValue>> buckets) throws IOException {
        List<String> producedFiles = new ArrayList<>();

        for (int reduceId = 0; reduceId < task.getReduceCount(); reduceId++) {
            String fileName = buildIntermediateFileName(task.getTaskId(), reduceId);
            Path filePath = workingDir.resolve(fileName);
            Path tempFilePath = workingDir.resolve(fileName + ".tmp");

            try (BufferedWriter writer = Files.newBufferedWriter(tempFilePath)) {
                for (KeyValue kv : buckets.getOrDefault(reduceId, Collections.emptyList())) {
                    writer.write(kv.getKey() + "\t" + kv.getValue());
                    writer.newLine();
                }
            }

            moveAtomically(tempFilePath, filePath);
            producedFiles.add(fileName);
        }

        return producedFiles;
    }

    private Map<String, List<String>> readAndGroupIntermediateFiles(List<String> fileNames) throws IOException {
        Map<String, List<String>> grouped = new HashMap<>();

        for (String fileName : fileNames) {
            Path filePath = workingDir.resolve(fileName);

            if (!Files.exists(filePath)) {
                continue;
            }

            try (BufferedReader reader = Files.newBufferedReader(filePath)) {
                String line;
                while ((line = reader.readLine()) != null) {
                    String[] parts = line.split("\t", 2);
                    if (parts.length == 2) {
                        grouped.computeIfAbsent(parts[0], key -> new ArrayList<>()).add(parts[1]);
                    }
                }
            }
        }

        return grouped;
    }

    private void writeReduceOutput(int reduceId, Map<String, List<String>> grouped) throws IOException {
        List<String> sortedKeys = grouped.keySet()
                .stream()
                .sorted()
                .toList();

        String outputFileName = buildOutputFileName(reduceId);
        Path outputPath = workingDir.resolve(outputFileName);
        Path tempOutputPath = workingDir.resolve(outputFileName + ".tmp");

        try (BufferedWriter writer = Files.newBufferedWriter(tempOutputPath)) {
            for (String key : sortedKeys) {
                String result = reducer.reduce(key, grouped.get(key));
                writer.write(key + " " + result);
                writer.newLine();
            }
        }

        moveAtomically(tempOutputPath, outputPath);
    }

    private String buildIntermediateFileName(int mapTaskId, int reduceId) {
        return INTERMEDIATE_FILE_PREFIX + mapTaskId + "-" + reduceId;
    }

    private String buildOutputFileName(int reduceId) {
        return OUTPUT_FILE_PREFIX + reduceId;
    }

    private void moveAtomically(Path source, Path target) throws IOException {
        try {
            Files.move(
                    source,
                    target,
                    java.nio.file.StandardCopyOption.REPLACE_EXISTING,
                    java.nio.file.StandardCopyOption.ATOMIC_MOVE
            );
        } catch (IOException e) {
            Files.move(
                    source,
                    target,
                    java.nio.file.StandardCopyOption.REPLACE_EXISTING
            );
        }
    }

    private void log(String message) {
        System.out.println("[Worker-" + workerId + "] " + message);
    }
}