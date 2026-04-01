package main.java.mapreduce;

import main.java.mapreduce.api.mapper.Mapper;
import main.java.mapreduce.api.mapper.WordCountMapper;
import main.java.mapreduce.api.reducer.Reducer;
import main.java.mapreduce.api.reducer.WordCountReducer;
import main.java.mapreduce.core.Coordinator;
import main.java.mapreduce.core.Worker;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

public class Main {

    public static void main(String[] args) throws Exception {
        Path workingDir = Path.of("mr-tmp");
        Files.createDirectories(workingDir);

        List<String> inputFiles = prepareInputFiles(workingDir);

        int workerCount = 4;
        int reduceCount = 3;

        Coordinator coordinator = new Coordinator(inputFiles, reduceCount);
        Mapper mapper = new WordCountMapper();
        Reducer reducer = new WordCountReducer();

        List<Thread> workers = new ArrayList<>();
        for (int i = 0; i < workerCount; i++) {
            Thread thread = new Thread(
                    new Worker(i, coordinator, mapper, reducer, workingDir),
                    "worker-" + i
            );
            workers.add(thread);
            thread.start();
        }

        for (Thread worker : workers) {
            worker.join();
        }

        System.out.println("MapReduce finished");
    }

    private static List<String> prepareInputFiles(Path workingDir) throws Exception {
        List<String> files = new ArrayList<>();

        Path file1 = workingDir.resolve("input1.txt");
        Path file2 = workingDir.resolve("input2.txt");
        Path file3 = workingDir.resolve("input3.txt");

        Files.writeString(file1, "hello world hello");
        Files.writeString(file2, "world of java");
        Files.writeString(file3, "hello map reduce world on ro to mo");

        files.add(file1.toString());
        files.add(file2.toString());
        files.add(file3.toString());

        return files;
    }
}