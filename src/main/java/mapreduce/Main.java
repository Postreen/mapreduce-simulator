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

    private static final String WORKING_DIR = "mr-tmp";
    private static final int WORKER_COUNT = 4;
    private static final int REDUCE_COUNT = 3;
    private static final String WORKER_NAME_PREFIX = "worker-";

    private static final String INPUT_FILE_1 = "input1.txt";
    private static final String INPUT_FILE_2 = "input2.txt";
    private static final String INPUT_FILE_3 = "input3.txt";

    private static final String INPUT_CONTENT_1 = "world hello world hello";
    private static final String INPUT_CONTENT_2 = "java of java of java";
    private static final String INPUT_CONTENT_3 = "hello map reduce world on ro to mo";

    public static void main(String[] args) throws Exception {
        Path workingDir = Path.of(WORKING_DIR);
        Files.createDirectories(workingDir);

        List<String> inputFiles = prepareInputFiles(workingDir);

        Coordinator coordinator = new Coordinator(inputFiles, REDUCE_COUNT);
        Mapper mapper = new WordCountMapper();
        Reducer reducer = new WordCountReducer();

        List<Thread> workers = new ArrayList<>();
        for (int i = 0; i < WORKER_COUNT; i++) {
            Thread thread = new Thread(
                    new Worker(i, coordinator, mapper, reducer, workingDir),
                    WORKER_NAME_PREFIX + i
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

        Path file1 = workingDir.resolve(INPUT_FILE_1);
        Path file2 = workingDir.resolve(INPUT_FILE_2);
        Path file3 = workingDir.resolve(INPUT_FILE_3);

        Files.writeString(file1, INPUT_CONTENT_1);
        Files.writeString(file2, INPUT_CONTENT_2);
        Files.writeString(file3, INPUT_CONTENT_3);

        files.add(file1.toString());
        files.add(file2.toString());
        files.add(file3.toString());

        return files;
    }
}