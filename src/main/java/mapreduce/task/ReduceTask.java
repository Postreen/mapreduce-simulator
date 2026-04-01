package main.java.mapreduce.task;

import java.util.List;

public class ReduceTask {
    private final int reduceId;
    private final List<String> intermediateFiles;

    public ReduceTask(int reduceId, List<String> intermediateFiles) {
        this.reduceId = reduceId;
        this.intermediateFiles = intermediateFiles;
    }

    public int getReduceId() {
        return reduceId;
    }

    public List<String> getIntermediateFiles() {
        return intermediateFiles;
    }
}
