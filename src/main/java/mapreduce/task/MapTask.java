package main.java.mapreduce.task;

public class MapTask {
    private final int taskId;
    private final String fileName;
    private final int reduceCount;

    public MapTask(int taskId, String fileName, int reduceCount) {
        this.taskId = taskId;
        this.fileName = fileName;
        this.reduceCount = reduceCount;
    }

    public int getTaskId() {
        return taskId;
    }

    public String getFileName() {
        return fileName;
    }

    public int getReduceCount() {
        return reduceCount;
    }
}
