package main.java.mapreduce.model;

import main.java.mapreduce.model.enums.TaskType;
import main.java.mapreduce.task.MapTask;
import main.java.mapreduce.task.ReduceTask;

public class TaskAssignment {
    private final TaskType taskType;
    private final MapTask mapTask;
    private final ReduceTask reduceTask;

    private TaskAssignment(TaskType taskType, MapTask mapTask, ReduceTask reduceTask) {
        this.taskType = taskType;
        this.mapTask = mapTask;
        this.reduceTask = reduceTask;
    }

    public static TaskAssignment map(MapTask task) {
        return new TaskAssignment(TaskType.MAP, task, null);
    }

    public static TaskAssignment reduce(ReduceTask task) {
        return new TaskAssignment(TaskType.REDUCE, null, task);
    }

    public static TaskAssignment waitTask() {
        return new TaskAssignment(TaskType.WAIT, null, null);
    }

    public static TaskAssignment stop() {
        return new TaskAssignment(TaskType.STOP, null, null);
    }

    public TaskType getTaskType() {
        return taskType;
    }

    public MapTask getMapTask() {
        return mapTask;
    }

    public ReduceTask getReduceTask() {
        return reduceTask;
    }
}