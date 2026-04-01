package main.java.mapreduce.core;

import main.java.mapreduce.model.TaskAssignment;
import main.java.mapreduce.model.enums.JobPhase;
import main.java.mapreduce.task.MapTask;
import main.java.mapreduce.task.ReduceTask;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class Coordinator {
    private final List<MapTask> mapTasks = new ArrayList<>();
    private final boolean[] mapAssigned;
    private final boolean[] mapCompleted;
    private final int reduceCount;
    private final boolean[] reduceAssigned;
    private final boolean[] reduceCompleted;
    private final Map<Integer, List<String>> reduceInputs = new HashMap<>();
    private JobPhase phase = JobPhase.MAP;

    public Coordinator(List<String> inputFiles, int reduceCount) {
        this.reduceCount = reduceCount;
        for (int i = 0; i < inputFiles.size(); i++) {
            mapTasks.add(new MapTask(i, inputFiles.get(i), reduceCount));
        }
        this.mapAssigned = new boolean[inputFiles.size()];
        this.mapCompleted = new boolean[inputFiles.size()];
        this.reduceAssigned = new boolean[reduceCount];
        this.reduceCompleted = new boolean[reduceCount];
        for (int i = 0; i < reduceCount; i++) {
            reduceInputs.put(i, new ArrayList<>());
        }
    }

    public synchronized TaskAssignment getTask() {
        if (phase == JobPhase.MAP) {
            for (int i = 0; i < mapTasks.size(); i++) {
                if (!mapAssigned[i] && !mapCompleted[i]) {
                    mapAssigned[i] = true;
                    return TaskAssignment.map(mapTasks.get(i));
                }
            }
            if (allMapCompleted()) {
                phase = JobPhase.REDUCE;
            } else {
                return TaskAssignment.waitTask();
            }
        }
        if (phase == JobPhase.REDUCE) {
            for (int i = 0; i < reduceCount; i++) {
                if (!reduceAssigned[i] && !reduceCompleted[i]) {
                    reduceAssigned[i] = true;
                    List<String> files = new ArrayList<>(reduceInputs.get(i));
                    return TaskAssignment.reduce(new ReduceTask(i, files));
                }
            }
            if (allReduceCompleted()) {
                phase = JobPhase.DONE;
            } else {
                return TaskAssignment.waitTask();
            }
        }
        return TaskAssignment.stop();
    }

    public synchronized void completeMap(int mapTaskId, List<String> producedFiles) {
        if (mapCompleted[mapTaskId]) {
            return;
        }
        mapCompleted[mapTaskId] = true;
        for (String file : producedFiles) {
            int reduceId = parseReduceId(file);
            reduceInputs.get(reduceId).add(file);
        }
        if (allMapCompleted()) {
            phase = JobPhase.REDUCE;
        }
    }

    public synchronized void completeReduce(int reduceId) {
        reduceCompleted[reduceId] = true;
        if (allReduceCompleted()) {
            phase = JobPhase.DONE;
        }
    }

    private boolean allMapCompleted() {
        for (boolean done : mapCompleted) {
            if (!done) {
                return false;
            }
        }
        return true;
    }

    private boolean allReduceCompleted() {
        for (boolean done : reduceCompleted) {
            if (!done) {
                return false;
            }
        }
        return true;
    }

    private int parseReduceId(String fileName) {
        String[] parts = fileName.split("-");
        return Integer.parseInt(parts[2]);
    }
}