package main.java.mapreduce.api.reducer;

import java.util.List;

public interface Reducer {
    String reduce(String key, List<String> values);
}