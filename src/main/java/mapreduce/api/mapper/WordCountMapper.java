package main.java.mapreduce.api.mapper;

import main.java.mapreduce.model.KeyValue;

import java.util.ArrayList;
import java.util.List;

public class WordCountMapper implements Mapper {

    @Override
    public List<KeyValue> map(String fileName, String content) {
        List<KeyValue> result = new ArrayList<>();

        String[] words = content
                .toLowerCase()
                .split("\\W+");

        for (String word : words) {
            if (!word.isBlank()) {
                result.add(new KeyValue(word, "1"));
            }
        }

        return result;
    }
}
