package main.java.mapreduce.api.mapper;

import main.java.mapreduce.model.KeyValue;

import java.util.List;

public interface Mapper {
    List<KeyValue> map(String fileName, String content);
}
