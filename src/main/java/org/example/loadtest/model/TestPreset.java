package org.example.loadtest.model;

import lombok.Data;
import java.util.Map;

@Data
public class TestPreset {
    private String name;
    private Map<String, String> headers;
    private String payload;
}
