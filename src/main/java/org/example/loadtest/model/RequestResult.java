package org.example.loadtest.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class RequestResult {
    private boolean success;
    private long latencyMs;
    private String errorMessage;
    private int partition;
    private long offset;
}
