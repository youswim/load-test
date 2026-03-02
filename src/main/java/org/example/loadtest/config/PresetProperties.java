package org.example.loadtest.config;

import lombok.Data;
import org.example.loadtest.model.TestPreset;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;
import java.util.ArrayList;
import java.util.List;

@Data
@Component
@ConfigurationProperties(prefix = "load-test")
public class PresetProperties {
    private List<TestPreset> presets = new ArrayList<>();
}
