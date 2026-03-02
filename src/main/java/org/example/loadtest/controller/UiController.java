package org.example.loadtest.controller;

import lombok.RequiredArgsConstructor;
import org.example.loadtest.store.InMemoryTestStore;
import org.springframework.stereotype.Controller;
import org.springframework.ui.Model;
import org.springframework.web.bind.annotation.GetMapping;

@Controller
@RequiredArgsConstructor
public class UiController {
    private final InMemoryTestStore store;

    @GetMapping("/")
    public String index(Model model) {
        model.addAttribute("status", store.getStatus());
        return "index";
    }

    @GetMapping("/result")
    public String result(Model model) {
        // Will be populated by API endpoint
        return "result";
    }
}
