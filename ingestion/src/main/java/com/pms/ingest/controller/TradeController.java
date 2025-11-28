package com.pms.ingest.controller;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import com.pms.ingest.dto.TradeDto;
import com.pms.ingest.service.IngestionService;

@RestController
@RequestMapping("/api/v1/trades")
public class TradeController {
    private final IngestionService ingestionService;

    public TradeController(IngestionService ingestionService) {
        this.ingestionService = ingestionService;
    }

    @PostMapping
    public ResponseEntity<String> ingest(@RequestBody TradeDto dto) {
        ingestionService.ingest(dto);
        return ResponseEntity.accepted().body("accepted");
    }
}
