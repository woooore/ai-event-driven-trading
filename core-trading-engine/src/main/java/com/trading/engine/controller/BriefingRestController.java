package com.trading.engine.controller;

import com.trading.engine.dto.AnalysisLogDto;
import com.trading.engine.dto.MarketBriefingDto;
import com.trading.engine.service.AnalysisLogService;
import com.trading.engine.service.MarketBriefingService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

@Slf4j
@RestController
@RequestMapping("/api")
@RequiredArgsConstructor
@CrossOrigin(origins = "*")
public class BriefingRestController {

    private final MarketBriefingService marketBriefingService;
    private final AnalysisLogService analysisLogService;

    // 거시경제 시장 국면(VIX, QQQ, SPY, US10Y) 실시간 스냅샷 저장소
    private final Map<String, Object> latestMacroRegime = new ConcurrentHashMap<>(Map.of(
            "regime", "NEUTRAL",
            "label_ko", "중립 · 주도주 선별 모드",
            "vix", 18.0,
            "qqq_pct", 0.0,
            "qqq_above_ma20", true,
            "spy_pct", 0.0,
            "us10y", 4.20,
            "size_multiplier", 0.9,
            "summary", "AI 워커에서 거시경제 지표(VIX·QQQ·SPY·미10년물)를 10분 주기로 동기화합니다.",
            "updated_kst", "동기화 대기중"
    ));

    /**
     * 1시간 단위 AI 브리핑 조회 (날짜별)
     */
    @GetMapping("/briefings")
    public ResponseEntity<List<MarketBriefingDto>> getBriefings(@RequestParam(required = false) String date) {
        return ResponseEntity.ok(marketBriefingService.getBriefingsByDate(date));
    }

    /**
     * AI 브리핑 가용 날짜 목록 조회
     */
    @GetMapping("/briefings/dates")
    public ResponseEntity<List<String>> getBriefingDates() {
        return ResponseEntity.ok(marketBriefingService.getAvailableDates());
    }

    /**
     * AI 브리핑 수동 또는 워커 등록
     */
    @PostMapping("/briefings")
    public ResponseEntity<Map<String, Object>> addBriefing(@RequestBody MarketBriefingDto dto) {
        marketBriefingService.addBriefing(dto);
        return ResponseEntity.ok(Map.of("status", "SUCCESS", "message", "브리핑이 등록되었습니다."));
    }

    /**
     * 종목별 실시간 AI 감지/판단 로그 조회 (날짜별 + 기업 검색 키워드 + 액션 필터)
     */
    @GetMapping("/analysis-logs")
    public ResponseEntity<List<AnalysisLogDto>> getAnalysisLogs(
            @RequestParam(required = false) String date,
            @RequestParam(required = false) String keyword,
            @RequestParam(required = false) String action) {
        return ResponseEntity.ok(analysisLogService.getLogsFiltered(date, keyword, action));
    }

    /**
     * 분석 로그 가용 날짜 목록 조회
     */
    @GetMapping("/analysis-logs/dates")
    public ResponseEntity<List<String>> getAnalysisLogDates() {
        return ResponseEntity.ok(analysisLogService.getAvailableDates());
    }

    /**
     * 분석 로그 등록 (HTTP 방식)
     */
    @PostMapping("/analysis-logs")
    public ResponseEntity<Map<String, Object>> addAnalysisLog(@RequestBody AnalysisLogDto dto) {
        analysisLogService.addLog(dto);
        return ResponseEntity.ok(Map.of("status", "SUCCESS"));
    }

    /**
     * 거시경제 시장 국면(VIX, QQQ, SPY, US10Y) 실시간 조회
     */
    @GetMapping("/market-regime")
    public ResponseEntity<Map<String, Object>> getMarketRegime() {
        return ResponseEntity.ok(latestMacroRegime);
    }

    /**
     * 거시경제 시장 국면(VIX, QQQ, SPY, US10Y) 워커 동기화 등록
     */
    @PostMapping("/market-regime")
    public ResponseEntity<Map<String, Object>> updateMarketRegime(@RequestBody Map<String, Object> payload) {
        if (payload != null && !payload.isEmpty()) {
            latestMacroRegime.putAll(payload);
            log.info(">> 🌐 [거시 시장 국면 동기화] {} | VIX={} | QQQ={}% | US10Y={}%",
                    payload.get("label_ko"), payload.get("vix"), payload.get("qqq_pct"), payload.get("us10y"));
        }
        return ResponseEntity.ok(Map.of("status", "SUCCESS"));
    }
}
