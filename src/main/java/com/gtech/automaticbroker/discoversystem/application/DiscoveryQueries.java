package com.gtech.automaticbroker.discoversystem.application;

import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

public final class DiscoveryQueries {

    private static final List<DiscoveryQuery> QUERIES = List.of(
            new DiscoveryQuery(
                    "FINANCIAL_INSTRUMENTS",
                    "financial instruments stocks shares bonds funds ETFs",
                    List.of(
                            "stock", "stocks", "share", "shares", "equity", "equities",
                            "bond", "bonds", "fixed income", "fund", "funds", "ETF", "ETFs",
                            "exchange-traded fund", "exchange traded fund", "financial instrument",
                            "financial instruments", "security", "securities", "derivative",
                            "derivatives", "commodity", "commodities")),
            new DiscoveryQuery(
                    "INVESTMENT_RECOMMENDATIONS",
                    "published investment recommendations analyst ratings buy sell hold target price",
                    List.of(
                            "investment recommendation", "analyst recommendation", "analyst rating",
                            "buy rating", "sell rating", "hold rating", "target price",
                            "upgrade", "downgrade")),
            new DiscoveryQuery(
                    "ECONOMIC_NEWS",
                    "economic news inflation interest rates GDP unemployment central banks",
                    List.of(
                            "inflation", "interest rate", "interest rates", "GDP",
                            "gross domestic product", "unemployment", "central bank",
                            "economic growth", "monetary policy")));

    private DiscoveryQueries() {
    }

    public static List<DiscoveryQuery> all() {
        return QUERIES;
    }

    public static List<String> matches(String text, DiscoveryQuery query) {
        String normalized = text == null ? "" : text.toLowerCase(java.util.Locale.ROOT);
        return query.indicators().stream()
                .filter(term -> Pattern.compile(indicatorPattern(term))
                        .matcher(normalized)
                        .find())
                .toList();
    }

    private static String indicatorPattern(String term) {
        String expression = java.util.Arrays.stream(term.toLowerCase(java.util.Locale.ROOT).split("\\s+"))
                .map(Pattern::quote)
                .collect(Collectors.joining("\\s+"));
        return "(?<![\\p{L}\\p{N}])" + expression + "(?![\\p{L}\\p{N}])";
    }

    public static Map<String, List<String>> assetSubtypeIndicators() {
        java.util.LinkedHashMap<String, List<String>> indicators = new java.util.LinkedHashMap<>();
        indicators.put("STOCK", List.of("stock", "stocks", "share", "shares", "equity", "equities"));
        indicators.put("BOND", List.of("bond", "bonds", "fixed income"));
        indicators.put("FUND", List.of("fund", "funds", "mutual fund", "mutual funds"));
        indicators.put("ETF", List.of("ETF", "ETFs", "exchange-traded fund", "exchange traded fund"));
        return java.util.Collections.unmodifiableMap(indicators);
    }
}
