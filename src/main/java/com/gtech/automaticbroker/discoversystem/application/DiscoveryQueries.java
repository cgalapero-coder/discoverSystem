package com.gtech.automaticbroker.discoversystem.application;

import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

public final class DiscoveryQueries {

    private static final List<DiscoveryQuery> QUERIES = List.of(
            new DiscoveryQuery(
                    "FINANCIAL_INSTRUMENTS",
                    "stock prices share prices bonds ETF fund data",
                    List.of(
                            "stock", "stocks", "share", "shares", "equity", "equities",
                            "bond", "bonds", "fixed income", "fund", "funds", "ETF", "ETFs",
                            "exchange-traded fund", "exchange traded fund", "financial instrument",
                            "financial instruments", "security", "securities", "derivative",
                            "derivatives", "commodity", "commodities"),
                    List.of(List.of(
                            "stock", "stocks", "share", "shares", "equity", "equities",
                            "bond", "bonds", "ETF", "ETFs", "fund", "funds", "derivative",
                            "derivatives", "commodity", "commodities")),
                    List.of(List.of(
                            "price", "prices", "quote", "quotes", "market data", "price series",
                            "yield", "holdings", "performance", "index level"))),
            new DiscoveryQuery(
                    "FINANCIAL_INSTRUMENTS",
                    "ETF listings ISIN symbol market price",
                    List.of(
                            "ETF", "ETFs", "exchange-traded fund", "exchange traded fund",
                            "fund", "funds", "stock", "stocks", "equity", "equities",
                            "bond", "bonds", "financial instrument", "securities"),
                    List.of(),
                    List.of(
                            List.of("ISIN"),
                            List.of("Symbol"),
                            List.of("Last Price")),
                    List.of(List.of(
                            "etf", "fund", "stock", "equity", "bond", "instrument", "security",
                            "product_directory", "market-data", "marketdata", "quotes", "screener"))),
            new DiscoveryQuery(
                    "INVESTMENT_RECOMMENDATIONS",
                    "analyst ratings buy sell hold price target recommendation",
                    List.of(
                            "investment recommendation", "analyst recommendation", "analyst rating",
                            "buy rating", "sell rating", "hold rating", "target price",
                            "upgrade", "downgrade"),
                    List.of(List.of(
                            "analyst rating", "analyst recommendation", "buy rating", "sell rating",
                            "hold rating", "target price", "price target")),
                    List.of(List.of(
                            "stock", "stocks", "share", "shares", "equity", "equities",
                            "fund", "funds", "company", "issuer"))),
            new DiscoveryQuery(
                    "ECONOMIC_DATA",
                    "inflation consumer prices GDP unemployment interest rates central bank data statistics",
                    List.of(
                            "inflation", "consumer prices", "consumer price index", "CPI", "GDP",
                            "gross domestic product", "unemployment", "interest rate", "central bank",
                            "central bank total assets", "economic indicator", "statistics", "dataset",
                            "time series"),
                    List.of(List.of(
                            "inflation", "consumer prices", "consumer price index", "GDP",
                            "unemployment", "interest rate", "central bank", "economic growth",
                            "monetary policy", "central bank total assets"),
                            List.of(
                                    "dataset", "data series", "time series", "data portal", "database",
                                    "statistics", "indicator", "indicators", "overview")),
                    List.of(List.of(
                            "statistics", "indicator", "dataset", "data series", "time series",
                            "data portal", "economic data", "observations"))),
            new DiscoveryQuery(
                    "ECONOMIC_NEWS",
                    "economic news inflation CPI GDP unemployment employment interest rates FOMC central bank press release policy statement",
                    List.of(
                            "inflation", "consumer prices", "consumer price index", "CPI", "GDP",
                            "gross domestic product", "unemployment", "employment", "jobs",
                            "interest rate", "central bank", "economic growth", "monetary policy",
                            "FOMC", "economic outlook", "retail sales", "industrial production",
                            "trade balance", "business confidence"),
                    List.of(),
                    List.of(List.of(
                            "inflation", "consumer prices", "consumer price index", "CPI", "GDP",
                            "gross domestic product", "unemployment", "employment", "jobs",
                            "interest rate", "central bank", "economic growth", "monetary policy",
                            "FOMC", "economic outlook", "retail sales", "industrial production",
                            "trade balance", "business confidence")),
                    List.of(List.of(
                            "euro-indicators", "news-articles", "pressreleases", "press-release",
                            "press-releases", "newsevents", "media/news", "ext/en/news", "news/all"))),
            // Index composition tables name each member with its ticker (Wikipedia index pages).
            new DiscoveryQuery(
                    "INDEX_CONSTITUENTS",
                    "stock market index constituents components companies ticker symbol sector",
                    List.of("constituents", "components", "index", "ticker", "symbol"),
                    List.of(),
                    List.of(
                            List.of("constituents", "components", "component companies"),
                            List.of("ticker", "symbol"),
                            List.of("stock market index", "stock index", "index"))),
            // Official listings name thousands of instruments with their identifiers; BI reads them without AI.
            new DiscoveryQuery(
                    "EXCHANGE_LISTINGS",
                    "official exchange listing security name symbol ISIN market",
                    List.of("listing", "security name", "symbol", "ISIN"),
                    List.of(),
                    List.of(List.of("Symbol")),
                    List.of(List.of("download", "symdir"))),
            // Company press releases identify the issuer as (NYSE: XXX) or (NASDAQ: XXX).
            new DiscoveryQuery(
                    "COMPANY_NEWS",
                    "company announces results quarter shares NYSE NASDAQ press release",
                    List.of("announces", "reports", "results", "NYSE", "NASDAQ", "shares"),
                    List.of(),
                    List.of(List.of("NYSE", "NASDAQ", "Nasdaq")),
                    List.of(List.of("news-releases"))));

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
