package com.gtech.automaticbroker.discoversystem.application;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.gtech.automaticbroker.discoversystem.domain.PublicSearchResult;
import java.net.URI;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.springframework.stereotype.Component;

@Component
public class ProvisionalPageClassifier {

    private static final String TITLE_PREFIX = "Página indexada con el título: ";
    private static final Pattern TICKER = Pattern.compile(
            "(?i)\\b(?:ticker|symbol)\\s*[:=]\\s*([A-Z][A-Z0-9.-]{0,9})\\b");
    private static final Pattern ISIN = Pattern.compile(
            "(?i)\\bISIN\\s*[:=]\\s*([A-Z]{2}[A-Z0-9]{10})\\b");
    private static final Pattern LEI = Pattern.compile(
            "(?i)\\bLEI\\s*[:=]\\s*([A-Z0-9]{20})\\b");
    private static final Pattern ENTITY = Pattern.compile(
            "(?i)\\b(?:company|issuer|entity)\\s*[:=]\\s*([^.;,\\n]{2,80})");
    private final ObjectMapper objectMapper;

    public ProvisionalPageClassifier(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
    }

    public ObjectNode classify(List<SearchObservation> observations) {
        if (observations.isEmpty()) {
            throw new IllegalArgumentException("At least one search observation is required");
        }

        PublicSearchResult first = observations.getFirst().result();
        URI url = first.url();
        String title = titleFrom(first.title());
        String pageIdentityText = title + " " + url.getPath();
        String evidenceText = observations.stream()
                .map(observation -> titleFrom(observation.result().title()) + " "
                        + observation.result().description())
                .reduce("", (left, right) -> left + " " + right)
                .trim();

        Map<String, LinkedHashSet<String>> classifications = new LinkedHashMap<>();
        for (SearchObservation observation : observations) {
            DiscoveryQuery query = queryForSearchText(observation.query());
            if (query == null) {
                continue;
            }
            String observedText = titleFrom(observation.result().title()) + " "
                    + observation.result().description();
            // Navigation text is often repeated on every page of a site. For
            // financial instruments, use page identity (title + URL) so a
            // global menu cannot make an ETF page look like a stock/bond page.
            String classificationText = "FINANCIAL_INSTRUMENTS".equals(query.category())
                    ? titleFrom(observation.result().title()) + " " + observation.result().url().getPath()
                    : observedText;
            List<String> matchedTerms = DiscoveryQueries.matches(classificationText, query);
            if (!matchedTerms.isEmpty()) {
                classifications.computeIfAbsent(query.category(), ignored -> new LinkedHashSet<>())
                        .addAll(matchedTerms);
            }
        }

        ObjectNode document = objectMapper.createObjectNode();
        document.put("url", url.toString());
        document.put("domain", url.getHost());
        document.put("title", title);
        PageType pageType = classifyPageType(url, title);
        document.put("pageType", pageType.value());
        document.put("pageTypeStatus", pageType.evidence().isEmpty()
                ? "NO_PAGE_TYPE_PATTERN_MATCH"
                : "URL_TITLE_PATTERN_MATCH_UNVERIFIED");
        ArrayNode pageTypeEvidence = document.putArray("pageTypeEvidence");
        pageType.evidence().forEach(pageTypeEvidence::add);
        document.put("observedAt", observations.getFirst().observedAt().toString());
        document.putNull("publishedAt");
        document.put("summary", first.description());
        document.put("summarySource", "webSearch.details excerpt; not a generated summary");
        document.put("classificationStatus", classifications.isEmpty()
                ? "UNCLASSIFIED_NO_KEYWORD_MATCH"
                : "PROVISIONAL_KEYWORD_MATCH_UNVERIFIED");
        document.putNull("confidence");

        ArrayNode categories = document.putArray("categories");
        classifications.forEach((category, matchedTerms) -> {
            ObjectNode item = categories.addObject();
            item.put("category", category);
            item.put("classification", "OBSERVED_KEYWORD_MATCH");
            item.put("matchedFrom", "FINANCIAL_INSTRUMENTS".equals(category)
                    ? "TITLE_AND_URL" : "TITLE_AND_EXCERPT");
            ArrayNode terms = item.putArray("matchedTerms");
            matchedTerms.forEach(terms::add);
            ArrayNode supportingEvidence = item.putArray("supportingEvidence");
            for (SearchObservation observation : observations) {
                String observedText = titleFrom(observation.result().title()) + " "
                        + observation.result().description();
                if (!DiscoveryQueries.matches(observedText, queryFor(category)).isEmpty()) {
                    ObjectNode supporting = supportingEvidence.addObject();
                    supporting.put("query", observation.query());
                    supporting.put("excerpt", observation.result().description());
                }
            }
        });

        ArrayNode subtypes = document.putArray("observedAssetSubtypes");
        String lowerPageIdentity = pageIdentityText.toLowerCase(Locale.ROOT);
        ArrayNode observedInstruments = document.putArray("observedInstruments");
        DiscoveryQueries.assetSubtypeIndicators().forEach((subtype, indicators) -> {
            if (indicators.stream().anyMatch(indicator ->
                    DiscoveryQueries.matches(lowerPageIdentity, new DiscoveryQuery(
                            "ASSET_SUBTYPE", "", List.of(indicator))).size() > 0)) {
                ObjectNode item = subtypes.addObject();
                item.put("subtype", subtype);
                item.put("status", "TITLE_OR_URL_KEYWORD_MATCH_UNVERIFIED");
                observedInstruments.add(subtype);
            }
        });
        if (classifications.containsKey("FINANCIAL_INSTRUMENTS") && subtypes.isEmpty()) {
            ObjectNode other = subtypes.addObject();
            other.put("subtype", "OTHER");
            other.put("status", "FINANCIAL_INSTRUMENT_CATEGORY_MATCH_WITHOUT_KNOWN_SUBTYPE");
            observedInstruments.add("OTHER");
        }

        ArrayNode evidence = document.putArray("evidence");
        for (SearchObservation observation : observations) {
            ObjectNode item = evidence.addObject();
            item.put("query", observation.query());
            item.put("observedAt", observation.observedAt().toString());
            item.put("webSearchReason", observation.result().title());
            item.put("excerpt", observation.result().description());
            ArrayNode risks = item.putArray("webSearchRisks");
            observation.result().risks().forEach(risks::add);
        }

        ObjectNode observedData = document.putObject("observedData");
        ArrayNode entities = observedData.putArray("entities");
        ArrayNode tickers = observedData.putArray("tickers");
        ArrayNode isins = observedData.putArray("isins");
        ArrayNode leis = observedData.putArray("leis");
        ArrayNode markets = observedData.putArray("markets");
        ArrayNode regions = observedData.putArray("regions");
        ArrayNode themes = observedData.putArray("themes");
        ArrayNode periods = observedData.putArray("periodCovered");
        appendMatches(entities, ENTITY, evidenceText, 1, true);
        appendMatches(tickers, TICKER, evidenceText, 1, false);
        appendMatches(isins, ISIN, evidenceText, 1, false);
        appendMatches(leis, LEI, evidenceText, 1, false);
        appendLabelledValues(markets, "market", evidenceText);
        appendLabelledValues(regions, "region", evidenceText);
        classifications.keySet().forEach(themes::add);
        appendLabelledValues(periods, "(?:reporting period|period covered)", evidenceText);
        boolean hasExplicitInstrumentIdentifier = entities.size() > 0 || tickers.size() > 0
                || isins.size() > 0 || leis.size() > 0;
        document.put("instrumentDetectionStatus", hasExplicitInstrumentIdentifier
                ? "EXPLICIT_LABELLED_IDENTIFIERS_FOUND_UNVERIFIED"
                : "NO_INDIVIDUAL_INSTRUMENT_IDENTIFIERS_FOUND");

        ArrayNode searches = document.putArray("searches");
        observations.forEach(observation -> {
            ObjectNode search = searches.addObject();
            search.put("query", observation.query());
            search.put("observedAt", observation.observedAt().toString());
            search.put("source", "webSearch local OpenSearch index");
        });
        ArrayNode suggestions = document.putArray("suggestedResearchQuestions");
        addSuggestions(suggestions, classifications.keySet());
        document.put("suggestionsAreUnverified", true);
        return document;
    }

    private PageType classifyPageType(URI url, String title) {
        String path = url.getPath().toLowerCase(Locale.ROOT);
        String normalizedTitle = title.toLowerCase(Locale.ROOT);
        if (path.matches(".*/(?:products/[^/]+/)?(?:list|screener)/?$")
                || path.matches(".*/products/[^/]+/(?:list|screener)/?$")) {
            return new PageType("ASSET_LISTING", List.of("URL_PATH_LIST_OR_SCREENER"));
        }
        if (path.matches(".*/(?:download|symdir/[^/]+\\.txt)$")) {
            return new PageType("ASSET_LISTING", List.of("URL_PATH_LISTING_DOWNLOAD"));
        }
        if (path.matches(".*/(?:news|press|article|articles|release|releases|news-releases)(?:/.*)?$")) {
            return new PageType("NEWS_OR_PRESS_PAGE", List.of("URL_PATH_NEWS_OR_PRESS"));
        }
        if (List.of("recommendation", "analyst", "rating", "price target").stream()
                .anyMatch(term -> path.contains(term.replace(' ', '-')) || normalizedTitle.contains(term))) {
            return new PageType("INVESTMENT_RECOMMENDATION_PAGE", List.of("URL_OR_TITLE_RECOMMENDATION_SIGNAL"));
        }
        if (List.of("dataset", "statistics", "indicator", "time-series", "data-portal").stream()
                .anyMatch(term -> path.contains(term) || normalizedTitle.contains(term.replace('-', ' ')))) {
            return new PageType("ECONOMIC_DATA_PAGE", List.of("URL_OR_TITLE_DATA_SIGNAL"));
        }
        if (path.contains("/products/")) {
            return new PageType("ASSET_PRODUCT_PAGE", List.of("URL_PATH_PRODUCTS"));
        }
        return new PageType("OTHER", List.of());
    }

    private void appendMatches(
            ArrayNode destination,
            Pattern pattern,
            String text,
            int group,
            boolean preserveCase) {
        LinkedHashSet<String> values = new LinkedHashSet<>();
        Matcher matcher = pattern.matcher(text);
        while (matcher.find()) {
            String value = matcher.group(group).trim();
            values.add(preserveCase ? value : value.toUpperCase(Locale.ROOT));
        }
        values.forEach(destination::add);
    }

    private void appendLabelledValues(ArrayNode destination, String label, String evidence) {
        Pattern pattern = Pattern.compile(
                "(?i)\\b" + label + "\\s*[:=]\\s*([^.;,\\n]{2,80})");
        appendMatches(destination, pattern, evidence, 1, true);
    }

    private DiscoveryQuery queryFor(String category) {
        return DiscoveryQueries.all().stream()
                .filter(query -> query.category().equals(category))
                .findFirst()
                .orElseThrow(() -> new IllegalArgumentException("Unknown discovery category " + category));
    }

    private DiscoveryQuery queryForSearchText(String searchText) {
        return DiscoveryQueries.all().stream()
                .filter(query -> query.query().equals(searchText))
                .findFirst()
                .orElse(null);
    }

    private void addSuggestions(ArrayNode suggestions, Iterable<String> categories) {
        for (String category : categories) {
            switch (category) {
                case "FINANCIAL_INSTRUMENTS" ->
                        suggestions.add("SUGGESTION: Verify the instrument type, issuer, identifiers, and source date.");
                case "INVESTMENT_RECOMMENDATIONS" ->
                        suggestions.add("SUGGESTION: Verify the recommendation author, publication date, methodology, and stated risks.");
                case "ECONOMIC_DATA" ->
                        suggestions.add("SUGGESTION: Verify the indicator definition, source methodology, reporting period, and revision history.");
                case "ECONOMIC_NEWS" ->
                        suggestions.add("SUGGESTION: Verify the event, affected markets, reporting period, and primary source.");
                case "INDEX_CONSTITUENTS" ->
                        suggestions.add("SUGGESTION: Verify the index provider, composition date, and each member's ticker and market.");
                case "EXCHANGE_LISTINGS" ->
                        suggestions.add("SUGGESTION: Verify the exchange, listing date, and instrument identifiers.");
                case "COMPANY_NEWS" ->
                        suggestions.add("SUGGESTION: Verify the issuer, ticker, publication date, and the original release.");
                default -> {
                    // No suggestion is emitted for an unrecognized category.
                }
            }
        }
    }

    private String titleFrom(String reason) {
        return reason.startsWith(TITLE_PREFIX) ? reason.substring(TITLE_PREFIX.length()) : reason;
    }

    public record SearchObservation(String query, Instant observedAt, PublicSearchResult result) {
    }

    private record PageType(String value, List<String> evidence) {
    }
}
