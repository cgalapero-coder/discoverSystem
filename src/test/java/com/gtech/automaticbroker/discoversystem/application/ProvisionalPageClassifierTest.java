package com.gtech.automaticbroker.discoversystem.application;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.gtech.automaticbroker.discoversystem.domain.PublicSearchResult;
import java.net.URI;
import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.Test;

class ProvisionalPageClassifierTest {

    @Test
    void classifiesOnlyObservedIndicatorsAndMarksOutputUnverified() {
        PublicSearchResult result = new PublicSearchResult(
                URI.create("https://news.example.org/report"),
                "Página indexada con el título: ETF and central bank report",
                "An ETF analysis covers inflation and interest rates. ISIN: US0378331005.",
                List.of());
        ProvisionalPageClassifier classifier = new ProvisionalPageClassifier(new ObjectMapper());

        DiscoveryQuery financialQuery = DiscoveryQueries.all().stream()
                .filter(item -> item.category().equals("FINANCIAL_INSTRUMENTS"))
                .findFirst().orElseThrow();
        DiscoveryQuery dataQuery = DiscoveryQueries.all().stream()
                .filter(item -> item.category().equals("ECONOMIC_DATA"))
                .findFirst().orElseThrow();
        var document = classifier.classify(List.of(
                new ProvisionalPageClassifier.SearchObservation(
                        financialQuery.query(), Instant.parse("2026-12-01T10:00:00Z"), result),
                new ProvisionalPageClassifier.SearchObservation(
                        dataQuery.query(), Instant.parse("2026-12-01T10:00:01Z"), result)));

        assertThat(document.path("classificationStatus").asText())
                .isEqualTo("PROVISIONAL_KEYWORD_MATCH_UNVERIFIED");
        assertThat(document.path("publishedAt").isNull()).isTrue();
        assertThat(document.path("categories").findValuesAsText("category"))
                .contains("FINANCIAL_INSTRUMENTS", "ECONOMIC_DATA")
                .doesNotContain("INVESTMENT_RECOMMENDATIONS", "ECONOMIC_NEWS");
        assertThat(document.path("observedAssetSubtypes").findValuesAsText("subtype"))
                .contains("ETF");
        assertThat(document.path("observedData").path("isins").toString())
                .contains("US0378331005");
        assertThat(document.path("suggestionsAreUnverified").asBoolean()).isTrue();
        assertThat(document.path("evidence").get(0).path("excerpt").asText())
                .isEqualTo(result.description());
    }

    @Test
    void classifiesMarketSourcesFoundByTheNewQueries() {
        ProvisionalPageClassifier classifier = new ProvisionalPageClassifier(new ObjectMapper());
        DiscoveryQuery listings = query("EXCHANGE_LISTINGS");
        DiscoveryQuery news = query("COMPANY_NEWS");

        var listing = classifier.classify(List.of(new ProvisionalPageClassifier.SearchObservation(
                listings.query(), Instant.parse("2026-12-17T10:00:00Z"), new PublicSearchResult(
                        URI.create("https://www.nasdaqtrader.com/dynamic/SymDir/nasdaqlisted.txt"),
                        "Coincidencia textual en el contenido indexado.",
                        "Symbol|Security Name|Market Category|Test Issue", List.of()))));
        var release = classifier.classify(List.of(new ProvisionalPageClassifier.SearchObservation(
                news.query(), Instant.parse("2026-12-17T10:00:00Z"), new PublicSearchResult(
                        URI.create("https://www.prnewswire.com/news-releases/acme-reports-results-302971084.html"),
                        "Página indexada con el título: Acme reports third quarter results",
                        "Acme Corp. (NYSE: ACME) announces results.", List.of()))));

        assertThat(listing.path("pageType").asText()).isEqualTo("ASSET_LISTING");
        assertThat(listing.path("categories").findValuesAsText("category")).contains("EXCHANGE_LISTINGS");
        assertThat(release.path("pageType").asText()).isEqualTo("NEWS_OR_PRESS_PAGE");
        assertThat(release.path("categories").findValuesAsText("category")).contains("COMPANY_NEWS");
        assertThat(release.path("suggestedResearchQuestions").toString()).contains("issuer, ticker");
    }

    private static DiscoveryQuery query(String category) {
        return DiscoveryQueries.all().stream().filter(item -> item.category().equals(category)).findFirst()
                .orElseThrow();
    }

    @Test
    void marksUnrecognizedFinancialInstrumentSubtypeAsOther() {
        PublicSearchResult result = new PublicSearchResult(
                URI.create("https://finance.example.org/securities"),
                "Página indexada con el título: Securities market overview",
                "A securities overview with derivatives and commodities.",
                List.of());
        ProvisionalPageClassifier classifier = new ProvisionalPageClassifier(new ObjectMapper());

        var document = classifier.classify(List.of(
                new ProvisionalPageClassifier.SearchObservation(
                        DiscoveryQueries.all().stream()
                                .filter(item -> item.category().equals("FINANCIAL_INSTRUMENTS"))
                                .findFirst().orElseThrow().query(),
                        Instant.parse("2026-12-01T10:00:00Z"), result)));

        assertThat(document.path("categories").findValuesAsText("category"))
                .contains("FINANCIAL_INSTRUMENTS");
        assertThat(document.path("observedAssetSubtypes").findValuesAsText("subtype"))
                .containsExactly("OTHER");
        assertThat(document.path("observedInstruments").get(0).asText()).isEqualTo("OTHER");
    }
}
