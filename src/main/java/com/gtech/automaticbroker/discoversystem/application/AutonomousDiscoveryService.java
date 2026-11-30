package com.gtech.automaticbroker.discoversystem.application;

import com.gtech.automaticbroker.discoversystem.domain.DiscoveryBatch;
import com.gtech.automaticbroker.discoversystem.domain.DiscoveryCriteria;
import com.gtech.automaticbroker.discoversystem.domain.DiscoveryFinding;
import com.gtech.automaticbroker.discoversystem.domain.DiscoveryRunSummary;
import com.gtech.automaticbroker.discoversystem.domain.EvaluatedFinding;
import java.util.List;
import java.util.Objects;
import org.springframework.stereotype.Service;

@Service
public class AutonomousDiscoveryService implements AutonomousDiscoveryUseCase {

    private final List<DiscoveryProvider> providers;
    private final List<DiscoveryEvaluator> evaluators;
    private final List<DiscoveryFindingRepository> repositories;

    public AutonomousDiscoveryService(
            List<DiscoveryProvider> providers,
            List<DiscoveryEvaluator> evaluators,
            List<DiscoveryFindingRepository> repositories) {
        this.providers = List.copyOf(providers);
        this.evaluators = List.copyOf(evaluators);
        this.repositories = List.copyOf(repositories);
    }

    @Override
    public DiscoveryRunSummary execute(DiscoveryCriteria criteria) {
        Objects.requireNonNull(criteria, "criteria");
        if (providers.isEmpty()) {
            throw new DiscoveryPipelineNotConfiguredException("No discovery provider is configured");
        }
        if (evaluators.size() != 1) {
            throw new DiscoveryPipelineNotConfiguredException(
                    "Exactly one discovery evaluator must be configured");
        }
        if (repositories.size() != 1) {
            throw new DiscoveryPipelineNotConfiguredException(
                    "Exactly one discovery findings repository must be configured");
        }

        DiscoveryEvaluator evaluator = evaluators.getFirst();
        DiscoveryFindingRepository repository = repositories.getFirst();
        int sourcesFound = 0;
        int findingsEvaluated = 0;
        int findingsAccepted = 0;

        for (DiscoveryProvider provider : providers) {
            DiscoveryBatch batch = Objects.requireNonNull(
                    provider.discover(criteria), "Discovery provider returned no batch");
            sourcesFound += batch.sources().size();
            for (DiscoveryFinding finding : batch.findings()) {
                EvaluatedFinding evaluated = Objects.requireNonNull(
                        evaluator.evaluate(finding), "Discovery evaluator returned no result");
                findingsEvaluated++;
                if (evaluated.accepted()) {
                    repository.save(evaluated);
                    findingsAccepted++;
                }
            }
        }

        return new DiscoveryRunSummary(sourcesFound, findingsEvaluated, findingsAccepted);
    }

    public static class DiscoveryPipelineNotConfiguredException extends IllegalStateException {
        public DiscoveryPipelineNotConfiguredException(String message) {
            super(message);
        }
    }
}
