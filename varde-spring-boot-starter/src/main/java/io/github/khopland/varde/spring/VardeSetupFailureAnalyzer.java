package io.github.khopland.varde.spring;

import io.github.khopland.varde.VardeSetupException;

import org.springframework.boot.diagnostics.AbstractFailureAnalyzer;
import org.springframework.boot.diagnostics.FailureAnalysis;

/** Shows what is wrong and what to do about it when Varde can't start the way it is set up. */
final class VardeSetupFailureAnalyzer extends AbstractFailureAnalyzer<VardeSetupException> {

    @Override
    protected FailureAnalysis analyze(Throwable rootFailure, VardeSetupException cause) {
        return new FailureAnalysis(cause.problem(), cause.action(), cause);
    }
}
