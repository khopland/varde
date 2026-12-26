package io.github.khopland.varde.spring;

import io.github.khopland.varde.Diagnostic;
import io.github.khopland.varde.VardeSetupException;

import org.springframework.boot.ansi.AnsiColor;
import org.springframework.boot.ansi.AnsiOutput;
import org.springframework.boot.diagnostics.AbstractFailureAnalyzer;
import org.springframework.boot.diagnostics.FailureAnalysis;

/** Shows what is wrong and what to do about it when Varde can't start the way it is set up. */
final class VardeSetupFailureAnalyzer extends AbstractFailureAnalyzer<VardeSetupException> {

    @Override
    protected FailureAnalysis analyze(Throwable rootFailure, VardeSetupException cause) {
        Diagnostic diagnostic = cause.diagnostic();
        if (diagnostic != null) {
            boolean ansi = isAnsiEnabled();
            return new FailureAnalysis(diagnostic.renderDescription(ansi), diagnostic.renderAction(ansi), cause);
        }
        return new FailureAnalysis(cause.problem(), cause.action(), cause);
    }

    private static boolean isAnsiEnabled() {
        return AnsiOutput.toString(AnsiColor.RED, "x").indexOf('\u001B') >= 0;
    }
}
