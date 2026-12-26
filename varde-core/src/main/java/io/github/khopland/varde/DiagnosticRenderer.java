package io.github.khopland.varde;

import java.util.List;
import org.jspecify.annotations.Nullable;

/**
 * Renders a {@link Diagnostic} in Rust-compiler style, either as plain text (for logs and exceptions) or with ANSI
 * escape codes (for color-capable developer terminals).
 */
public final class DiagnosticRenderer {

    private static final String RESET = "\u001B[0m";
    private static final String BOLD = "\u001B[1m";
    private static final String BOLD_RED = "\u001B[1;31m";
    private static final String BOLD_YELLOW = "\u001B[1;33m";
    private static final String BOLD_BLUE = "\u001B[1;34m";
    private static final String BOLD_GREEN = "\u001B[1;32m";
    private static final String BOLD_CYAN = "\u001B[1;36m";
    private static final String RED = "\u001B[31m";
    private static final String GREEN = "\u001B[32m";
    private static final String DIM = "\u001B[2m";

    public enum Style {
        PLAIN,
        ANSI
    }

    private DiagnosticRenderer() {}

    /** Renders the full diagnostic (description + action). */
    public static String render(Diagnostic diagnostic, Style style) {
        StringBuilder out = new StringBuilder();
        appendDescription(out, diagnostic, style);
        String action = renderAction(diagnostic, style);
        if (!action.isEmpty()) {
            out.append('\n').append(action);
        }
        return out.toString();
    }

    /** Renders the problem portion (header, location, summary, comparisons, notes). */
    public static String renderDescription(Diagnostic diagnostic, Style style) {
        StringBuilder out = new StringBuilder();
        appendDescription(out, diagnostic, style);
        return out.toString();
    }

    /** Renders the remediation portion (fixes and documentation link). */
    public static String renderAction(Diagnostic diagnostic, Style style) {
        StringBuilder out = new StringBuilder();
        for (Diagnostic.Fix fix : diagnostic.fixes()) {
            if (!out.isEmpty()) {
                out.append('\n');
            }
            appendLabeledBlock(out, "help", BOLD_GREEN, fix.title(), style);
            if (fix.snippet() != null && !fix.snippet().isBlank()) {
                for (String line : fix.snippet().split("\n", -1)) {
                    out.append('\n').append("           ").append(line);
                }
            }
        }
        if (diagnostic.docPath() != null && !diagnostic.docPath().isBlank()) {
            if (!out.isEmpty()) {
                out.append('\n');
            }
            appendLabeledBlock(out, "docs", BOLD_CYAN, diagnostic.docPath(), style);
        }
        return out.toString();
    }

    private static void appendDescription(StringBuilder out, Diagnostic d, Style style) {
        String level = switch (d.severity()) {
            case ERROR -> "error";
            case WARNING -> "warning";
            case INFO -> "info";
        };
        String levelColor = switch (d.severity()) {
            case ERROR -> BOLD_RED;
            case WARNING -> BOLD_YELLOW;
            case INFO -> BOLD_CYAN;
        };
        out.append(paint(level + "[" + d.code() + "]", levelColor, style))
            .append(paint(": ", BOLD, style))
            .append(paint(d.headline(), BOLD, style));

        Diagnostic.Location loc = d.location();
        if (loc != null) {
            out.append('\n')
                .append("  ")
                .append(paint("-->", BOLD_BLUE, style))
                .append(' ')
                .append(loc.label());
            if (loc.detail() != null && !loc.detail().isBlank()) {
                out.append(' ').append(paint("(" + loc.detail() + ")", DIM, style));
            }
        }

        boolean hasBody = (d.summary() != null && !d.summary().isBlank()) || !d.comparisons().isEmpty();
        if (hasBody) {
            out.append('\n').append("   ").append(paint("|", BOLD_BLUE, style));
        }

        if (d.summary() != null && !d.summary().isBlank()) {
            for (String line : d.summary().split("\n", -1)) {
                out.append('\n').append("   ").append(paint("|", BOLD_BLUE, style)).append(' ').append(line);
            }
            if (!d.comparisons().isEmpty()) {
                out.append('\n').append("   ").append(paint("|", BOLD_BLUE, style));
            }
        }

        if (!d.comparisons().isEmpty()) {
            appendComparisons(out, d.comparisons(), style);
            out.append('\n').append("   ").append(paint("|", BOLD_BLUE, style));
        }

        for (String note : d.notes()) {
            out.append('\n');
            appendLabeledBlock(out, "note", BOLD, note, style);
        }
    }

    private static void appendComparisons(StringBuilder out, List<Diagnostic.Comparison> comparisons, Style style) {
        String leftHeader = comparisons.getFirst().leftLabel();
        String rightHeader = comparisons.getFirst().rightLabel();
        boolean hasRight = false;
        for (Diagnostic.Comparison c : comparisons) {
            if (c.right() != null) {
                hasRight = true;
                break;
            }
        }
        String fieldHeader = "Item";
        int wField = fieldHeader.length();
        int wLeft = leftHeader.length();
        int wRight = rightHeader.length();
        for (Diagnostic.Comparison c : comparisons) {
            wField = Math.max(wField, c.field().length());
            wLeft = Math.max(wLeft, display(c.left()).length());
            if (hasRight) {
                wRight = Math.max(wRight, display(c.right()).length());
            }
        }

        String pipe = paint("|", BOLD_BLUE, style);
        if (hasRight) {
            out.append('\n').append("   ").append(pipe).append(' ')
                .append(pad(fieldHeader, wField)).append(" | ")
                .append(pad(leftHeader, wLeft)).append(" | ")
                .append(rightHeader);
            out.append('\n').append("   ").append(pipe).append(' ')
                .append("-".repeat(wField)).append("-+-")
                .append("-".repeat(wLeft)).append("-+-")
                .append("-".repeat(wRight));
            for (Diagnostic.Comparison c : comparisons) {
                String leftVal = display(c.left());
                String rightVal = display(c.right());
                boolean differs = c.left() != null && c.right() != null && !c.left().equals(c.right());
                String renderedLeft = differs ? paint(pad(leftVal, wLeft), GREEN, style) : pad(leftVal, wLeft);
                String renderedRight = differs ? paint(rightVal, RED, style) : rightVal;
                out.append('\n').append("   ").append(pipe).append(' ')
                    .append(pad(c.field(), wField)).append(" | ")
                    .append(renderedLeft).append(" | ")
                    .append(renderedRight);
            }
        } else {
            out.append('\n').append("   ").append(pipe).append(' ')
                .append(pad(fieldHeader, wField)).append(" | ")
                .append(leftHeader);
            out.append('\n').append("   ").append(pipe).append(' ')
                .append("-".repeat(wField)).append("-+-")
                .append("-".repeat(wLeft));
            for (Diagnostic.Comparison c : comparisons) {
                out.append('\n').append("   ").append(pipe).append(' ')
                    .append(pad(c.field(), wField)).append(" | ")
                    .append(display(c.left()));
            }
        }
    }

    private static void appendLabeledBlock(
        StringBuilder out, String label, String labelColor, String text, Style style
    ) {
        String[] lines = text.split("\n", -1);
        out.append("   ")
            .append(paint("=", BOLD_BLUE, style))
            .append(' ')
            .append(paint(label + ":", labelColor, style))
            .append(' ')
            .append(lines[0]);
        for (int i = 1; i < lines.length; i++) {
            out.append('\n').append("           ").append(lines[i]);
        }
    }

    private static String display(@Nullable String value) {
        return value == null ? "-" : value;
    }

    private static String pad(String s, int width) {
        return s.length() >= width ? s : s + " ".repeat(width - s.length());
    }

    private static String paint(String text, String ansi, Style style) {
        return style == Style.ANSI ? ansi + text + RESET : text;
    }
}
