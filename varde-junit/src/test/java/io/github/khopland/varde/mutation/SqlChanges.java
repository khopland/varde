package io.github.khopland.varde.mutation;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * The small changes that {@link SqlMutations} makes to a statement, one at a time: a comparison that is off by one or turned
 * around, a condition, an assignment or a lock that is missing, an order that is reversed, a number that is one more.
 */
final class SqlChanges {

    /**
     * One changed statement.
     *
     * @param name the line, with {@code [old -> new]} where it changes
     * @param sql  the whole statement with the change
     */
    record Change(String name, String sql) {}

    private record Token(String text, int start, int end, int depth) {
        boolean is(String... any) {
            return Set.of(any).contains(text.toUpperCase(java.util.Locale.ROOT));
        }
    }

    /** What tokens are; comments, literals, includes, parameters and casts stay as they are. */
    private static final Pattern TOKEN = Pattern.compile("""
        --[^\\n]*|'(?:[^']|'')*'|"[^"]*"|\\{\\{[^}]*}}|:[a-z_]+(?:::[a-z0-9]+(?:\\[])?)?|::[a-z0-9]+(?:\\[])?\
        |\\d+|[A-Za-z_][\\w.]*|<>|<=|>=|->>|->|@>|<<|>>|\\|\\||\\S""");
    private static final Map<String, String> SWAPPED = Map.ofEntries(
        Map.entry("=", "<>"), Map.entry("<>", "="), Map.entry("<", "<="), Map.entry("<=", "<"), Map.entry(">", ">="),
        Map.entry(">=", ">"), Map.entry("+", "-"), Map.entry("-", "+"), Map.entry("true", "false"), Map.entry("false", "true"),
        Map.entry("LEAST", "GREATEST"), Map.entry("GREATEST", "LEAST"), Map.entry("max", "min"), Map.entry("min", "max"));

    private final String sql;
    private final List<Token> tokens = new ArrayList<>();
    private final List<Change> changes = new ArrayList<>();
    private final Map<String, Integer> names = new HashMap<>();

    private SqlChanges(String sql) {
        this.sql = sql;
        Matcher m = TOKEN.matcher(sql);
        int depth = 0;
        while (m.find()) {
            String text = m.group();
            if (text.startsWith("--")) {
                continue;
            }
            if (text.equals(")") || text.equals("]")) {
                depth--;
            }
            tokens.add(new Token(text, m.start(), m.end(), depth));
            if (text.equals("(") || text.equals("[")) {
                depth++;
            }
        }
    }

    static List<Change> of(String sql) {
        SqlChanges changes = new SqlChanges(sql);
        for (int i = 0; i < changes.tokens.size(); i++) {
            changes.at(i);
        }
        return changes.changes;
    }

    private void at(int i) {
        Token token = tokens.get(i);
        String swapped = SWAPPED.get(token.text);
        if (swapped != null && !(token.text.equals("=") && inAssignment(i)) && !(token.is("+", "-") && !binary(i))) {
            replace(token.start, token.end, swapped);
        }
        if (token.text.matches("\\d+") && !(i > 2 && tokens.get(i - 1).is("SELECT") && tokens.get(i - 3).is("EXISTS"))) {
            replace(token.start, token.end, Long.toString(Long.parseLong(token.text) + 1));
        }
        if (token.is("IS") && next(i).is("NOT")) {
            replace(token.start, next(i).end, "IS");
        } else if (token.is("IS")) {
            replace(token.start, token.end, "IS NOT");
        }
        if (token.is("EXISTS")) {
            boolean negated = i > 0 && tokens.get(i - 1).is("NOT");
            replace(negated ? tokens.get(i - 1).start : token.start, token.end, negated ? "EXISTS" : "NOT EXISTS");
        }
        if (token.is("FOR") && next(i).is("UPDATE")) {
            replace(token.start, tokens.get(i + 3).end, "");
        }
        if (token.is("SKIP")) {
            replace(token.start, next(i).end, "");
        }
        if (token.is("WHERE", "AND", "WHEN")) {
            dropCondition(i + 1, true);
        }
        if (token.is("OR")) {
            dropCondition(i + 1, false);
        }
        if (token.is("ORDER") && next(i).is("BY")) {
            reverseEachKey(i + 2);
        }
        if (token.is("SET")) {
            dropEachAssignment(i + 1);
        }
    }

    private Token next(int i) {
        return i + 1 < tokens.size() ? tokens.get(i + 1) : new Token("", sql.length(), sql.length(), 0);
    }

    private boolean binary(int i) {
        return i > 0 && (tokens.get(i - 1).text.matches("[\\w.]+|:.*|\\)|]") || tokens.get(i - 1).text.endsWith("'"));
    }

    /** Whether the {@code =} at {@code i} sets a column. */
    private boolean inAssignment(int i) {
        int depth = tokens.get(i).depth;
        for (int j = i - 1; j >= 0 && tokens.get(j).depth >= depth; j--) {
            if (tokens.get(j).depth == depth && tokens.get(j).is("WHERE", "FROM", "AND", "OR", "WHEN", "ON", "SELECT", "THEN", "RETURNING")) {
                return false;
            }
            if (tokens.get(j).depth == depth && tokens.get(j).is("SET")) {
                return true;
            }
        }
        return false;
    }

    private void dropCondition(int from, boolean holds) {
        int start = tokens.get(from).start;
        int end = tokens.get(endOfCondition(from) - 1).end;
        // Java fills the slots, and fails if one is missing
        Matcher slot = Pattern.compile("\\{\\{\\w+}}").matcher(sql.substring(start, end));
        replace(start, end, slot.find() ? slot.group() + (holds ? " IS NOT NULL" : " IS NULL") : Boolean.toString(holds));
    }

    /** The index after the last token of the condition that starts at {@code i}. */
    private int endOfCondition(int i) {
        int depth = tokens.get(i).depth;
        int j = i;
        while (j < tokens.size() && tokens.get(j).depth >= depth && !(tokens.get(j).depth == depth && tokens.get(j).is(
            "AND", "OR", "THEN", "ORDER", "GROUP", "LIMIT", "OFFSET", "FOR", "UNION", "RETURNING", "WINDOW", ","))) {
            j++;
        }
        return j;
    }

    private void reverseEachKey(int from) {
        int depth = tokens.get(from).depth;
        int j = from;
        while (true) {
            int start = j;
            while (j < tokens.size() && tokens.get(j).depth >= depth && !(tokens.get(j).depth == depth && tokens.get(j).is(
                ",", "LIMIT", "OFFSET", "FOR", "ROWS", "DESC", "ASC", "RETURNING"))) {
                j++;
            }
            if (j == start) {
                return;
            }
            if (j < tokens.size() && tokens.get(j).depth == depth && tokens.get(j).is("DESC")) {
                replace(tokens.get(j).start, tokens.get(j).end, "ASC");
                j++;
            } else {
                replace(tokens.get(j - 1).end, tokens.get(j - 1).end, " DESC");
            }
            if (j >= tokens.size() || tokens.get(j).depth != depth || !tokens.get(j).is(",")) {
                return;
            }
            j++;
        }
    }

    private void dropEachAssignment(int from) {
        int depth = tokens.get(from).depth;
        String table = "";
        for (int j = from; j >= 0; j--) {
            if (tokens.get(j).is("UPDATE")) {
                table = tokens.get(j + 2).is("SET") ? tokens.get(j + 1).text : tokens.get(j + 2).text;
                break;
            }
        }
        int j = from;
        while (true) {
            String column = tokens.get(j).text;
            int start = j + 2;
            while (j < tokens.size() && tokens.get(j).depth >= depth && !(tokens.get(j).depth == depth
                && tokens.get(j).is(",", "FROM", "WHERE", "RETURNING"))) {
                j++;
            }
            replace(tokens.get(start).start, tokens.get(j - 1).end, table + "." + column); // Keeps the value it has
            if (j >= tokens.size() || !tokens.get(j).is(",")) {
                return;
            }
            j++;
        }
    }

    private void replace(int start, int end, String text) {
        int from = sql.lastIndexOf('\n', start - 1) + 1;
        int to = sql.indexOf('\n', end);
        String line = (sql.substring(from, start) + "[" + sql.substring(start, end) + " -> " + text + "]"
            + sql.substring(end, to < 0 ? sql.length() : to)).strip().replaceAll("\\s+", " ");
        int number = names.merge(line, 1, Integer::sum);
        changes.add(new Change(number == 1 ? line : line + " (" + number + ")",
            sql.substring(0, start) + text + sql.substring(end)));
    }
}
