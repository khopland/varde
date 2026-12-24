package io.github.khopland.varde.mutation;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

/** What {@link SqlMutations} and {@link JavaMutations} take on the command line, as {@code --name=value}. */
record Options(Map<String, String> values) {

    Options(String[] args) {
        this(new HashMap<>());
        for (String arg : args) {
            String[] parts = arg.replaceFirst("^--", "").split("=", 2);
            values.put(parts[0], parts.length > 1 ? parts[1] : "");
        }
    }

    boolean has(String name) {
        return values.containsKey(name);
    }

    String get(String name, String otherwise) {
        return values.getOrDefault(name, otherwise);
    }

    Pattern only() {
        return Pattern.compile(get("only", ""), Pattern.CASE_INSENSITIVE);
    }

    /** Every n-th, for {@code --shard=i/n}. */
    <T> List<T> shard(List<T> all) {
        String[] shard = get("shard", "1/1").split("/");
        int part = Integer.parseInt(shard[0]);
        int parts = Integer.parseInt(shard[1]);
        List<T> mine = new ArrayList<>();
        for (int i = 0; i < all.size(); i++) {
            // Back and forth, since the largest come first
            int turn = i % (2 * parts);
            if ((turn < parts ? turn : 2 * parts - 1 - turn) == part - 1) {
                mine.add(all.get(i));
            }
        }
        return mine;
    }
}
