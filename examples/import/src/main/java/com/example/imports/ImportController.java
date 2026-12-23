package com.example.imports;

import java.io.BufferedReader;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import io.github.khopland.varde.BatchInfo;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.Varde;

import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

@RestController
@RequestMapping("/imports")
public class ImportController {

    private static final int CHUNK = 1_000;

    private final Varde varde;

    public ImportController(Varde varde) {
        this.varde = varde;
    }

    /**
     * Makes a task of each line and answers as soon as they are queued. The file is never in memory as a whole, and there is no
     * transaction that lasts as long as the upload: each chunk is committed by itself, and the first ones run already.
     */
    @PostMapping
    @ResponseStatus(HttpStatus.ACCEPTED)
    public BatchInfo upload(BufferedReader file) throws IOException {
        long batch = varde.batches().create("products")
            .onComplete(ImportDone.class, "products", null)
            .open();
        try {
            List<TaskDraft<String>> chunk = new ArrayList<>();
            int number = 0;
            for (String line = file.readLine(); line != null; line = file.readLine()) {
                chunk.add(TaskDraft.builder(ProductLines.class, "line-" + ++number).payload(line).batch(batch).build());
                if (chunk.size() == CHUNK) {
                    varde.pushAll(chunk);
                    chunk.clear();
                }
            }
            varde.pushAll(chunk);
            varde.batches().seal(batch); // no more lines: the task at the end may run once these have finished
        } catch (IOException | RuntimeException e) {
            varde.batches().cancel(batch); // half a file must not count as a whole one
            throw e;
        }
        return show(batch);
    }

    @GetMapping("/{batch}")
    public BatchInfo show(@PathVariable long batch) {
        return varde.batches().get(batch).orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND));
    }
}
