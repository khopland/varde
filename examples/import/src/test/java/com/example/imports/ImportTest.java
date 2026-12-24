package com.example.imports;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.Reader;
import java.io.StringReader;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import io.github.khopland.varde.BatchInfo;
import io.github.khopland.varde.junit.VardeTester;
import io.github.khopland.varde.spring.test.VardeTest;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@SpringBootTest(properties = "varde.ui.enabled=false")
@VardeTest
class ImportTest {

    @Autowired
    ImportController imports;

    @Autowired
    VardeTester varde;

    @Autowired
    JdbcTemplate jdbc;

    @BeforeEach
    void noProducts() {
        jdbc.execute("TRUNCATE product");
    }

    @Test
    void whatIsNoLongerInTheFileIsRemovedWhenTheLastLineIsDone() throws IOException {
        importFile("kettle;Kettle;4900\nlamp;Lamp;900");
        BatchInfo second = importFile("kettle;Kettle;5900\nchair;Chair;19900");

        assertThat(second.state()).isEqualTo(BatchInfo.State.COMPLETED);
        assertThat(products()).containsExactly("chair 19900", "kettle 5900");
    }

    @Test
    void nothingIsRemovedWhenALineCannotBeRead() throws IOException {
        importFile("kettle;Kettle;4900\nlamp;Lamp;900");
        BatchInfo second = importFile("kettle;Kettle;5900\nlamp;Lamp;cheap");

        assertThat(second.deadLettered()).isEqualTo(1);
        varde.assertDeadLettered(ProductLines.class, "line-2", error -> error.contains("Not a product: lamp;Lamp;cheap"));
        assertThat(products()).containsExactly("kettle 5900", "lamp 900");
    }

    @Test
    void aFileOfManyChunksIsOneImport() throws IOException {
        String file = IntStream.range(0, 2_500).mapToObj(i -> "sku-" + i + ";Product;" + i).collect(Collectors.joining("\n"));

        assertThat(importFile(file).succeeded()).isEqualTo(2_500);
        varde.assertSucceeded(ImportDone.class, "products");
    }

    @Test
    void anUploadThatBreaksRemovesNothing() throws IOException {
        importFile("kettle;Kettle;4900\nlamp;Lamp;900");
        Reader broken = new StringReader("kettle;Kettle;5900\n") {
            @Override
            public int read(char[] buffer, int offset, int length) throws IOException {
                int read = super.read(buffer, offset, length);
                if (read < 0) {
                    throw new IOException("The connection was lost");
                }
                return read;
            }
        };
        assertThatThrownBy(() -> imports.upload(new BufferedReader(broken))).hasMessage("The connection was lost");

        varde.drain(ProductLines.class);
        varde.drain(ImportDone.class);
        assertThat(products()).containsExactly("kettle 4900", "lamp 900");
    }

    private BatchInfo importFile(String file) throws IOException {
        long batch = imports.upload(new BufferedReader(new StringReader(file))).batchId();
        varde.drain(ProductLines.class);
        varde.drain(ImportDone.class);
        return imports.show(batch);
    }

    private List<String> products() {
        return jdbc.queryForList("SELECT sku || ' ' || cents FROM product ORDER BY sku", String.class);
    }
}
