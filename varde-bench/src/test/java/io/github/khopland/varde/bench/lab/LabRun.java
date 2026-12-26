package io.github.khopland.varde.bench.lab;

import java.io.IOException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;

/** Runs the lab, and keeps what the nodes wrote if there were problems. CI uploads it with the test reports. */
final class LabRun {

    private LabRun() {}

    static FailureLab.Result in(Path dir, String... args) throws Exception {
        String[] all = new String[args.length + 1];
        System.arraycopy(args, 0, all, 0, args.length);
        all[args.length] = "--dir=" + dir;
        FailureLab.Result result = FailureLab.run(all);
        if (!result.problems().isEmpty()) {
            keep(dir);
        }
        return result;
    }

    private static void keep(Path dir) throws IOException {
        Path kept = Files.createDirectories(Path.of("target/surefire-reports/lab", String.valueOf(dir.getFileName())));
        try (DirectoryStream<Path> files = Files.newDirectoryStream(dir, "*.{log,txt}")) {
            for (Path file : files) {
                Files.copy(file, kept.resolve(file.getFileName()), StandardCopyOption.REPLACE_EXISTING);
            }
        }
        System.out.println("The logs of the nodes are in " + kept);
    }
}
