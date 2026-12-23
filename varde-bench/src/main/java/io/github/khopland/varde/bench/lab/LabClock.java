package io.github.khopland.varde.bench.lab;

import java.io.IOException;
import java.io.InputStream;
import java.lang.classfile.ClassFile;
import java.lang.classfile.ClassTransform;
import java.lang.classfile.MethodModel;
import java.lang.constant.ClassDesc;
import java.lang.constant.ConstantDescs;
import java.lang.constant.MethodTypeDesc;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;

/**
 * Gives one node a wrong clock on a machine whose clock is right. {@code java.time.Clock}, which {@link Instant#now()} asks,
 * is changed to add what a system property says, and {@code --patch-module} puts it in the node's JVM.
 */
final class LabClock {

    /** How far ahead the clock of this JVM is, in milliseconds. */
    static final String AHEAD = "varde.lab.clock.ahead";

    private static final ClassDesc CLOCK = ClassDesc.of("java.time.Clock");
    private static final ClassDesc INSTANT = ClassDesc.of("java.time.Instant");

    private LabClock() {}

    /** The arguments for a JVM whose clock is this far ahead and can be set. The changed class goes into {@code dir}. */
    static String[] arguments(Path dir, long aheadMs) throws IOException {
        Path file = dir.resolve("clock/java/time/Clock.class");
        if (Files.notExists(file)) {
            Files.createDirectories(file.getParent());
            Files.write(file, changed());
        }
        return new String[] {"--patch-module=java.base=" + dir.resolve("clock"), "-D" + AHEAD + "=" + aheadMs};
    }

    private static byte[] changed() throws IOException {
        byte[] original;
        try (InputStream in = Object.class.getResourceAsStream("/java/time/Clock.class")) {
            original = in.readAllBytes();
        }
        ClassFile classes = ClassFile.of();
        MethodTypeDesc now = MethodTypeDesc.of(INSTANT);
        ClassTransform rename = (type, element) -> {
            if (element instanceof MethodModel method && method.methodName().equalsString("currentInstant")) {
                type.withMethod("trueInstant", now, method.flags().flagsMask(), copy -> method.forEach(copy));
            } else {
                type.with(element);
            }
        };
        return classes.transformClass(classes.parse(original), rename.andThen(ClassTransform.endHandler(type ->
            type.withMethodBody("currentInstant", now, ClassFile.ACC_STATIC, code -> code
                .invokestatic(CLOCK, "trueInstant", now)
                .loadConstant(AHEAD).lconst_0()
                .invokestatic(ConstantDescs.CD_Long, "getLong",
                    MethodTypeDesc.of(ConstantDescs.CD_Long, ConstantDescs.CD_String, ConstantDescs.CD_long))
                .invokevirtual(ConstantDescs.CD_Long, "longValue", MethodTypeDesc.of(ConstantDescs.CD_long))
                .invokevirtual(INSTANT, "plusMillis", MethodTypeDesc.of(INSTANT, ConstantDescs.CD_long))
                .areturn()))));
    }

    static long aheadMs() {
        return Long.getLong(AHEAD, 0);
    }

    /** What time it is, whatever the clock of this JVM says. */
    static Instant trueTime() {
        while (true) {
            long ahead = aheadMs();
            Instant now = Instant.now();
            if (ahead == aheadMs()) { // or else it was set in between
                return now.minusMillis(ahead);
            }
        }
    }
}
