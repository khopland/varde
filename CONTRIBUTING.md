# Contributing

Thanks for looking. Bug reports, questions and pull requests are welcome.

## A bug or a question

[Open an issue](https://github.com/khopland/varde/issues/new/choose). For a task that doesn't run, `VardeAdmin.explain(taskId)` or
"What it waits for" in the dashboard [often has the answer](docs/operations.md#why-doesnt-this-task-run). Security problems go
[another way](SECURITY.md).

A failing test helps more than anything else. `varde-junit` needs no Docker, so a small one is quickly made:

```java
@RegisterExtension
final VardeExtension ext = VardeExtension.create().configure(b -> b.handler(new MyHandler()));

@Test
void showsTheBug() {
    ext.varde().push(MyHandler.class, "key", "payload");
    ext.tester().drain(MyHandler.class);
    ext.tester().assertSucceeded(MyHandler.class, "key");
}
```

## A change

For anything larger than a fix, open an issue first, so that you don't write something that won't be merged. Varde stays small on
purpose: [deliberate limits](docs/architecture.md#deliberate-limits) lists what it leaves out.

1. Read [Development](docs/development.md): how to build, where tests go, and what a schema change needs.
2. Keep to the rules in [AGENTS.md](AGENTS.md). They hold for people too.
3. Add a test that fails without the change.
4. Put what users notice under `[Unreleased]` in [CHANGELOG.md](CHANGELOG.md), and update the guide in `docs/`.
5. Run `scripts/ci-local.sh` before you push. It does what CI does.

A change to a statement that runs for every task also needs numbers: `scripts/bench-ab.sh origin/main` compares its database cost
with `main`.

By contributing, you agree that your work is under the [Apache License 2.0](LICENSE).
