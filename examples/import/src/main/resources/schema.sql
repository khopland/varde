CREATE TABLE IF NOT EXISTS product (
    sku     text PRIMARY KEY,
    name    text NOT NULL,
    cents   int NOT NULL,
    batch   bigint NOT NULL -- the last import that had it
);
